package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.{Cell, ColumnKind}

/**
 * Exact arithmetic on a decimal stored as a scaled long.
 *
 * Precision is 1 through 18. Scale is 0 through that precision. The long is the unscaled value,
 * multiplied by `10^scale`. The stored value is not a double. A result whose type or value needs a
 * 19th digit refuses. Multiply uses a 128-bit product and stores at most 18 digits. Divide stores
 * 18 digits, keeps a scale from 4 through 8, and rounds half away from zero.
 */
private[scarlet] object DecimalRules:

  val MaxPrecision: Int = 18

  /**
   * Digits of an int promoted beside a decimal. Every int fits, including the most negative int.
   */
  val Int32Precision: Int = 10

  def check(precision: Int, scale: Int): Unit =
    require(
      precision >= 1 && precision <= MaxPrecision,
      s"decimal precision $precision",
    )
    require(
      scale >= 0 && scale <= precision,
      s"decimal scale $scale outside precision $precision",
    )

  /** `10^scale` for a scale this set accepts. */
  def pow10(scale: Int): Long =
    require(scale >= 0 && scale <= MaxPrecision, s"decimal power $scale")
    powers(scale)

  /** True when `unscaled` has at most `precision` digits. Zero fits every precision. */
  def fits(unscaled: Long, precision: Int): Boolean =
    require(precision >= 1 && precision <= MaxPrecision, s"decimal precision $precision")
    val limit = powers(precision)
    if (unscaled >= 0L) then unscaled < limit else unscaled > -limit

  /**
   * Result kind of an add or a subtract. Scale is the larger scale. Precision is the larger
   * integer width, plus that scale, plus one digit for the carry. [[None]] when that precision is
   * past 18.
   */
  def addKind(
      leftPrecision: Int,
      leftScale: Int,
      rightPrecision: Int,
      rightScale: Int,
  ): Option[ColumnKind] =
    checked(leftPrecision, leftScale, rightPrecision, rightScale) {
      val scale = math.max(leftScale, rightScale)
      val precision = math.max(leftPrecision - leftScale, rightPrecision - rightScale) + scale + 1
      kindOf(precision, scale)
    }

  /**
   * `addKind`, falling back to precision 18 at the same scale when the declared precision passes
   *   18. Declared precisions are loose bounds (a multiply caps at 18), so a sum of two capped
   *       products can declare 21 digits while every actual value fits 18. A value that truly
   *       needs a 19th digit still refuses at store time.
   */
  def addKindCapped(
      leftPrecision: Int,
      leftScale: Int,
      rightPrecision: Int,
      rightScale: Int,
  ): Option[ColumnKind] =
    addKind(leftPrecision, leftScale, rightPrecision, rightScale).orElse(
      checked(leftPrecision, leftScale, rightPrecision, rightScale) {
        kindOf(MaxPrecision, math.max(leftScale, rightScale))
      },
    )

  /**
   * Result kind of a multiply. Scale is the sum of the scales. Precision is the sum of the
   * precisions, capped at 18. [[None]] when that scale is past 18.
   */
  def mulKind(
      leftPrecision: Int,
      leftScale: Int,
      rightPrecision: Int,
      rightScale: Int,
  ): Option[ColumnKind] =
    checked(leftPrecision, leftScale, rightPrecision, rightScale) {
      val scale = leftScale + rightScale
      if (scale > MaxPrecision) then None
      else kindOf(math.min(MaxPrecision, leftPrecision + rightPrecision), scale)
    }

  /**
   * Result kind of a divide. Precision is 18. Scale is the dividend's scale, raised to 4 and
   * capped at 8.
   */
  def divKind(
      leftPrecision: Int,
      leftScale: Int,
      rightPrecision: Int,
      rightScale: Int,
  ): Option[ColumnKind] =
    checked(leftPrecision, leftScale, rightPrecision, rightScale) {
      kindOf(MaxPrecision, math.min(8, math.max(leftScale, 4)))
    }

  def add(
      left: Long,
      leftPrecision: Int,
      leftScale: Int,
      right: Long,
      rightPrecision: Int,
      rightScale: Int,
  ): (Long, ColumnKind) =
    apply(addKind(leftPrecision, leftScale, rightPrecision, rightScale)) { kind =>
      val scale = scaleOf(kind)
      val sum = addExact(align(left, scale - leftScale), align(right, scale - rightScale))
      store(sum, kind)
    }

  def subtract(
      left: Long,
      leftPrecision: Int,
      leftScale: Int,
      right: Long,
      rightPrecision: Int,
      rightScale: Int,
  ): (Long, ColumnKind) =
    add(left, leftPrecision, leftScale, negate(right), rightPrecision, rightScale)

  def multiply(
      left: Long,
      leftPrecision: Int,
      leftScale: Int,
      right: Long,
      rightPrecision: Int,
      rightScale: Int,
  ): (Long, ColumnKind) =
    apply(mulKind(leftPrecision, leftScale, rightPrecision, rightScale)) { kind =>
      store(product(left, right), kind)
    }

  /** The four binary operations a wide batch evaluates, chosen once per column pair. */
  enum Op:
    case AddCapped, SubtractCapped, Divide, Multiply

  /**
   * Result kind of `op` for a column pair, derived once per batch. `None` when the declared
   * precision or scale passes 18, exactly as the per-row forms refuse it.
   */
  def resultKind(
      op: Op,
      leftPrecision: Int,
      leftScale: Int,
      rightPrecision: Int,
      rightScale: Int,
  ): Option[ColumnKind] = op match
    case Op.AddCapped | Op.SubtractCapped =>
      addKindCapped(leftPrecision, leftScale, rightPrecision, rightScale)
    case Op.Divide => divKind(leftPrecision, leftScale, rightPrecision, rightScale)
    case Op.Multiply => mulKind(leftPrecision, leftScale, rightPrecision, rightScale)

  /**
   * One row of `op` at a result kind already derived by [[resultKind]]: returns only the unscaled
   * `Long`, so a batch loop neither re-derives the kind nor boxes the result. Overflow and
   * 19th-digit refusals match the per-row forms.
   */
  def apply(
      op: Op,
      left: Long,
      leftScale: Int,
      right: Long,
      rightScale: Int,
      resultPrecision: Int,
      resultScale: Int,
  ): Long = op match
    case Op.AddCapped =>
      addAt(left, leftScale, right, rightScale, resultPrecision, resultScale)
    case Op.SubtractCapped =>
      addAt(left, leftScale, negate(right), rightScale, resultPrecision, resultScale)
    case Op.Multiply => multiplyAt(left, right, resultPrecision)
    case Op.Divide =>
      divideAt(left, leftScale, right, rightScale, resultPrecision, resultScale)

  private def addAt(
      left: Long,
      leftScale: Int,
      right: Long,
      rightScale: Int,
      resultPrecision: Int,
      resultScale: Int,
  ): Long =
    val sum =
      addExact(align(left, resultScale - leftScale), align(right, resultScale - rightScale))
    if (!fits(sum, resultPrecision)) then refuse(resultPrecision)
    sum

  private def multiplyAt(left: Long, right: Long, resultPrecision: Int): Long =
    val value = product(left, right)
    if (!fits(value, resultPrecision)) then refuse(resultPrecision)
    value

  private def divideAt(
      left: Long,
      leftScale: Int,
      right: Long,
      rightScale: Int,
      resultPrecision: Int,
      resultScale: Int,
  ): Long =
    if (right == 0L) then throw new IllegalArgumentException("divide by zero")
    val quotient = java.math.BigDecimal
      .valueOf(left, leftScale)
      .divide(
        java.math.BigDecimal.valueOf(right, rightScale),
        resultScale,
        java.math.RoundingMode.HALF_UP,
      )
    val unscaled =
      try quotient.unscaledValue().longValueExact()
      catch case _: ArithmeticException => refuse(MaxPrecision)
    if (!fits(unscaled, resultPrecision)) then refuse(resultPrecision)
    unscaled

  /** Quotient rounded half away from zero. A zero divisor throws. A 19th digit throws. */
  def divide(
      left: Long,
      leftPrecision: Int,
      leftScale: Int,
      right: Long,
      rightPrecision: Int,
      rightScale: Int,
  ): (Long, ColumnKind) =
    apply(divKind(leftPrecision, leftScale, rightPrecision, rightScale)) { kind =>
      if (right == 0L) then throw new IllegalArgumentException("divide by zero")
      val quotient = java.math.BigDecimal
        .valueOf(left, leftScale)
        .divide(
          java.math.BigDecimal.valueOf(right, rightScale),
          scaleOf(kind),
          java.math.RoundingMode.HALF_UP,
        )
      val unscaled =
        try quotient.unscaledValue().longValueExact()
        catch case _: ArithmeticException => refuse(MaxPrecision)
      store(unscaled, kind)
    }

  /** Negative when `left` is below `right` after the scales are aligned. */
  def compare(left: Long, leftScale: Int, right: Long, rightScale: Int): Int =
    val scale = math.max(leftScale, rightScale)
    java.lang.Long.compare(align(left, scale - leftScale), align(right, scale - rightScale))

  /**
   * Trailing zeros are dropped. Zero is `(0, 0)`. Two values that [[compare]] equal share this
   * pair, so a hash or a group key can use it as the identity.
   */
  def canonical(unscaled: Long, scale: Int): (Long, Int) =
    require(scale >= 0 && scale <= MaxPrecision, s"decimal power $scale")
    if unscaled == 0L then (0L, 0)
    else strip(unscaled, scale)

  /** `31 * Long.hashCode(unscaled) + scale` after [[canonical]]. */
  def hash(unscaled: Long, scale: Int): Int =
    val (value, remaining) = canonical(unscaled, scale)
    31 * java.lang.Long.hashCode(value) + remaining

  /**
   * A map or set key with fixed precision, so only the canonical unscaled value and scale matter.
   */
  def keyCell(unscaled: Long, scale: Int): Cell =
    val (value, remaining) = canonical(unscaled, scale)
    Cell.Decimal(MaxPrecision, remaining, value)

  /** `value` as an unscaled decimal. The integer gains `scale` zeros. */
  def fromLong(value: Long, precision: Int, scale: Int): Long =
    check(precision, scale)
    val unscaled = align(value, scale)
    if (!fits(unscaled, precision)) then refuse(precision)
    unscaled

  /** Closest double to the exact decimal. The stored value stays a scaled long. */
  def toDouble(unscaled: Long, scale: Int): Double =
    require(scale >= 0 && scale <= MaxPrecision, s"decimal power $scale")
    java.math.BigDecimal.valueOf(unscaled, scale).doubleValue()

  /** Drops the fractional digits toward zero. */
  def toLong(unscaled: Long, scale: Int): Long =
    require(scale >= 0 && scale <= MaxPrecision, s"decimal power $scale")
    if (scale == 0) then unscaled else unscaled / pow10(scale)

  private def checked(
      leftPrecision: Int,
      leftScale: Int,
      rightPrecision: Int,
      rightScale: Int,
  )(kind: => Option[ColumnKind]): Option[ColumnKind] =
    check(leftPrecision, leftScale)
    check(rightPrecision, rightScale)
    kind

  private def kindOf(precision: Int, scale: Int): Option[ColumnKind] =
    if (precision < 1 || precision > MaxPrecision || scale < 0 || scale > precision) then None
    else Some(ColumnKind.Decimal(precision, scale))

  private def apply(
      kind: Option[ColumnKind],
  )(body: ColumnKind => (Long, ColumnKind)): (Long, ColumnKind) =
    body(kind.getOrElse(throw new IllegalArgumentException("decimal precision exceeds 18")))

  private def store(unscaled: Long, kind: ColumnKind): (Long, ColumnKind) = kind match
    case ColumnKind.Decimal(precision, _) =>
      if (!fits(unscaled, precision)) then refuse(precision)
      (unscaled, kind)
    case other =>
      throw new IllegalArgumentException(s"decimal result $other")

  private def scaleOf(kind: ColumnKind): Int = kind match
    case ColumnKind.Decimal(_, scale) => scale
    case other => throw new IllegalArgumentException(s"decimal result $other")

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def strip(unscaled: Long, scale: Int): (Long, Int) =
    var value = unscaled
    var remaining = scale
    while remaining > 0 && value % 10L == 0L do
      value = value / 10L
      remaining -= 1
    (value, remaining)

  private def align(unscaled: Long, gap: Int): Long =
    if (gap == 0) then unscaled
    else if (gap < 0) then throw new IllegalArgumentException(s"decimal scale gap $gap")
    else multiplyExact(unscaled, pow10(gap))

  private def negate(value: Long): Long =
    if (value == Long.MinValue) then refuse(MaxPrecision)
    else -value

  private def addExact(left: Long, right: Long): Long =
    val sum = left + right
    if (((sum ^ left) & (sum ^ right)) < 0L) then refuse(MaxPrecision)
    sum

  private def multiplyExact(left: Long, right: Long): Long =
    val product = left * right
    val high = Math.multiplyHigh(left, right)
    if ((product >= 0L && high != 0L) || (product < 0L && high != -1L)) then refuse(MaxPrecision)
    product

  /**
   * Batch form of [[apply]]: resolves the scale-alignment factors and the precision limit once,
   * then runs one monomorphic loop per operation. Fills `out` and `present` for the first `length`
   * rows; a row is present only when both inputs are set. Refusals match [[apply]] row for row, in
   * row order, with null rows skipped.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def batch(
      op: Op,
      left: Array[Long],
      leftScale: Int,
      leftWords: Array[Long],
      right: Array[Long],
      rightScale: Int,
      rightWords: Array[Long],
      resultPrecision: Int,
      resultScale: Int,
      length: Int,
      out: Array[Long],
      present: Array[Boolean],
  ): Unit =
    val limit = powers(resultPrecision)
    def set(row: Int): Boolean =
      (((leftWords(row >>> 6) >>> (row & 63)) & 1L) != 0L) &&
        (((rightWords(row >>> 6) >>> (row & 63)) & 1L) != 0L)
    op match
      case Op.AddCapped | Op.SubtractCapped =>
        val leftFactor = pow10(resultScale - leftScale)
        val rightFactor = pow10(resultScale - rightScale)
        var row = 0
        while row < length do
          if set(row) then
            val alignedLeft = checkedMultiply(left(row), leftFactor)
            val alignedRight = checkedMultiply(right(row), rightFactor)
            val sum =
              if op == Op.AddCapped then checkedAdd(alignedLeft, alignedRight)
              else checkedAdd(alignedLeft, checkedNegate(alignedRight))
            if (sum >= limit || sum <= -limit) then refuse(resultPrecision)
            out(row) = sum
            present(row) = true
          row += 1
      case Op.Multiply =>
        var row = 0
        while row < length do
          if set(row) then
            val value = product(left(row), right(row))
            if (value >= limit || value <= -limit) then refuse(resultPrecision)
            out(row) = value
            present(row) = true
          row += 1
      case Op.Divide =>
        var row = 0
        while row < length do
          if set(row) then
            out(row) =
              divideAt(left(row), leftScale, right(row), rightScale, resultPrecision, resultScale)
            present(row) = true
          row += 1

  private def checkedAdd(left: Long, right: Long): Long =
    val sum = left + right
    if (((sum ^ left) & (sum ^ right)) < 0L) then refuse(MaxPrecision)
    sum

  private def checkedMultiply(left: Long, factor: Long): Long =
    val product = left * factor
    if (factor != 0L && product / factor != left) then refuse(MaxPrecision)
    product

  private def checkedNegate(value: Long): Long =
    if (value == Long.MinValue) then refuse(MaxPrecision)
    else -value

  /**
   * Low half of the signed 128-bit product. A value past [[Long.MaxValue]] cannot fit precision
   * 18, so it refuses instead of wrapping.
   */
  private def product(left: Long, right: Long): Long =
    val high = Math.multiplyHigh(left, right)
    val low = left * right
    val inLong = (low >= 0L && high == 0L) || (low < 0L && high == -1L)
    if (!inLong) then refuse(MaxPrecision)
    low

  private def refuse(precision: Int): Nothing =
    throw new IllegalArgumentException(s"decimal value does not fit precision $precision")

  private val powers: Array[Long] =
    Array.iterate(1L, MaxPrecision + 1)(value => Math.multiplyExact(value, 10L))
