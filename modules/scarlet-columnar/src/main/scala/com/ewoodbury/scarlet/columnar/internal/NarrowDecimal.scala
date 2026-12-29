package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.DecimalRules

/**
 * Exact decimal add, subtract, and multiply inside a [[NarrowPipeline]] pass.
 *
 * A constant operand stays one number, so `1 - discount` reads one column. A null-free chunk first
 * bounds its result by the largest operands. When the bound fits the result type, the loop only
 * computes. Otherwise it also tests each result, and when one does not fit the chunk is evaluated
 * row by row, so a refusal is raised by [[DecimalRules]] with its own message.
 */
@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.Null", "org.wartremover.warts.Equals"),
)
private[columnar] object NarrowDecimal:
  import NarrowKernels.{Kernel, State, rows}

  /** One operand: a register of unscaled longs, or with `reg < 0` the constant `value`. */
  final case class Side(reg: Int, value: Long, precision: Int, scale: Int):
    def fixed: Boolean = reg < 0
    def values(s: State): Array[Long] = if fixed then null else s.longs(reg)
    def offset(s: State): Int = if fixed then 0 else s.off(reg)

    /** At least the magnitude of every selected value, measured once for a chunk; or negative. */
    def high(s: State): Long =
      if fixed then magnitudeOf(value)
      else
        if s.high(reg) == 0L then
          val column = s.whole(reg)
          s.high(reg) =
            if column != null then column.magnitude else largest(s, values(s), offset(s))
        s.high(reg)
    def present(s: State): Array[Boolean] = if fixed then null else s.pres(reg)

  /** Writes `left op right` at `precision` and `scale` into `d`. `op` is not a divide. */
  def arithmetic(
      op: DecimalRules.Op,
      left: Side,
      right: Side,
      precision: Int,
      scale: Int,
      d: Int,
  ): Kernel =
    val plain = op match
      case DecimalRules.Op.Multiply => times(left, right, precision)
      case DecimalRules.Op.AddCapped => plus(left, right, 1L, precision, scale)
      case DecimalRules.Op.SubtractCapped => plus(left, right, -1L, precision, scale)
      case DecimalRules.Op.Divide => never
    val tight = op match
      case DecimalRules.Op.Multiply => product(left, right, precision)
      case DecimalRules.Op.AddCapped => sum(left, right, 1L, precision, scale)
      case DecimalRules.Op.SubtractCapped => sum(left, right, -1L, precision, scale)
      case DecimalRules.Op.Divide => throw new IllegalArgumentException("a divide is not fused")
    s =>
      val (pa, pb) = (left.present(s), right.present(s))
      val whole = pa == null && pb == null
      if !whole then
        val pd = s.pres(d)
        rows(s, r => pd(r) = (pa == null || pa(r)) && (pb == null || pb(r)))
      if !whole || !(plain(s, s.longs(d), d) || tight(s, s.longs(d), d)) then
        val (x, xo, y, yo) = (left.values(s), left.offset(s), right.values(s), right.offset(s))
        val (pd, out) = (s.pres(d), s.longs(d))
        rows(
          s,
          r =>
            if whole || pd(r) then
              out(r) = DecimalRules.apply(
                op,
                if x == null then left.value else x(xo + r),
                left.scale,
                if y == null then right.value else y(yo + r),
                right.scale,
                precision,
                scale,
              ),
        )

  /** Fills `out` for the selected rows; false when some row may not fit. */
  private type Tight = (State, Array[Long], Int) => Boolean

  private val never: Tight = (_, _, _) => false

  private def magnitudeOf(value: Long): Long = if value < 0L then -value else value

  // Each loop has a method of its own, where the JIT can unroll it and use vector instructions.

  private def largest(s: State, x: Array[Long], xo: Int): Long =
    var bits = 0L
    rows(
      s,
      r =>
        val a = x(xo + r)
        bits |= a ^ (a >> 63),
    )
    // The complement of a negative value is one less than its magnitude.
    bits + 1L

  /** `a * b`, or negative when it passes `limit`. Neither is negative. */
  private def bound(a: Long, b: Long, limit: Long): Long =
    if a < 0L || b < 0L || (b > 0L && a > limit / b) then -1L else a * b

  private def times(left: Side, right: Side, precision: Int): Tight =
    val limit = DecimalRules.pow10(precision) - 1L
    if left.fixed && right.fixed then never
    else
      (s, out, d) =>
        val high = bound(left.high(s), right.high(s), limit)
        if high >= 0L then
          if left.fixed then linear(s, right.values(s), right.offset(s), left.value, 0L, out)
          else if right.fixed then linear(s, left.values(s), left.offset(s), right.value, 0L, out)
          else multiply(s, left.values(s), left.offset(s), right.values(s), right.offset(s), out)
          s.high(d) = math.max(high, 1L)
        high >= 0L

  private def plus(left: Side, right: Side, sign: Long, precision: Int, scale: Int): Tight =
    val limit = DecimalRules.pow10(precision) - 1L
    val (leftGap, rightGap) = (scale - left.scale, scale - right.scale)
    if (left.fixed && right.fixed) || leftGap < 0 || rightGap < 0 then never
    else
      val leftFactor = DecimalRules.pow10(leftGap)
      val rightFactor = DecimalRules.pow10(rightGap)
      (s, out, d) =>
        val a = bound(left.high(s), leftFactor, limit)
        val b = bound(right.high(s), rightFactor, limit)
        // Two limits add up to less than 2^63.
        val fits = a >= 0L && b >= 0L && a + b <= limit
        if fits then
          val by = rightFactor * sign
          if left.fixed then
            linear(s, right.values(s), right.offset(s), by, left.value * leftFactor, out)
          else if right.fixed then
            linear(s, left.values(s), left.offset(s), leftFactor, right.value * by, out)
          else
            val (x, xo, y, yo) = (left.values(s), left.offset(s), right.values(s), right.offset(s))
            combine(s, x, xo, leftFactor, y, yo, by, out)
          s.high(d) = math.max(a + b, 1L)
        fits

  private def linear(
      s: State,
      x: Array[Long],
      xo: Int,
      factor: Long,
      offset: Long,
      out: Array[Long],
  ): Unit = rows(s, r => out(r) = x(xo + r) * factor + offset)

  private def multiply(
      s: State,
      x: Array[Long],
      xo: Int,
      y: Array[Long],
      yo: Int,
      out: Array[Long],
  ): Unit = rows(s, r => out(r) = x(xo + r) * y(yo + r))

  private def combine(
      s: State,
      x: Array[Long],
      xo: Int,
      xFactor: Long,
      y: Array[Long],
      yo: Int,
      yFactor: Long,
      out: Array[Long],
  ): Unit = rows(s, r => out(r) = x(xo + r) * xFactor + y(yo + r) * yFactor)

  private def product(left: Side, right: Side, precision: Int): Tight =
    val limit = DecimalRules.pow10(precision) - 1L
    if left.fixed && right.fixed then never
    else if left.fixed then scaled(right, left.value, limit)
    else if right.fixed then scaled(left, right.value, limit)
    else
      (s, out, _) =>
        val (x, xo, y, yo) = (left.values(s), left.offset(s), right.values(s), right.offset(s))
        var room = 0L
        var xs = 0L
        var ys = 0L
        rows(
          s,
          r =>
            val a = x(xo + r)
            val b = y(yo + r)
            val low = a * b
            xs |= a ^ (a >> 63)
            ys |= b ^ (b >> 63)
            room |= (limit - low) | (limit + low)
            out(r) = low,
        )
        // With this many leading zeros between them no product reaches 2^63.
        room >= 0L &&
        java.lang.Long.numberOfLeadingZeros(xs) + java.lang.Long.numberOfLeadingZeros(ys) >= 66

  private def scaled(side: Side, factor: Long, limit: Long): Tight =
    val spare = java.lang.Long.numberOfLeadingZeros(factor ^ (factor >> 63))
    (s, out, _) =>
      val (x, xo) = (side.values(s), side.offset(s))
      var room = 0L
      var xs = 0L
      rows(
        s,
        r =>
          val a = x(xo + r)
          val low = a * factor
          xs |= a ^ (a >> 63)
          room |= (limit - low) | (limit + low)
          out(r) = low,
      )
      room >= 0L && java.lang.Long.numberOfLeadingZeros(xs) + spare >= 66

  private def sum(left: Side, right: Side, sign: Long, precision: Int, scale: Int): Tight =
    val limit = DecimalRules.pow10(precision) - 1L
    val leftGap = scale - left.scale
    val rightGap = scale - right.scale
    // Each aligned side is then below 10^18, so neither it nor the sum passes 64 bits.
    val bounded = left.precision + leftGap <= DecimalRules.MaxPrecision &&
      right.precision + rightGap <= DecimalRules.MaxPrecision
    if !bounded || (left.fixed && right.fixed) then never
    else
      val leftFactor = DecimalRules.pow10(leftGap)
      val rightFactor = DecimalRules.pow10(rightGap) * sign
      if left.fixed then shifted(right, rightFactor, left.value * leftFactor, limit)
      else if right.fixed then shifted(left, leftFactor, right.value * rightFactor, limit)
      else
        (s, out, _) =>
          val (x, xo, y, yo) = (left.values(s), left.offset(s), right.values(s), right.offset(s))
          var room = 0L
          rows(
            s,
            r =>
              val total = x(xo + r) * leftFactor + y(yo + r) * rightFactor
              room |= (limit - total) | (limit + total)
              out(r) = total,
          )
          room >= 0L

  private def shifted(side: Side, factor: Long, offset: Long, limit: Long): Tight =
    (s, out, _) =>
      val (x, xo) = (side.values(s), side.offset(s))
      var room = 0L
      rows(
        s,
        r =>
          val total = x(xo + r) * factor + offset
          room |= (limit - total) | (limit + total)
          out(r) = total,
      )
      room >= 0L
