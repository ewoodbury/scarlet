package com.ewoodbury.scarlet.columnar.internal

import java.math.{BigDecimal, RoundingMode}

import scala.annotation.tailrec

import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.{CompareOp, DecimalRules, ScarletFailure}

/**
 * Exact decimal arithmetic on a wide batch.
 *
 * Add and subtract use the larger scale and one extra digit for the carry. Multiply stores at most
 * 18 digits at the sum of the scales. A scale sum past 18 refuses the kind. Divide stores 18
 * digits at a scale from 4 through 8 and rounds half away from zero. A null input stays null. A
 * present zero divisor throws. The ungrouped sum skips nulls, refuses a total that needs a 19th
 * digit, and returns zero for empty input.
 */
private[scarlet] object WideDecimal:

  /**
   * The result kind is derived once from the two columns and checked against `kind` once; the
   * per-row kernel then returns only the unscaled `Long`, so no row re-derives the kind or boxes
   * the result.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def arithmetic(
      left: Column,
      right: Column,
      kind: ColumnKind,
      length: Int,
      op: DecimalRules.Op,
  ): Column =
    val (precision, scale) = decimals(kind)
    val leftColumn = decimal(left)
    val rightColumn = decimal(right)
    val produced = DecimalRules
      .resultKind(
        op,
        leftColumn.precision,
        leftColumn.scale,
        rightColumn.precision,
        rightColumn.scale,
      )
      .getOrElse(throw ScarletFailure.unsupported("decimal precision exceeds 18"))
    if (produced != kind) then throw new IllegalArgumentException(s"decimal result $produced")
    val leftWhole = Validity.livePresent(leftColumn.validity, length)
    val rightWhole = Validity.livePresent(rightColumn.validity, length)
    val out = new Array[Long](length)
    def applyAt(row: Int): Long =
      DecimalRules.apply(
        op,
        leftColumn.values(row),
        leftColumn.scale,
        rightColumn.values(row),
        rightColumn.scale,
        precision,
        scale,
      )
    if (leftWhole && rightWhole) then
      // The tight loop computes the same values. A row it cannot store is found again below, so
      // the refusal is raised by the one rule.
      if (!whole(op, leftColumn, rightColumn, precision, scale, out, length)) then
        var row = 0
        while (row < length) {
          out(row) = applyAt(row)
          row += 1
        }
      // `DecimalRules.apply` already refused a result that does not fit, so no rescan.
      DecimalColumn.trusted(precision, scale, out, Validity.prefixValid(length, length), length)
    else
      val words = Validity.allocate(length)
      val leftWords = leftColumn.validity.words
      val rightWords = rightColumn.validity.words
      var row = 0
      var word = 0L
      while (row < length) {
        if (
            (leftWhole || Validity.isSet(leftWords, row)) &&
            (rightWhole || Validity.isSet(rightWords, row))
          )
        then
          out(row) = applyAt(row)
          word |= 1L << (row & 63)
        if ((row & 63) == 63) then
          words(row >>> 6) = word
          word = 0L
        row += 1
      }
      if ((length & 63) != 0) then words(length >>> 6) = word
      DecimalColumn.trusted(precision, scale, out, Validity.fromWords(words, length), length)

  /**
   * Add, subtract, or multiply every row, with no null. False when some row does not fit
   * `precision`, or when aligning the scales could itself pass 64 bits; `out` is then undefined.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def whole(
      op: DecimalRules.Op,
      left: DecimalColumn,
      right: DecimalColumn,
      precision: Int,
      scale: Int,
      out: Array[Long],
      length: Int,
  ): Boolean =
    val a = left.values
    val b = right.values
    val limit = DecimalRules.pow10(precision)
    // Negative once a result is outside `(-limit, limit)`.
    var room = 0L
    var row = 0
    op match
      case DecimalRules.Op.Multiply =>
        var spilled = 0L
        while (row < length) {
          val low = a(row) * b(row)
          spilled |= Math.multiplyHigh(a(row), b(row)) ^ (low >> 63)
          room |= (limit - 1L - low) | (limit - 1L + low)
          out(row) = low
          row += 1
        }
        spilled == 0L && room >= 0L
      case DecimalRules.Op.AddCapped | DecimalRules.Op.SubtractCapped =>
        val leftGap = scale - left.scale
        val rightGap = scale - right.scale
        // Each aligned side is then below 10^18, so neither it nor the sum passes 64 bits.
        if left.precision + leftGap > DecimalRules.MaxPrecision ||
          right.precision + rightGap > DecimalRules.MaxPrecision
        then false
        else
          val leftFactor = DecimalRules.pow10(leftGap)
          val factor = DecimalRules.pow10(rightGap)
          val rightFactor = if op == DecimalRules.Op.AddCapped then factor else -factor
          while (row < length) {
            val sum = a(row) * leftFactor + b(row) * rightFactor
            room |= (limit - 1L - sum) | (limit - 1L + sum)
            out(row) = sum
            row += 1
          }
          room >= 0L
      case DecimalRules.Op.Divide => false

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def compare(left: Column, right: Column, op: CompareOp, length: Int): Column =
    val leftColumn = decimal(left)
    val rightColumn = decimal(right)
    val leftValues = leftColumn.values
    val rightValues = rightColumn.values
    val out = new Array[Byte](length)
    if length == 0 then return BoolColumn.of(out, Validity.prefixValid(0, 0), 0)
    val leftWhole = Validity.livePresent(leftColumn.validity, leftColumn.length)
    val rightWhole = Validity.livePresent(rightColumn.validity, rightColumn.length)
    val bothWhole = leftWhole && rightWhole
    val leftWords = leftColumn.validity.words
    val rightWords = rightColumn.validity.words
    // Equal scales compare raw unscaled longs: no factor, no overflow check, one pass.
    if leftColumn.scale == rightColumn.scale then
      var row = 0
      if bothWhole then
        paintRaw(op, leftValues, rightValues, out, length)
        return BoolColumn.of(out, Validity.prefixValid(length, length), length)
      val words = Validity.allocate(length)
      var word = 0L
      while row < length do
        if (leftWhole || Validity.isSet(leftWords, row)) &&
          (rightWhole || Validity.isSet(rightWords, row))
        then
          if keep(op, java.lang.Long.compare(leftValues(row), rightValues(row))) then
            out(row) = 1.toByte
          word |= 1L << (row & 63)
        if (row & 63) == 63 then
          words(row >>> 6) = word
          word = 0L
        row += 1
      if (length & 63) != 0 then words(length >>> 6) = word
      return BoolColumn.of(out, Validity.fromWords(words, length), length)
    val scale = math.max(leftColumn.scale, rightColumn.scale)
    val leftFactor = DecimalRules.pow10(scale - leftColumn.scale)
    val rightFactor = DecimalRules.pow10(scale - rightColumn.scale)
    val leftMax = if leftFactor == 1L then Long.MaxValue else Long.MaxValue / leftFactor
    val leftMin = if leftFactor == 1L then Long.MinValue else Long.MinValue / leftFactor
    val rightMax = if rightFactor == 1L then Long.MaxValue else Long.MaxValue / rightFactor
    val rightMin = if rightFactor == 1L then Long.MinValue else Long.MinValue / rightFactor
    val words = if bothWhole then Array.emptyLongArray else Validity.allocate(length)
    var row = 0
    var rightConst = rightWhole
    var scan = 1
    while (rightConst && scan < length) do
      if rightValues(scan) != rightValues(0) then rightConst = false
      scan += 1
    if rightConst then
      val rightRaw = rightValues(0)
      if rightRaw > rightMax || rightRaw < rightMin then overflow()
      val rightValue = rightRaw * rightFactor
      if leftWhole then
        paintLeft(op, leftValues, leftFactor, leftMax, leftMin, rightValue, out, length)
        return BoolColumn.of(out, Validity.prefixValid(length, length), length)
      var word = 0L
      while row < length do
        if Validity.isSet(leftWords, row) then
          val leftRaw = leftValues(row)
          if leftRaw > leftMax || leftRaw < leftMin then overflow()
          if keep(op, java.lang.Long.compare(leftRaw * leftFactor, rightValue)) then
            out(row) = 1.toByte
          word |= 1L << (row & 63)
        if (row & 63) == 63 then
          words(row >>> 6) = word
          word = 0L
        row += 1
      if (length & 63) != 0 then words(length >>> 6) = word
      return BoolColumn.of(out, Validity.fromWords(words, length), length)
    var leftConst = leftWhole
    scan = 1
    while (leftConst && scan < length) do
      if leftValues(scan) != leftValues(0) then leftConst = false
      scan += 1
    if leftConst then
      val leftRaw = leftValues(0)
      if leftRaw > leftMax || leftRaw < leftMin then overflow()
      val leftValue = leftRaw * leftFactor
      if rightWhole then
        paintRight(op, leftValue, rightValues, rightFactor, rightMax, rightMin, out, length)
        return BoolColumn.of(out, Validity.prefixValid(length, length), length)
      var word = 0L
      while row < length do
        if Validity.isSet(rightWords, row) then
          val rightRaw = rightValues(row)
          if rightRaw > rightMax || rightRaw < rightMin then overflow()
          if keep(op, java.lang.Long.compare(leftValue, rightRaw * rightFactor)) then
            out(row) = 1.toByte
          word |= 1L << (row & 63)
        if (row & 63) == 63 then
          words(row >>> 6) = word
          word = 0L
        row += 1
      if (length & 63) != 0 then words(length >>> 6) = word
      return BoolColumn.of(out, Validity.fromWords(words, length), length)
    if bothWhole then
      paintPair(
        op,
        leftValues,
        leftFactor,
        leftMax,
        leftMin,
        rightValues,
        rightFactor,
        rightMax,
        rightMin,
        out,
        length,
      )
    else
      var word = 0L
      while row < length do
        if (leftWhole || Validity.isSet(leftWords, row)) &&
          (rightWhole || Validity.isSet(rightWords, row))
        then
          val leftRaw = leftValues(row)
          if leftRaw > leftMax || leftRaw < leftMin then overflow()
          val rightRaw = rightValues(row)
          if rightRaw > rightMax || rightRaw < rightMin then overflow()
          val leftValue = leftRaw * leftFactor
          val rightValue = rightRaw * rightFactor
          if keep(op, java.lang.Long.compare(leftValue, rightValue)) then out(row) = 1.toByte
          word |= 1L << (row & 63)
        if (row & 63) == 63 then
          words(row >>> 6) = word
          word = 0L
        row += 1
      if (length & 63) != 0 then words(length >>> 6) = word
    val validity =
      if bothWhole then Validity.prefixValid(length, length)
      else Validity.fromWords(words, length)
    BoolColumn.of(out, validity, length)

  /** Present rows, equal scale. The operator is chosen once per column. */
  private def paintRaw(
      op: CompareOp,
      left: Array[Long],
      right: Array[Long],
      out: Array[Byte],
      length: Int,
  ): Unit =
    inline def loop(inline pred: (Long, Long) => Boolean): Unit =
      @tailrec def go(row: Int): Unit =
        if row < length then
          if pred(left(row), right(row)) then out(row) = 1.toByte
          go(row + 1)
      go(0)
    op match
      case CompareOp.Gt => loop((l, r) => l > r)
      case CompareOp.Ge => loop((l, r) => l >= r)
      case CompareOp.Lt => loop((l, r) => l < r)
      case CompareOp.Le => loop((l, r) => l <= r)
      case CompareOp.Eq => loop((l, r) => l == r)
      case CompareOp.Ne => loop((l, r) => l != r)
      case CompareOp.Like | CompareOp.Unlike =>
        @tailrec def go(row: Int): Unit =
          if row < length then
            if keep(op, java.lang.Long.compare(left(row), right(row))) then out(row) = 1.toByte
            go(row + 1)
        go(0)

  /**
   * Present varying left against an already scaled constant. A factor of 1 compares the stored
   * values directly in four-row batches without an overflow check; any other factor scales each
   * value after its overflow check.
   */
  private def paintLeft(
      op: CompareOp,
      values: Array[Long],
      factor: Long,
      max: Long,
      min: Long,
      constant: Long,
      out: Array[Byte],
      length: Int,
  ): Unit =
    inline def loop(inline pred: (Long, Long) => Boolean): Unit =
      if factor == 1L then
        val bulk = length - (length & 3)
        @tailrec def bulkLoop(row: Int): Unit =
          if row < bulk then
            out(row) = (if pred(values(row), constant) then 1 else 0).toByte
            out(row + 1) = (if pred(values(row + 1), constant) then 1 else 0).toByte
            out(row + 2) = (if pred(values(row + 2), constant) then 1 else 0).toByte
            out(row + 3) = (if pred(values(row + 3), constant) then 1 else 0).toByte
            bulkLoop(row + 4)
          else tailLoop(row)
        @tailrec def tailLoop(row: Int): Unit =
          if row < length then
            out(row) = (if pred(values(row), constant) then 1 else 0).toByte
            tailLoop(row + 1)
        bulkLoop(0)
      else
        @tailrec def go(row: Int): Unit =
          if row < length then
            val raw = values(row)
            if raw > max || raw < min then overflow()
            if pred(raw * factor, constant) then out(row) = 1.toByte
            go(row + 1)
        go(0)
    op match
      case CompareOp.Gt => loop((v, c) => v > c)
      case CompareOp.Ge => loop((v, c) => v >= c)
      case CompareOp.Lt => loop((v, c) => v < c)
      case CompareOp.Le => loop((v, c) => v <= c)
      case CompareOp.Eq => loop((v, c) => v == c)
      case CompareOp.Ne => loop((v, c) => v != c)
      case CompareOp.Like | CompareOp.Unlike =>
        @tailrec def go(row: Int): Unit =
          if row < length then
            val raw = values(row)
            val scaled =
              if factor == 1L then raw
              else
                if raw > max || raw < min then overflow()
                raw * factor
            if keep(op, java.lang.Long.compare(scaled, constant)) then out(row) = 1.toByte
            go(row + 1)
        go(0)

  /**
   * Present varying right against an already scaled constant. A factor of 1 compares the stored
   * values directly without an overflow check; any other factor scales each value after its
   * overflow check.
   */
  private def paintRight(
      op: CompareOp,
      constant: Long,
      values: Array[Long],
      factor: Long,
      max: Long,
      min: Long,
      out: Array[Byte],
      length: Int,
  ): Unit =
    inline def loop(inline pred: (Long, Long) => Boolean): Unit =
      if factor == 1L then
        @tailrec def go(row: Int): Unit =
          if row < length then
            if pred(constant, values(row)) then out(row) = 1.toByte
            go(row + 1)
        go(0)
      else
        @tailrec def go(row: Int): Unit =
          if row < length then
            val raw = values(row)
            if raw > max || raw < min then overflow()
            if pred(constant, raw * factor) then out(row) = 1.toByte
            go(row + 1)
        go(0)
    op match
      case CompareOp.Gt => loop((c, v) => c > v)
      case CompareOp.Ge => loop((c, v) => c >= v)
      case CompareOp.Lt => loop((c, v) => c < v)
      case CompareOp.Le => loop((c, v) => c <= v)
      case CompareOp.Eq => loop((c, v) => c == v)
      case CompareOp.Ne => loop((c, v) => c != v)
      case CompareOp.Like | CompareOp.Unlike =>
        @tailrec def go(row: Int): Unit =
          if row < length then
            val raw = values(row)
            val scaled =
              if factor == 1L then raw
              else
                if raw > max || raw < min then overflow()
                raw * factor
            if keep(op, java.lang.Long.compare(constant, scaled)) then out(row) = 1.toByte
            go(row + 1)
        go(0)

  /** Both sides vary. A factor of 1 skips that side's multiply and overflow check. */
  private def paintPair(
      op: CompareOp,
      left: Array[Long],
      leftFactor: Long,
      leftMax: Long,
      leftMin: Long,
      right: Array[Long],
      rightFactor: Long,
      rightMax: Long,
      rightMin: Long,
      out: Array[Byte],
      length: Int,
  ): Unit =
    inline def loop(inline pred: (Long, Long) => Boolean): Unit =
      if leftFactor == 1L && rightFactor == 1L then
        @tailrec def go(row: Int): Unit =
          if row < length then
            if pred(left(row), right(row)) then out(row) = 1.toByte
            go(row + 1)
        go(0)
      else if leftFactor == 1L then
        @tailrec def go(row: Int): Unit =
          if row < length then
            val rightRaw = right(row)
            if rightRaw > rightMax || rightRaw < rightMin then overflow()
            if pred(left(row), rightRaw * rightFactor) then out(row) = 1.toByte
            go(row + 1)
        go(0)
      else if rightFactor == 1L then
        @tailrec def go(row: Int): Unit =
          if row < length then
            val leftRaw = left(row)
            if leftRaw > leftMax || leftRaw < leftMin then overflow()
            if pred(leftRaw * leftFactor, right(row)) then out(row) = 1.toByte
            go(row + 1)
        go(0)
      else
        @tailrec def go(row: Int): Unit =
          if row < length then
            val leftRaw = left(row)
            if leftRaw > leftMax || leftRaw < leftMin then overflow()
            val rightRaw = right(row)
            if rightRaw > rightMax || rightRaw < rightMin then overflow()
            if pred(leftRaw * leftFactor, rightRaw * rightFactor) then out(row) = 1.toByte
            go(row + 1)
        go(0)
    op match
      case CompareOp.Gt => loop((l, r) => l > r)
      case CompareOp.Ge => loop((l, r) => l >= r)
      case CompareOp.Lt => loop((l, r) => l < r)
      case CompareOp.Le => loop((l, r) => l <= r)
      case CompareOp.Eq => loop((l, r) => l == r)
      case CompareOp.Ne => loop((l, r) => l != r)
      case CompareOp.Like | CompareOp.Unlike =>
        @tailrec def go(row: Int): Unit =
          if row < length then
            val leftRaw = left(row)
            if leftRaw > leftMax || leftRaw < leftMin then overflow()
            val rightRaw = right(row)
            if rightRaw > rightMax || rightRaw < rightMin then overflow()
            if keep(op, java.lang.Long.compare(leftRaw * leftFactor, rightRaw * rightFactor)) then
              out(row) = 1.toByte
            go(row + 1)
        go(0)

  private def overflow(): Nothing =
    throw ScarletFailure.user(
      s"decimal value does not fit precision ${DecimalRules.MaxPrecision}",
    )

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def castFrom(column: Column, precision: Int, scale: Int, length: Int): Column =
    val out = new Array[Long](length)
    column match
      case source: Int32Column if scale == 0 && precision >= DecimalRules.Int32Precision =>
        val whole = Validity.livePresent(source.validity, source.length)
        if whole then
          var row = 0
          while (row < length) do
            out(row) = source.values(row).toLong
            row += 1
          DecimalColumn.trusted(precision, 0, out, Validity.prefixValid(length, length), length)
        else
          val words = Validity.allocate(length)
          val sourceWords = source.validity.words
          var row = 0
          while (row < length) do
            if Validity.isSet(sourceWords, row) then
              out(row) = source.values(row).toLong
              Validity.setBit(words, row)
            row += 1
          DecimalColumn.trusted(precision, 0, out, Validity.fromWords(words, length), length)
      case source: Int64Column if scale == 0 && precision == DecimalRules.MaxPrecision =>
        val limit = 1_000_000_000_000_000_000L
        val whole = Validity.livePresent(source.validity, source.length)
        if whole then
          var row = 0
          while (row < length) do
            val value = source.values(row)
            if value >= limit || value <= -limit then
              throw ScarletFailure.user(
                s"decimal value does not fit precision $precision",
              )
            out(row) = value
            row += 1
          DecimalColumn.trusted(precision, 0, out, Validity.prefixValid(length, length), length)
        else
          val words = Validity.allocate(length)
          val sourceWords = source.validity.words
          var row = 0
          while (row < length) do
            if Validity.isSet(sourceWords, row) then
              val value = source.values(row)
              if value >= limit || value <= -limit then
                throw ScarletFailure.user(
                  s"decimal value does not fit precision $precision",
                )
              out(row) = value
              Validity.setBit(words, row)
            row += 1
          DecimalColumn.trusted(precision, 0, out, Validity.fromWords(words, length), length)
      case source: Int32Column =>
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (source.isValid(row)) then
            present(row) = true
            out(row) = DecimalRules.fromLong(source.values(row).toLong, precision, scale)
          row += 1
        }
        DecimalColumn.of(precision, scale, out, Validity.packed(present), length)
      case source: Int64Column =>
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (source.isValid(row)) then
            present(row) = true
            out(row) = DecimalRules.fromLong(source.values(row), precision, scale)
          row += 1
        }
        DecimalColumn.of(precision, scale, out, Validity.packed(present), length)
      case source: DecimalColumn =>
        val present = new Array[Boolean](length)
        var row = 0
        while row < length do
          if source.isValid(row) then
            present(row) = true
            out(row) = scaled(
              new java.math.BigDecimal(source.bigAt(row), source.scale),
              precision,
              scale,
              "",
            )
          row += 1
        DecimalColumn.of(precision, scale, out, Validity.packed(present), length)
      case source: Float64Column =>
        fillDecimal(
          length,
          source.isValid,
          row => unscaledDouble(source.values(row), precision, scale),
          precision,
          scale,
        )
      case source: Float32Column =>
        fillDecimal(
          length,
          source.isValid,
          row => unscaledDouble(source.values(row).toDouble, precision, scale),
          precision,
          scale,
        )
      case source: DictUtf8Column =>
        fillDecimal(
          length,
          source.isValid,
          row => unscaledText(source.texts(source.codes(row)), precision, scale),
          precision,
          scale,
        )
      case other =>
        throw ScarletFailure.unsupported(
          s"cannot cast ${other.logicalType} to decimal($precision, $scale)",
        )

  /**
   * The decimal as plain text: the point sits `scale` digits from the right, and scale 0 writes no
   * point. This matches DuckDB, including trailing zeros. `WideExpr` cannot call the I/O writer,
   * so the same layout lives here.
   */
  def decimalText(scale: Int, value: Long): String =
    val digits = java.lang.Math.abs(value).toString
    val body =
      if scale == 0 then digits
      else
        val padded =
          if digits.length <= scale then "0" * (scale - digits.length + 1) + digits else digits
        val point = padded.length - scale
        padded.substring(0, point) + "." + padded.substring(point)
    if value < 0 then "-" + body else body

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def fillDecimal(
      length: Int,
      presentAt: Int => Boolean,
      read: Int => Long,
      precision: Int,
      scale: Int,
  ): Column =
    val out = new Array[Long](length)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      if presentAt(row) then
        present(row) = true
        out(row) = read(row)
      row += 1
    DecimalColumn.of(precision, scale, out, Validity.packed(present), length)

  private def unscaledDouble(value: Double, precision: Int, scale: Int): Long =
    if java.lang.Double.isNaN(value) || java.lang.Double.isInfinite(value) then
      val name = if java.lang.Double.isNaN(value) then "NaN" else "Infinity"
      throw ScarletFailure.user(s"cannot cast $name to decimal($precision, $scale)")
    // The exact binary value, not Double.toString, so 1.005 rounds to 1.00 the way DuckDB does.
    scaled(new BigDecimal(value), precision, scale, "")

  private def unscaledText(text: String, precision: Int, scale: Int): Long =
    val body = trimmed(text)
    if body.isEmpty then notNumber(text)
    val parsed =
      try new BigDecimal(body)
      catch case _: NumberFormatException => notNumber(text)
    scaled(parsed, precision, scale, text)

  private def scaled(exact: BigDecimal, precision: Int, scale: Int, text: String): Long =
    val rounded =
      try exact.setScale(scale, RoundingMode.HALF_UP)
      catch case _: ArithmeticException => unfit(text, precision, scale)
    val unscaled =
      try rounded.unscaledValue.longValueExact()
      catch case _: ArithmeticException => unfit(text, precision, scale)
    if !DecimalRules.fits(unscaled, precision) then unfit(text, precision, scale)
    unscaled

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def trimmed(text: String): String =
    var start = 0
    var end = text.length
    while start < end && Character.isWhitespace(text.charAt(start)) do start += 1
    while end > start && Character.isWhitespace(text.charAt(end - 1)) do end -= 1
    if start == 0 && end == text.length then text else text.substring(start, end)

  private def notNumber(text: String): Nothing =
    throw ScarletFailure.user(s"$text is not a number")

  private def unfit(text: String, precision: Int, scale: Int): Nothing =
    val where = if text.isEmpty then "value" else text
    throw ScarletFailure.user(s"$where does not fit decimal($precision, $scale)")

  /**
   * Keeps rows whose decimal column passes `op` against `constant`. A null does not pass. Other
   * columns are copied in survivor order.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def filter(
      batch: ColumnBatch,
      ordinal: Int,
      op: CompareOp,
      precision: Int,
      scale: Int,
      constant: Long,
  ): ColumnBatch =
    DecimalRules.check(precision, scale)
    if (!DecimalRules.fits(constant, precision)) then
      throw ScarletFailure.user(s"decimal value does not fit precision $precision")
    val column = decimal(columnAt(batch, ordinal))
    val kept = new Array[Int](batch.length)
    var count = 0
    var row = 0
    while (row < column.length) {
      if (column.isValid(row)) then
        val order = DecimalRules.compare(column.values(row), column.scale, constant, scale)
        if (keep(op, order)) then
          kept(count) = row
          count += 1
      row += 1
    }
    val rows = java.util.Arrays.copyOf(kept, count)
    val columns = batch.columns.map(source => take(source, rows, count))
    new ColumnBatch(columns.map(_.logicalType), columns, count)

  /**
   * Keeps rows whose decimal column equals one constant. A null does not pass. An empty list keeps
   * nothing.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def oneOf(
      batch: ColumnBatch,
      ordinal: Int,
      precision: Int,
      scale: Int,
      constants: Vector[Long],
  ): ColumnBatch =
    DecimalRules.check(precision, scale)
    if (constants.exists(constant => !DecimalRules.fits(constant, precision))) then
      throw ScarletFailure.user(s"decimal value does not fit precision $precision")
    val column = decimal(columnAt(batch, ordinal))
    val kept = new Array[Int](batch.length)
    var count = 0
    var row = 0
    while (row < column.length) {
      if (column.isValid(row) && member(column.values(row), column.scale, constants, scale)) then
        kept(count) = row
        count += 1
      row += 1
    }
    val rows = java.util.Arrays.copyOf(kept, count)
    val columns = batch.columns.map(source => take(source, rows, count))
    new ColumnBatch(columns.map(_.logicalType), columns, count)

  private def member(
      value: Long,
      valueScale: Int,
      constants: Vector[Long],
      scale: Int,
  ): Boolean =
    constants.exists { constant =>
      DecimalRules.compare(value, valueScale, constant, scale) == 0
    }

  private def decimals(kind: ColumnKind): (Int, Int) = kind match
    case ColumnKind.Decimal(precision, scale) => (precision, scale)
    case other => throw new IllegalArgumentException(s"decimal result $other")

  private def decimal(column: Column): DecimalColumn = column match
    case values: DecimalColumn => values
    case other =>
      throw ScarletFailure.unsupported(s"expected a decimal, found ${other.logicalType}")

  private def columnAt(batch: ColumnBatch, ordinal: Int): Column =
    batch.columns
      .lift(ordinal)
      .getOrElse(
        throw new IllegalArgumentException(s"column $ordinal outside width ${batch.columns.size}"),
      )

  private def keep(op: CompareOp, order: Int): Boolean = CompareOp.signed(op, order)

  private def take(column: Column, rows: Array[Int], count: Int): Column = column match
    case source: DecimalColumn => DecimalColumn.gather(source, rows, count, count)
    case source: Int32Column =>
      if (source.absence.isDefined) then unsupported(source)
      val (values, validity) = takeInts(source.values, row => source.isValid(row), rows, count)
      Int32Column.of(values, validity, count)
    case source: Int64Column =>
      if (source.absence.isDefined) then unsupported(source)
      val (values, validity) = takeLongs(source.values, row => source.isValid(row), rows, count)
      Int64Column.of(values, validity, count)
    case source: Float64Column =>
      val (values, validity) = takeDoubles(source.values, row => source.isValid(row), rows, count)
      Float64Column.of(values, validity, count)
    case source: Float32Column =>
      val (values, validity) = takeFloats(source.values, row => source.isValid(row), rows, count)
      Float32Column.of(values, validity, count)
    case source: BoolColumn =>
      val (values, validity) = takeBytes(source.values, row => source.isValid(row), rows, count)
      BoolColumn.of(values, validity, count)
    case source: DictUtf8Column =>
      val (codes, validity) = takeInts(source.codes, row => source.isValid(row), rows, count)
      DictUtf8Column.of(source.texts, codes, validity, count)
    case other =>
      throw ScarletFailure.unsupported(s"${other.logicalType} is not supported")

  private def unsupported(column: Column): Nothing =
    throw ScarletFailure.unsupported(s"${column.logicalType} is not supported here")

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def takeLongs(
      values: Array[Long],
      valid: Int => Boolean,
      rows: Array[Int],
      count: Int,
  ): (Array[Long], Validity) =
    val out = new Array[Long](count)
    val present = new Array[Boolean](count)
    var slot = 0
    while (slot < count) {
      val row = rows(slot)
      if (valid(row)) then
        present(slot) = true
        out(slot) = values(row)
      slot += 1
    }
    (out, Validity.packed(present))

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def takeInts(
      values: Array[Int],
      valid: Int => Boolean,
      rows: Array[Int],
      count: Int,
  ): (Array[Int], Validity) =
    val out = new Array[Int](count)
    val present = new Array[Boolean](count)
    var slot = 0
    while (slot < count) {
      val row = rows(slot)
      if (valid(row)) then
        present(slot) = true
        out(slot) = values(row)
      slot += 1
    }
    (out, Validity.packed(present))

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def takeDoubles(
      values: Array[Double],
      valid: Int => Boolean,
      rows: Array[Int],
      count: Int,
  ): (Array[Double], Validity) =
    val out = new Array[Double](count)
    val present = new Array[Boolean](count)
    var slot = 0
    while (slot < count) {
      val row = rows(slot)
      if (valid(row)) then
        present(slot) = true
        out(slot) = values(row)
      slot += 1
    }
    (out, Validity.packed(present))

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def takeFloats(
      values: Array[Float],
      valid: Int => Boolean,
      rows: Array[Int],
      count: Int,
  ): (Array[Float], Validity) =
    val out = new Array[Float](count)
    val present = new Array[Boolean](count)
    var slot = 0
    while (slot < count) {
      val row = rows(slot)
      if (valid(row)) then
        present(slot) = true
        out(slot) = values(row)
      slot += 1
    }
    (out, Validity.packed(present))

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def takeBytes(
      values: Array[Byte],
      valid: Int => Boolean,
      rows: Array[Int],
      count: Int,
  ): (Array[Byte], Validity) =
    val out = new Array[Byte](count)
    val present = new Array[Boolean](count)
    var slot = 0
    while (slot < count) {
      val row = rows(slot)
      if (valid(row)) then
        present(slot) = true
        out(slot) = values(row)
      slot += 1
    }
    (out, Validity.packed(present))
