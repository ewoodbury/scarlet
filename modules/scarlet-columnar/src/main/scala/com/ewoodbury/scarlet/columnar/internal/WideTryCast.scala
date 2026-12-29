package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * `TRY_CAST` over a wide batch: the same conversions as `WideExpr.cast`, but a present value that
 * does not parse or does not fit becomes null for that row instead of failing the batch. A float
 * or double to an integer rounds half away from zero on the exact binary value, the way DuckDB
 * does. A decimal to an integer rounds the same way. A null slot stays null.
 *
 * Each per-kind loop writes the primitive result and a validity bit directly; a failed parse or
 * range check leaves the row null. No `Option`, boxing, or closure is used per row.
 */
private[scarlet] object WideTryCast:
  /**
   * `TRY_CAST`: the same conversions as [[cast]], but a present value that does not parse or does
   * not fit becomes null for that row instead of failing the batch. A float or double to an
   * integer rounds half away from zero on the exact binary value, the way DuckDB does. A decimal
   * to an integer rounds the same way. A null slot stays null.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def tryCast(column: Column, to: ColumnKind, length: Int): Column =
    val live = presence(column, length)
    to match
      case ColumnKind.Int32 =>
        val out = new Array[Int](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then present(row) = intAt(column, row, out)
          row += 1
        }
        Int32Column.of(out, Validity.packed(present), length)
      case ColumnKind.Int64 =>
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then present(row) = longAt(column, row, out)
          row += 1
        }
        Int64Column.of(out, Validity.packed(present), length)
      case ColumnKind.Float32 =>
        val out = new Array[Float](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then present(row) = floatAt(column, row, out)
          row += 1
        }
        Float32Column.of(out, Validity.packed(present), length)
      case ColumnKind.Float64 =>
        val out = new Array[Double](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then present(row) = doubleAt(column, row, out)
          row += 1
        }
        Float64Column.of(out, Validity.packed(present), length)
      case ColumnKind.Decimal(precision, scale) =>
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then present(row) = decimalAt(column, row, precision, scale, out)
          row += 1
        }
        DecimalColumn.of(precision, scale, out, Validity.packed(present), length)
      case ColumnKind.Utf8 =>
        val values = new Array[String](length)
        var row = 0
        while (row < length) {
          if (live(row)) then textAt(column, row, values)
          row += 1
        }
        // Null slots are absent, as in `cast`. DictUtf8Column.fromIterable takes null entries.
        DictUtf8Column.fromIterable(values)
      case ColumnKind.Date =>
        val out = new Array[Int](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then present(row) = dateAt(column, row, out)
          row += 1
        }
        DateColumn.of(out, Validity.packed(present), length)
      case ColumnKind.Timestamp =>
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then present(row) = timestampAt(column, row, out)
          row += 1
        }
        TimestampColumn.of(out, Validity.packed(present), length)
      case ColumnKind.Time =>
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then present(row) = timeAt(column, row, out)
          row += 1
        }
        TimeColumn.of(out, Validity.packed(present), length)
      case ColumnKind.Binary =>
        column match
          case values: BinaryColumn => values
          case _ =>
            throw new IllegalArgumentException(s"cannot cast ${column.logicalType} to binary")
      case ColumnKind.Uuid =>
        column match
          case values: UuidColumn => values
          case _ =>
            throw new IllegalArgumentException(s"cannot cast ${column.logicalType} to uuid")
      case _ =>
        throw new IllegalArgumentException(s"cannot cast to $to")

  private def intAt(column: Column, row: Int, out: Array[Int]): Boolean =
    try
      column match
        case values: Int32Column =>
          out(row) = values.values(row)
          true
        case values: Int64Column =>
          if (values.values(row) >= Int.MinValue && values.values(row) <= Int.MaxValue) then
            out(row) = values.values(row).toInt
            true
          else false
        case values: Float32Column =>
          out(row) = roundedInt(values.values(row).toDouble)
          true
        case values: Float64Column =>
          out(row) = roundedInt(values.values(row))
          true
        case values: DecimalColumn =>
          out(row) = roundedInt(
            new java.math.BigDecimal(
              java.math.BigInteger.valueOf(values.values(row)),
              values.scale,
            ),
          )
          true
        case values: BoolColumn =>
          out(row) = if values.values(row) != 0 then 1 else 0
          true
        case texts: DictUtf8Column =>
          out(row) = intOf(texts.dictionary(texts.codes(row)))
          true
        case _ => false
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  private def longAt(column: Column, row: Int, out: Array[Long]): Boolean =
    try
      column match
        case values: Int32Column =>
          out(row) = values.values(row).toLong
          true
        case values: Int64Column =>
          out(row) = values.values(row)
          true
        case values: Float32Column =>
          out(row) = roundedLong(values.values(row).toDouble)
          true
        case values: Float64Column =>
          out(row) = roundedLong(values.values(row))
          true
        case values: DecimalColumn =>
          out(row) = roundedLong(
            new java.math.BigDecimal(
              java.math.BigInteger.valueOf(values.values(row)),
              values.scale,
            ),
          )
          true
        case values: BoolColumn =>
          out(row) = if values.values(row) != 0 then 1L else 0L
          true
        case texts: DictUtf8Column =>
          out(row) = longOf(texts.dictionary(texts.codes(row)))
          true
        case _ => false
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  private def floatAt(column: Column, row: Int, out: Array[Float]): Boolean =
    try
      column match
        case values: Int32Column =>
          out(row) = values.values(row).toFloat
          true
        case values: Int64Column =>
          out(row) = values.values(row).toFloat
          true
        case values: Float32Column =>
          out(row) = values.values(row)
          true
        case values: Float64Column =>
          out(row) = values.values(row).toFloat
          true
        case values: DecimalColumn =>
          out(row) = DecimalRules.toDouble(values.values(row), values.scale).toFloat
          true
        case texts: DictUtf8Column =>
          out(row) = floatOf(texts.dictionary(texts.codes(row)))
          true
        case _ => false
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  private def doubleAt(column: Column, row: Int, out: Array[Double]): Boolean =
    try
      column match
        case values: Int32Column =>
          out(row) = values.values(row).toDouble
          true
        case values: Float32Column =>
          out(row) = values.values(row).toDouble
          true
        case values: Int64Column =>
          out(row) = values.values(row).toDouble
          true
        case values: Float64Column =>
          out(row) = values.values(row)
          true
        case values: DecimalColumn =>
          out(row) = DecimalRules.toDouble(values.values(row), values.scale)
          true
        case texts: DictUtf8Column =>
          out(row) = doubleOf(texts.dictionary(texts.codes(row)))
          true
        case _ => false
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  private def decimalAt(
      column: Column,
      row: Int,
      precision: Int,
      scale: Int,
      out: Array[Long],
  ): Boolean =
    try
      column match
        case values: Int32Column =>
          out(row) = DecimalRules.fromLong(values.values(row).toLong, precision, scale)
          true
        case values: Int64Column =>
          out(row) = DecimalRules.fromLong(values.values(row), precision, scale)
          true
        case values: Float32Column =>
          out(row) = scaledDouble(values.values(row).toDouble, precision, scale)
          true
        case values: Float64Column =>
          out(row) = scaledDouble(values.values(row), precision, scale)
          true
        case values: DecimalColumn =>
          out(row) = scaled(
            new java.math.BigDecimal(
              java.math.BigInteger.valueOf(values.values(row)),
              values.scale,
            ),
            precision,
            scale,
          )
          true
        case texts: DictUtf8Column =>
          val body = trimmed(texts.dictionary(texts.codes(row)))
          WideNumberText.decimalOf(body) match
            case Some(value) =>
              out(row) = scaled(value, precision, scale)
              true
            case None => false
        case _ => false
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  private def textAt(column: Column, row: Int, out: Array[String]): Unit =
    try out(row) = textOf(column, row)
    catch case _: IllegalArgumentException => ()

  private def dateAt(column: Column, row: Int, out: Array[Int]): Boolean =
    column match
      case values: DateColumn =>
        out(row) = values.values(row)
        true
      case values: TimestampColumn =>
        out(row) = DateRule.floorDay(values.values(row))
        true
      case texts: DictUtf8Column =>
        DateRule.parseDay(texts.dictionary(texts.codes(row))) match
          case Some(days) =>
            out(row) = days
            true
          case None => false
      case _ => false

  private def timestampAt(column: Column, row: Int, out: Array[Long]): Boolean =
    column match
      case values: TimestampColumn =>
        out(row) = values.values(row)
        true
      case values: DateColumn =>
        val days = values.values(row).toLong
        if (days >= MinSafeDays && days <= MaxSafeDays) then
          out(row) = days * MicrosPerDay
          true
        else false
      case texts: DictUtf8Column =>
        val text = texts.dictionary(texts.codes(row))
        DateRule.parseMicros(text) match
          case Some(micros) =>
            out(row) = micros
            true
          case None =>
            DateRule.parseDay(text) match
              case Some(days) =>
                out(row) = days.toLong * MicrosPerDay
                true
              case None => false
      case _ => false

  private def timeAt(column: Column, row: Int, out: Array[Long]): Boolean =
    column match
      case values: TimeColumn =>
        out(row) = values.values(row)
        true
      case texts: DictUtf8Column =>
        DateRule.parseTime(texts.dictionary(texts.codes(row))) match
          case Some(micros) =>
            out(row) = micros
            true
          case None => false
      case _ => false

  private def roundedInt(value: Double): Int =
    new java.math.BigDecimal(value).setScale(0, java.math.RoundingMode.HALF_UP).intValueExact()

  private def roundedInt(value: java.math.BigDecimal): Int =
    value.setScale(0, java.math.RoundingMode.HALF_UP).intValueExact()

  private def roundedLong(value: Double): Long =
    new java.math.BigDecimal(value)
      .setScale(0, java.math.RoundingMode.HALF_UP)
      .longValueExact()

  private def roundedLong(value: java.math.BigDecimal): Long =
    value.setScale(0, java.math.RoundingMode.HALF_UP).longValueExact()

  private def scaledDouble(value: Double, precision: Int, scale: Int): Long =
    if (java.lang.Double.isNaN(value) || java.lang.Double.isInfinite(value)) then
      throw new IllegalArgumentException(s"$value does not fit in a DECIMAL($precision, $scale)")
    else scaled(new java.math.BigDecimal(value), precision, scale)

  private def scaled(exact: java.math.BigDecimal, precision: Int, scale: Int): Long =
    val unscaled =
      exact.setScale(scale, java.math.RoundingMode.HALF_UP).unscaledValue.longValueExact()
    if (DecimalRules.fits(unscaled, precision)) then unscaled
    else
      throw new IllegalArgumentException(s"$exact does not fit in a DECIMAL($precision, $scale)")

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def presence(column: Column, length: Int): Array[Boolean] =
    val bits = new Array[Boolean](length)
    var row = 0
    while (row < length) {
      bits(row) = column.isValid(row)
      row += 1
    }
    bits

  private def floatOf(text: String): Float =
    try floatTextOf(text).toFloat
    catch
      case _: NumberFormatException => throw new IllegalArgumentException(s"$text is not a number")

  private def doubleOf(text: String): Double =
    try floatTextOf(text)
    catch
      case _: NumberFormatException => throw new IllegalArgumentException(s"$text is not a number")

  private def floatTextOf(text: String): Double =
    val body = trimmed(text)
    if body.isEmpty then throw new IllegalArgumentException(s"$text is not a number")
    else
      body.toLowerCase(java.util.Locale.ROOT) match
        case "inf" | "+inf" | "infinity" | "+infinity" => Double.PositiveInfinity
        case "-inf" | "-infinity" => Double.NegativeInfinity
        case "nan" => Double.NaN
        case _ => java.lang.Double.parseDouble(WideNumberText.dropUnderscores(body))

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def trimmed(text: String): String =
    var start = 0
    var end = text.length
    while start < end && Character.isWhitespace(text.charAt(start)) do start += 1
    while end > start && Character.isWhitespace(text.charAt(end - 1)) do end -= 1
    if start == 0 && end == text.length then text else text.substring(start, end)

  private def intOf(text: String): Int =
    try whole(text).intValueExact()
    catch
      case _: ArithmeticException =>
        throw new IllegalArgumentException(s"$text does not fit in an INT32")

  private def longOf(text: String): Long =
    try whole(text).longValueExact()
    catch
      case _: ArithmeticException =>
        throw new IllegalArgumentException(s"$text does not fit in an INT64")

  private def whole(text: String): java.math.BigDecimal =
    val body = trimmed(text)
    if body.isEmpty then throw new IllegalArgumentException(s"$text is not a number")
    WideNumberText
      .wholeOf(body)
      .getOrElse(throw new IllegalArgumentException(s"$text is not a number"))

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def textOf(column: Column, row: Int): String = column match
    case values: Int32Column => values.values(row).toString
    case values: Int64Column => values.values(row).toString
    case values: DecimalColumn => WideDecimal.decimalText(values.scale, values.values(row))
    case values: BoolColumn => (values.values(row) != 0).toString
    case texts: DictUtf8Column => texts.dictionary(texts.codes(row))
    case values: DateColumn =>
      DateRule
        .dayText(values.values(row))
        .getOrElse(throw new IllegalArgumentException(s"${values.values(row)} has no DATE text"))
    case values: TimestampColumn =>
      val text = DateRule
        .microsText(values.values(row))
        .getOrElse(
          throw new IllegalArgumentException(s"${values.values(row)} has no TIMESTAMP text"),
        )
      val spaced = text.replace("T", " ")
      val dot = spaced.indexOf('.')
      if dot < 0 then spaced
      else
        var end = spaced.length
        while end > dot + 1 && spaced.charAt(end - 1) == '0' do end -= 1
        if end == dot then spaced.substring(0, dot) else spaced.substring(0, end)
    case values: TimeColumn =>
      DateRule
        .timeText(values.values(row))
        .getOrElse(throw new IllegalArgumentException(s"${values.values(row)} has no TIME text"))
    case other =>
      throw new IllegalArgumentException(s"cannot cast ${other.logicalType} to varchar")

  private val MicrosPerDay = 86_400_000_000L

  // Long range divided by MicrosPerDay, kept one day inside so the product never overflows.
  private val MinSafeDays = -106751990L
  private val MaxSafeDays = 106751990L
