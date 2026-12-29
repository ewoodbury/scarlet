package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * `TRY_CAST` over a wide batch: the same conversions as `WideExpr.cast`, but a present value that
 * does not parse or does not fit becomes null for that row instead of failing the batch. A float
 * or double to an integer rounds half away from zero on the exact binary value, the way DuckDB
 * does. A decimal to an integer rounds the same way. A null slot stays null.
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
          if (live(row)) then
            tryIntOf(column, row).foreach { value =>
              present(row) = true
              out(row) = value
            }
          row += 1
        }
        Int32Column.of(out, Validity.packed(present), length)
      case ColumnKind.Int64 =>
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then
            tryLongOf(column, row).foreach { value =>
              present(row) = true
              out(row) = value
            }
          row += 1
        }
        Int64Column.of(out, Validity.packed(present), length)
      case ColumnKind.Float32 =>
        val out = new Array[Float](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then
            tryFloatOf(column, row).foreach { value =>
              present(row) = true
              out(row) = value
            }
          row += 1
        }
        Float32Column.of(out, Validity.packed(present), length)
      case ColumnKind.Float64 =>
        val out = new Array[Double](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then
            tryDoubleOf(column, row).foreach { value =>
              present(row) = true
              out(row) = value
            }
          row += 1
        }
        Float64Column.of(out, Validity.packed(present), length)
      case ColumnKind.Decimal(precision, scale) =>
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then
            tryDecimalOf(column, row, precision, scale).foreach { value =>
              present(row) = true
              out(row) = value
            }
          row += 1
        }
        DecimalColumn.of(precision, scale, out, Validity.packed(present), length)
      case ColumnKind.Utf8 =>
        val values = new Array[String](length)
        var row = 0
        while (row < length) {
          if (live(row)) then tryTextOf(column, row).foreach(values.update(row, _))
          row += 1
        }
        // Null slots are absent, as in `cast`. DictUtf8Column.fromIterable takes null entries.
        DictUtf8Column.fromIterable(values)
      case ColumnKind.Date =>
        val out = new Array[Int](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then
            tryDateOf(column, row).foreach { value =>
              present(row) = true
              out(row) = value
            }
          row += 1
        }
        DateColumn.of(out, Validity.packed(present), length)
      case ColumnKind.Timestamp =>
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then
            tryTimestampOf(column, row).foreach { value =>
              present(row) = true
              out(row) = value
            }
          row += 1
        }
        TimestampColumn.of(out, Validity.packed(present), length)
      case ColumnKind.Time =>
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then
            tryTimeOf(column, row).foreach { value =>
              present(row) = true
              out(row) = value
            }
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

  private def tryIntOf(column: Column, row: Int): Option[Int] =
    try
      column match
        case values: Int32Column => Some(values.values(row))
        case values: Int64Column =>
          if (values.values(row) >= Int.MinValue && values.values(row) <= Int.MaxValue) then
            Some(values.values(row).toInt)
          else None
        case values: Float32Column => roundedInt(values.values(row).toDouble)
        case values: Float64Column => roundedInt(values.values(row))
        case values: DecimalColumn =>
          roundedInt(
            new java.math.BigDecimal(
              java.math.BigInteger.valueOf(values.values(row)),
              values.scale,
            ),
          )
        case values: BoolColumn => Some(if values.values(row) != 0 then 1 else 0)
        case texts: DictUtf8Column => Some(intOf(texts.dictionary(texts.codes(row))))
        case _ => None
    catch case _: IllegalArgumentException | _: ArithmeticException => None

  private def tryLongOf(column: Column, row: Int): Option[Long] =
    try
      column match
        case values: Int32Column => Some(values.values(row).toLong)
        case values: Int64Column => Some(values.values(row))
        case values: Float32Column => roundedLong(values.values(row).toDouble)
        case values: Float64Column => roundedLong(values.values(row))
        case values: DecimalColumn =>
          roundedLong(
            new java.math.BigDecimal(
              java.math.BigInteger.valueOf(values.values(row)),
              values.scale,
            ),
          )
        case values: BoolColumn => Some(if values.values(row) != 0 then 1L else 0L)
        case texts: DictUtf8Column => Some(longOf(texts.dictionary(texts.codes(row))))
        case _ => None
    catch case _: IllegalArgumentException | _: ArithmeticException => None

  private def tryFloatOf(column: Column, row: Int): Option[Float] =
    try
      column match
        case values: Int32Column => Some(values.values(row).toFloat)
        case values: Int64Column => Some(values.values(row).toFloat)
        case values: Float32Column => Some(values.values(row))
        case values: Float64Column => Some(values.values(row).toFloat)
        case values: DecimalColumn =>
          Some(DecimalRules.toDouble(values.values(row), values.scale).toFloat)
        case texts: DictUtf8Column => Some(floatOf(texts.dictionary(texts.codes(row))))
        case _ => None
    catch case _: IllegalArgumentException | _: ArithmeticException => None

  private def tryDoubleOf(column: Column, row: Int): Option[Double] =
    try
      column match
        case values: Int32Column => Some(values.values(row).toDouble)
        case values: Int64Column => Some(values.values(row).toDouble)
        case values: Float32Column => Some(values.values(row).toDouble)
        case values: Float64Column => Some(values.values(row))
        case values: DecimalColumn => Some(DecimalRules.toDouble(values.values(row), values.scale))
        case texts: DictUtf8Column => Some(doubleOf(texts.dictionary(texts.codes(row))))
        case _ => None
    catch case _: IllegalArgumentException | _: ArithmeticException => None

  private def tryDecimalOf(column: Column, row: Int, precision: Int, scale: Int): Option[Long] =
    try
      column match
        case values: Int32Column =>
          Some(DecimalRules.fromLong(values.values(row).toLong, precision, scale))
        case values: Int64Column =>
          Some(DecimalRules.fromLong(values.values(row), precision, scale))
        case values: Float32Column => scaledDouble(values.values(row).toDouble, precision, scale)
        case values: Float64Column => scaledDouble(values.values(row), precision, scale)
        case values: DecimalColumn =>
          scaled(
            new java.math.BigDecimal(
              java.math.BigInteger.valueOf(values.values(row)),
              values.scale,
            ),
            precision,
            scale,
          )
        case texts: DictUtf8Column =>
          val body = trimmed(texts.dictionary(texts.codes(row)))
          WideNumberText.hexInteger(body) match
            case Some(value) => scaled(new java.math.BigDecimal(value), precision, scale)
            case None =>
              scaled(
                new java.math.BigDecimal(WideNumberText.dropUnderscores(body)),
                precision,
                scale,
              )
        case _ => None
    catch case _: IllegalArgumentException | _: ArithmeticException => None

  private def tryTextOf(column: Column, row: Int): Option[String] =
    try Some(textOf(column, row))
    catch case _: IllegalArgumentException => None

  private def tryDateOf(column: Column, row: Int): Option[Int] =
    column match
      case values: DateColumn => Some(values.values(row))
      case values: TimestampColumn => Some(DateRule.floorDay(values.values(row)))
      case texts: DictUtf8Column => DateRule.parseDay(texts.dictionary(texts.codes(row)))
      case _ => None

  private def tryTimestampOf(column: Column, row: Int): Option[Long] =
    column match
      case values: TimestampColumn => Some(values.values(row))
      case values: DateColumn =>
        val days = values.values(row).toLong
        if (days >= MinSafeDays && days <= MaxSafeDays) then Some(days * MicrosPerDay) else None
      case texts: DictUtf8Column =>
        val text = texts.dictionary(texts.codes(row))
        DateRule
          .parseMicros(text)
          .orElse(DateRule.parseDay(text).map(_.toLong * MicrosPerDay))
      case _ => None

  private def tryTimeOf(column: Column, row: Int): Option[Long] =
    column match
      case values: TimeColumn => Some(values.values(row))
      case texts: DictUtf8Column => DateRule.parseTime(texts.dictionary(texts.codes(row)))
      case _ => None

  private def roundedInt(value: Double): Option[Int] =
    try
      Some(
        new java.math.BigDecimal(value).setScale(0, java.math.RoundingMode.HALF_UP).intValueExact(),
      )
    catch case _: IllegalArgumentException | _: ArithmeticException => None

  private def roundedInt(value: java.math.BigDecimal): Option[Int] =
    try Some(value.setScale(0, java.math.RoundingMode.HALF_UP).intValueExact())
    catch case _: IllegalArgumentException | _: ArithmeticException => None

  private def roundedLong(value: Double): Option[Long] =
    try
      Some(
        new java.math.BigDecimal(value)
          .setScale(0, java.math.RoundingMode.HALF_UP)
          .longValueExact(),
      )
    catch case _: IllegalArgumentException | _: ArithmeticException => None

  private def roundedLong(value: java.math.BigDecimal): Option[Long] =
    try Some(value.setScale(0, java.math.RoundingMode.HALF_UP).longValueExact())
    catch case _: IllegalArgumentException | _: ArithmeticException => None

  private def scaledDouble(value: Double, precision: Int, scale: Int): Option[Long] =
    if (java.lang.Double.isNaN(value) || java.lang.Double.isInfinite(value)) then None
    else scaled(new java.math.BigDecimal(value), precision, scale)

  private def scaled(exact: java.math.BigDecimal, precision: Int, scale: Int): Option[Long] =
    try
      val unscaled =
        exact.setScale(scale, java.math.RoundingMode.HALF_UP).unscaledValue.longValueExact()
      if (DecimalRules.fits(unscaled, precision)) then Some(unscaled) else None
    catch case _: IllegalArgumentException | _: ArithmeticException => None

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
    WideNumberText.hexInteger(body) match
      case Some(value) => new java.math.BigDecimal(value)
      case None =>
        try
          new java.math.BigDecimal(WideNumberText.dropUnderscores(body))
            .setScale(0, java.math.RoundingMode.HALF_UP)
        catch
          case _: NumberFormatException | _: ArithmeticException =>
            throw new IllegalArgumentException(s"$text is not a number")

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
