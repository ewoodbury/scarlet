package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

import WideExpr.*

/**
 * Casts for [[WideExpr]]: the `cast` arm and its helpers.
 *
 * Casts are the same Java conversions the row path uses. A cast to DATE or TIMESTAMP parses the
 * I/O text forms, midnight-izes a date, and truncates a timestamp toward its day, flooring before
 * the epoch. A decimal beside an int or a long is promoted, and a decimal beside a float becomes a
 * double. A null input leaves the result null, and that slot is unread.
 */
private[scarlet] object WideCast:

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private[scarlet] def cast(column: Column, to: ColumnKind, length: Int): Column =
    val live = presence(column, length)
    to match
      case ColumnKind.Int32 =>
        packedInts(column, length)
      case ColumnKind.Int64 =>
        packedLongs(column, length)
      case ColumnKind.Float64 =>
        val out = new Array[Double](length)
        var row = 0
        while (row < length) {
          if (live.isValid(row)) then out(row) = castDouble(column, row)
          row += 1
        }
        Float64Column.of(out, live, length)
      case ColumnKind.Float32 =>
        val out = new Array[Float](length)
        var row = 0
        while (row < length) {
          if (live.isValid(row)) then out(row) = castFloat(column, row)
          row += 1
        }
        Float32Column.of(out, live, length)
      case ColumnKind.Decimal(precision, scale) =>
        WideDecimal.castFrom(column, precision, scale, length)
      case ColumnKind.Utf8 =>
        column match
          case nested: NestedColumn =>
            nested.kind match
              case _: ColumnKind.List => WideListCast.toText(nested, length)
              case other =>
                throw ScarletFailure.unsupported(s"cannot cast ${other.label} to varchar")
          case _ =>
            val values = new Array[String](length)
            var row = 0
            while (row < length) {
              if (live.isValid(row)) then values(row) = castText(column, row)
              row += 1
            }
            // Null slots are absent, as in BatchCodec.
            DictUtf8Column.fromIterable(values)
      case target: ColumnKind.List =>
        column match
          case texts: DictUtf8Column =>
            WideListCast.fromText(texts, target, tryCast = false, length)
          case nested: NestedColumn =>
            WideListCast.mapList(nested, target, tryCast = false, length)
          case other =>
            throw ScarletFailure.unsupported(
              s"cannot cast ${other.logicalType} to ${target.label}",
            )
      case ColumnKind.Date => dateTarget(column, length)
      case ColumnKind.Timestamp => timestampTarget(column, length)
      case ColumnKind.Time => timeTarget(column, length)
      case ColumnKind.Bool => boolTarget(column, length)
      case ColumnKind.Binary =>
        column match
          case values: BinaryColumn => values
          case other =>
            throw ScarletFailure.unsupported(s"cannot cast ${other.logicalType} to binary")
      case ColumnKind.Uuid =>
        column match
          case values: UuidColumn => values
          case other =>
            throw ScarletFailure.unsupported(s"cannot cast ${other.logicalType} to uuid")
      case _ =>
        throw ScarletFailure.unsupported(s"cannot cast to $to")

  /**
   * A DATE target reads a DATE column's days and a TIMESTAMP column's microseconds, flooring
   * toward the day before the epoch, and parses a string column as `YYYY-MM-DD`. A null slot stays
   * null. A string that is not a date names the text.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def dateTarget(column: Column, length: Int): Column =
    val live = presence(column, length)
    val out = new Array[Int](length)
    var row = 0
    while (row < length) {
      if (live.isValid(row)) then out(row) = dayOf(column, row)
      row += 1
    }
    DateColumn.of(out, live, length)

  private def dayOf(column: Column, row: Int): Int = column match
    case values: DateColumn => values.values(row)
    case values: TimestampColumn => DateRule.floorDay(values.values(row))
    case texts: DictUtf8Column =>
      val text = texts.texts(texts.codes(row))
      DateRule
        .parseDateText(text)
        .getOrElse(throw ScarletFailure.user(s"$text is not a DATE, expected YYYY-MM-DD"))
    case other => throw ScarletFailure.unsupported(s"cannot cast ${other.logicalType} to date")

  /**
   * A TIMESTAMP target reads a DATE column as midnight microseconds and parses a string column as
   * `YYYY-MM-DD[T ]HH:MM:SS[.ffffff]`. A null slot stays null. A string that is not a timestamp
   * names the text, and a day whose midnight would overflow microseconds names the day.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def timestampTarget(column: Column, length: Int): Column =
    val live = presence(column, length)
    val out = new Array[Long](length)
    var row = 0
    while (row < length) {
      if (live.isValid(row)) then out(row) = microsOf(column, row)
      row += 1
    }
    TimestampColumn.of(out, live, length)

  private def microsOf(column: Column, row: Int): Long = column match
    case values: TimestampColumn => values.values(row)
    case values: DateColumn =>
      val days = values.values(row).toLong
      if days < MinSafeDays || days > MaxSafeDays then
        throw ScarletFailure.user(s"the day $days is outside the TIMESTAMP range")
      days * MicrosPerDay
    case texts: DictUtf8Column =>
      val text = texts.texts(texts.codes(row))
      DateRule
        .parseMicros(text)
        .getOrElse(
          throw ScarletFailure.user(
            s"$text is not a TIMESTAMP, expected YYYY-MM-DDTHH:MM:SS[.ffffff]",
          ),
        )
    case other =>
      throw ScarletFailure.unsupported(s"cannot cast ${other.logicalType} to timestamp")

  /**
   * A TIME target reads a TIME column's microseconds or parses a string column as
   * `HH:MM:SS[.ffffff]`. A null slot stays null. A string that is not a time names the text.
   */
  // The cast fills the target array by index; a while loop avoids an iterator allocation.
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def timeTarget(column: Column, length: Int): Column =
    val live = presence(column, length)
    val out = new Array[Long](length)
    var row = 0
    while (row < length) {
      if (live.isValid(row)) then out(row) = timeOf(column, row)
      row += 1
    }
    TimeColumn.of(out, live, length)

  private def timeOf(column: Column, row: Int): Long = column match
    case values: TimeColumn => values.values(row)
    case texts: DictUtf8Column =>
      val text = texts.texts(texts.codes(row))
      DateRule
        .parseTime(text)
        .getOrElse(
          throw ScarletFailure.user(
            s"$text is not a TIME, expected HH:MM:SS[.ffffff]",
          ),
        )
    case other =>
      throw ScarletFailure.unsupported(s"cannot cast ${other.logicalType} to time")

  /**
   * A BOOLEAN target reads a BOOLEAN column as itself and parses a string column as
   * `true`/`false`, `t`/`f`, `1`/`0`, `yes`/`no`, `y`/`n`, in any case. A null slot stays null;
   * any other text names the text.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def boolTarget(column: Column, length: Int): Column =
    val live = presence(column, length)
    val out = new Array[Byte](length)
    var row = 0
    while (row < length) {
      if (live.isValid(row)) then out(row) = if (boolOf(column, row)) 1 else 0
      row += 1
    }
    BoolColumn.of(out, live, length)

  private def boolOf(column: Column, row: Int): Boolean = column match
    case values: BoolColumn => values.values(row) != 0
    case texts: DictUtf8Column =>
      BoolText
        .parse(texts.texts(texts.codes(row)))
        .getOrElse(
          throw ScarletFailure.user(
            s"${texts.texts(texts.codes(row))} is not a BOOLEAN, expected true, false, t, f, 1, 0, " +
              "yes, no, y, or n",
          ),
        )
    case other =>
      throw ScarletFailure.user(s"cannot cast ${other.logicalType} to boolean")

  private val MicrosPerDay = 86_400_000_000L

  // Long range divided by MicrosPerDay, kept one day inside so the product never overflows.
  private val MinSafeDays = -106751990L
  private val MaxSafeDays = 106751990L

  private[scarlet] def castText(column: Column, row: Int): String = column match
    case values: Int32Column => values.values(row).toString
    case values: Int64Column => values.values(row).toString
    case values: DecimalColumn => WideDecimal.decimalText(values.scale, values.values(row))
    case values: BoolColumn => (values.values(row) != 0).toString
    case values: Float32Column => FloatText.float(values.values(row))
    case values: Float64Column => FloatText.double(values.values(row))
    case texts: DictUtf8Column => texts.texts(texts.codes(row))
    case values: DateColumn =>
      val days = values.values(row)
      DateRule
        .dayText(days)
        .getOrElse(
          throw ScarletFailure.user(
            s"$days has no DATE text, its year is outside 0001..9999",
          ),
        )
    case values: TimestampColumn =>
      val micros = values.values(row)
      val text = DateRule
        .microsText(micros)
        .getOrElse(
          throw ScarletFailure.user(
            s"$micros has no TIMESTAMP text, its year is outside 0001..9999",
          ),
        )
      timestampText(text)
    case values: TimeColumn =>
      val micros = values.values(row)
      DateRule
        .timeText(micros)
        .getOrElse(
          throw ScarletFailure.user(s"$micros has no TIME text"),
        )
    case _ => throw ScarletFailure.unsupported(s"cannot cast ${column.logicalType} to varchar")

  private[scarlet] def asDecimal(column: Column, length: Int): Column = column match
    case values: DecimalColumn => values
    case _: Int32Column =>
      WideDecimal.castFrom(column, DecimalRules.Int32Precision, 0, length)
    case _: Int64Column =>
      WideDecimal.castFrom(column, DecimalRules.MaxPrecision, 0, length)
    case other =>
      throw ScarletFailure.user(s"expected a decimal, found ${other.logicalType}")

  private[scarlet] def exactDecimal(left: Column, right: Column): Boolean =
    decimalFamily(left) && decimalFamily(right) && (isDecimalColumn(left) || isDecimalColumn(
      right,
    ))

  private def decimalFamily(column: Column): Boolean = column match
    case _: DecimalColumn | _: Int32Column | _: Int64Column => true
    case _ => false

  private def isDecimalColumn(column: Column): Boolean = column match
    case _: DecimalColumn => true
    case _ => false

  private def castFloat(column: Column, row: Int): Float = column match
    case values: Int32Column => values.values(row).toFloat
    case values: Int64Column => values.values(row).toFloat
    case values: Float32Column => values.values(row)
    case values: Float64Column => values.values(row).toFloat
    case values: DecimalColumn => DecimalRules.toDouble(values.values(row), values.scale).toFloat
    case texts: DictUtf8Column => floatOf(texts.texts(texts.codes(row)))
    case _ => throw ScarletFailure.unsupported(s"cannot cast ${column.logicalType} to float")

  private[scarlet] def castDouble(column: Column, row: Int): Double = column match
    case values: Int32Column => values.values(row).toDouble
    case values: Int64Column => values.values(row).toDouble
    case values: Float32Column => values.values(row).toDouble
    case values: Float64Column => values.values(row)
    case values: DecimalColumn => DecimalRules.toDouble(values.values(row), values.scale)
    case texts: DictUtf8Column => doubleOf(texts.texts(texts.codes(row)))
    case _ => throw ScarletFailure.unsupported(s"cannot cast ${column.logicalType} to double")

  /**
   * `DateRule.microsText` writes `T` and a six-digit fraction. This cast uses a space, and drops
   * trailing zeros in that fraction, which is the text DuckDB prints. Other timestamp formatters
   * stay on `T`.
   */
  private def timestampText(text: String): String =
    val spaced = text.replace("T", " ")
    val dot = spaced.indexOf('.')
    if dot < 0 then spaced
    else
      val end = fractionEnd(spaced, dot, spaced.length)
      if end == dot then spaced.substring(0, dot) else spaced.substring(0, end)

  @scala.annotation.tailrec
  private def fractionEnd(text: String, dot: Int, end: Int): Int =
    if end > dot + 1 && text.charAt(end - 1) == '0' then fractionEnd(text, dot, end - 1) else end

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def packedInts(column: Column, length: Int): Column =
    val live = presence(column, length)
    val out = new Array[Int](length)
    var row = 0
    while (row < length) {
      if (live.isValid(row)) then out(row) = intFrom(column, row)
      row += 1
    }
    Int32Column.of(out, live, length)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def packedLongs(column: Column, length: Int): Column =
    val live = presence(column, length)
    val out = new Array[Long](length)
    var row = 0
    while (row < length) {
      if (live.isValid(row)) then out(row) = longFrom(column, row)
      row += 1
    }
    Int64Column.of(out, live, length)

  /**
   * An int from any numeric or text source, rounding a float half to even and a decimal half away.
   */
  private def intFrom(column: Column, row: Int): Int = column match
    case values: Int32Column => values.values(row)
    case values: Int64Column =>
      try Math.toIntExact(values.values(row))
      catch
        case _: ArithmeticException =>
          throw ScarletFailure.user(s"${values.values(row)} does not fit in an INT32")
    case values: Float32Column => CastRounding.toInt(values.values(row).toDouble)
    case values: Float64Column => CastRounding.toInt(values.values(row))
    case values: DecimalColumn => DecimalRules.roundToInt(values.values(row), values.scale)
    case texts: DictUtf8Column => intOf(texts.texts(texts.codes(row)))
    case other =>
      throw ScarletFailure.user(s"cannot cast ${other.logicalType} to an integer")

  /**
   * A long from any numeric or text source, rounding a float half to even and a decimal half away.
   */
  private def longFrom(column: Column, row: Int): Long = column match
    case values: Int32Column => values.values(row).toLong
    case values: Int64Column => values.values(row)
    case values: Float32Column => CastRounding.toLong(values.values(row).toDouble)
    case values: Float64Column => CastRounding.toLong(values.values(row))
    case values: DecimalColumn => DecimalRules.roundToLong(values.values(row), values.scale)
    case texts: DictUtf8Column => longOf(texts.texts(texts.codes(row)))
    case other =>
      throw ScarletFailure.user(s"cannot cast ${other.logicalType} to an integer")
