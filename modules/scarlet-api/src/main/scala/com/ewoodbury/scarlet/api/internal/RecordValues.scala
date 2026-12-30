package com.ewoodbury.scarlet.api.internal

import com.ewoodbury.scarlet.core.internal.{DecimalRules, ScarletFailure}
import com.ewoodbury.scarlet.core.{Cell, ColumnKind}

/** Shared conversions for record and case-class bridges. Messages name the field. */
private[scarlet] object RecordValues:

  def user(field: String, detail: String): Nothing =
    throw ScarletFailure.user(s"field $field $detail")

  def unsupportedType(field: String, typeName: String): Nothing =
    throw ScarletFailure.unsupported(s"field $field of type $typeName is not supported")

  def missing(field: String): Nothing =
    throw ScarletFailure.user(s"field $field is missing")

  def duplicated(field: String): Nothing =
    throw ScarletFailure.user(s"field $field is duplicated")

  def kindMismatch(field: String, found: ColumnKind, expected: String): Nothing =
    throw ScarletFailure.user(s"field $field is $found, expected $expected")

  def nullField(field: String): Nothing =
    throw ScarletFailure.user(s"field $field is null")

  def notRecord(name: String): Nothing =
    throw ScarletFailure.user(s"$name is not a record")

  def needsField(what: String): Nothing =
    throw ScarletFailure.user(s"$what needs a field")

  def decimalKind(field: String, values: Iterable[java.math.BigDecimal]): ColumnKind =
    val present = values.iterator.toVector
    if present.isEmpty then ColumnKind.Decimal(1, 0)
    else
      val normalized = present.map(plain)
      val scale = normalized.iterator.map(_.scale).foldLeft(0)(math.max)
      if scale > DecimalRules.MaxPrecision then user(field, s"decimal scale $scale exceeds 18")
      val unscaled = normalized.map(value => unscaledAt(field, value, scale))
      val width = unscaled.iterator.map(digits).foldLeft(0)(math.max)
      val precision = math.max(scale, width)
      if precision > DecimalRules.MaxPrecision then
        user(field, s"decimal precision $precision exceeds 18")
      if !unscaled.forall(value => DecimalRules.fits(value, precision)) then
        user(field, s"does not fit decimal($precision, $scale)")
      ColumnKind.Decimal(precision, scale)

  def decimalCell(field: String, value: java.math.BigDecimal, kind: ColumnKind): Cell =
    kind match
      case ColumnKind.Decimal(precision, scale) =>
        Cell.Decimal(precision, scale, unscaledAt(field, plain(value), scale))
      case other =>
        kindMismatch(field, other, "decimal")

  def readDecimal(field: String, cell: Cell): java.math.BigDecimal = cell match
    case Cell.Decimal(_, scale, value) => java.math.BigDecimal.valueOf(value, scale)
    case Cell.WideDecimal(_, scale, value) => new java.math.BigDecimal(value, scale)
    case _ => user(field, "is not a decimal")

  def dateDays(field: String, value: java.time.LocalDate): Int =
    val epoch = value.toEpochDay
    if epoch < Int.MinValue.toLong || epoch > Int.MaxValue.toLong then
      user(field, "does not fit a date")
    else epoch.toInt

  def readDate(field: String, cell: Cell): java.time.LocalDate = cell match
    case Cell.Date(days) =>
      try java.time.LocalDate.ofEpochDay(days.toLong)
      catch case _: java.time.DateTimeException => user(field, "does not fit a date")
    case _ => user(field, "is not a date")

  def timestampMicros(field: String, seconds: Long, nanos: Int): Long =
    if nanos % 1000 != 0 then user(field, "does not fit a timestamp")
    try Math.addExact(Math.multiplyExact(seconds, 1000000L), nanos.toLong / 1000L)
    catch case _: ArithmeticException => user(field, "does not fit a timestamp")

  def fromInstant(field: String, value: java.time.Instant): Long =
    timestampMicros(field, value.getEpochSecond, value.getNano)

  def fromLocalDateTime(field: String, value: java.time.LocalDateTime): Long =
    val instant =
      try value.toInstant(java.time.ZoneOffset.UTC)
      catch case _: java.time.DateTimeException => user(field, "does not fit a timestamp")
    fromInstant(field, instant)

  def readInstant(field: String, cell: Cell): java.time.Instant = cell match
    case Cell.Timestamp(micros) =>
      val seconds = Math.floorDiv(micros, 1000000L)
      val nanos = Math.floorMod(micros, 1000000L) * 1000L
      try java.time.Instant.ofEpochSecond(seconds, nanos)
      catch
        case _: java.time.DateTimeException | _: ArithmeticException =>
          user(field, "does not fit a timestamp")
    case _ => user(field, "is not a timestamp")

  def readLocalDateTime(field: String, cell: Cell): java.time.LocalDateTime =
    java.time.LocalDateTime.ofInstant(readInstant(field, cell), java.time.ZoneOffset.UTC)

  def timeMicros(field: String, value: java.time.LocalTime): Long =
    val nanos = value.toNanoOfDay
    if nanos % 1000L != 0L then user(field, "does not fit a time")
    nanos / 1000L

  def readTime(field: String, cell: Cell): java.time.LocalTime = cell match
    case Cell.Time(micros) =>
      try java.time.LocalTime.ofNanoOfDay(Math.multiplyExact(micros, 1000L))
      catch
        case _: java.time.DateTimeException | _: ArithmeticException =>
          user(field, "does not fit a time")
    case _ => user(field, "is not a time")

  private def plain(value: java.math.BigDecimal): java.math.BigDecimal =
    if value.scale < 0 then value.setScale(0) else value

  private def unscaledAt(field: String, value: java.math.BigDecimal, scale: Int): Long =
    val shifted =
      try value.setScale(scale, java.math.RoundingMode.UNNECESSARY)
      catch case _: ArithmeticException => user(field, "does not fit a decimal")
    try shifted.unscaledValue().longValueExact()
    catch case _: ArithmeticException => user(field, "does not fit a decimal")

  private def digits(value: Long): Int =
    val text = java.lang.Long.toString(value)
    if text.charAt(0) == '-' then text.length - 1 else text.length
