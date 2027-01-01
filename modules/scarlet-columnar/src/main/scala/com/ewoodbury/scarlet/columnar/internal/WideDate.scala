package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.{DateRule, DateUnits, ScarletFailure}

/**
 * Calendar year, month, day, hour, second, dow, doy, quarter, ISO week, isodow, or isoyear.
 *
 * An int32 day and a date use the day readers. An int64 epoch uses the epoch readers. A timestamp
 * is microseconds, so the epoch readers see whole seconds. Hour and second of a time of day use
 * those same seconds. A null cell stays null. An int32 or date hour or second is 0. Year of a time
 * is refused.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object WideDate:

  def year(column: Column, count: Int): Int32Column =
    part(column, count, DateRule.yearOfDay, DateRule.yearOfEpoch, "year")

  def month(column: Column, count: Int): Int32Column =
    part(column, count, DateRule.monthOfDay, DateRule.monthOfEpoch, "month")

  def day(column: Column, count: Int): Int32Column =
    part(column, count, DateRule.dayOfMonth, DateRule.dayOfEpoch, "day")

  def hour(column: Column, count: Int): Int32Column =
    part(column, count, DateRule.hourOfDay, DateRule.hourOfEpoch, "hour", clock = true)

  def second(column: Column, count: Int): Int32Column =
    part(column, count, DateRule.secondOfDay, DateRule.secondOfEpoch, "second", clock = true)

  def dow(column: Column, count: Int): Int32Column =
    part(column, count, DateRule.dowOfDay, DateRule.dowOfEpoch, "dow")

  def doy(column: Column, count: Int): Int32Column =
    part(column, count, DateRule.doyOfDay, DateRule.doyOfEpoch, "doy")

  def quarter(column: Column, count: Int): Int32Column =
    part(column, count, DateRule.quarterOfDay, DateRule.quarterOfEpoch, "quarter")

  def week(column: Column, count: Int): Int32Column =
    part(column, count, DateRule.weekOfDay, DateRule.weekOfEpoch, "week")

  def isodow(column: Column, count: Int): Int32Column =
    part(column, count, DateRule.isodowOfDay, DateRule.isodowOfEpoch, "isodow")

  def isoyear(column: Column, count: Int): Int32Column =
    part(column, count, DateRule.isoyearOfDay, DateRule.isoyearOfEpoch, "isoyear")

  /**
   * Part boundaries crossed from `start` to `end`: part 0 is days, 1 is calendar months, 2 is
   * calendar years. A null on either side stays null. Both sides are dates.
   */
  def diff(start: Column, end: Column, part: Int, count: Int): Int64Column =
    (start, end) match
      case (starts: DateColumn, ends: DateColumn) =>
        val values = new Array[Long](count)
        val present = new Array[Boolean](count)
        var row = 0
        while row < count do
          if starts.isValid(row) && ends.isValid(row) then
            present(row) = true
            values(row) = crossed(starts.values(row), ends.values(row), part)
          row += 1
        Int64Column.of(values, Validity.pack(count, at => present(at)), count)
      case (start, end) =>
        throw ScarletFailure.unsupported(
          s"date_diff of ${start.logicalType} and ${end.logicalType} is not supported",
        )

  private def crossed(start: Int, end: Int, part: Int): Long =
    part match
      case 0 => end.toLong - start.toLong
      case 1 =>
        (DateRule.yearOfDay(end) - DateRule.yearOfDay(start)).toLong * 12L +
          (DateRule.monthOfDay(end) - DateRule.monthOfDay(start)).toLong
      case _ => (DateRule.yearOfDay(end) - DateRule.yearOfDay(start)).toLong

  /** `MAKE_DATE` of int or long year, month, and day columns. A null part stays null. */
  def makeDate(year: Column, month: Column, day: Column, count: Int): DateColumn =
    def partOf(column: Column, row: Int, name: String): Option[Int] = column match
      case values: Int32Column => if values.isValid(row) then Some(values.values(row)) else None
      case values: Int64Column =>
        if values.isValid(row) then
          if values.values(row) >= Int.MinValue && values.values(row) <= Int.MaxValue then
            Some(values.values(row).toInt)
          else
            throw ScarletFailure.user(
              s"make_date $name ${values.values(row)} is outside int range",
            )
        else None
      case other =>
        throw ScarletFailure.unsupported(
          s"make_date $name of ${other.logicalType} is not supported",
        )
    val out = new Array[Int](count)
    val present = new Array[Boolean](count)
    var row = 0
    while (row < count) {
      (partOf(year, row, "year"), partOf(month, row, "month"), partOf(day, row, "day")) match
        case (Some(y), Some(m), Some(d)) =>
          DateRule.dayOf(y, m, d) match
            case Some(days) =>
              present(row) = true
              out(row) = days
            case None =>
              throw ScarletFailure.user(s"make_date($y, $m, $d) is not a calendar date")
        case _ => ()
      row += 1
    }
    DateColumn.of(out, Validity.pack(count, at => present(at)), count)

  /** `LAST_DAY` of a date or timestamp. A null stays null. */
  def lastDay(column: Column, count: Int): DateColumn =
    val out = new Array[Int](count)
    val present = new Array[Boolean](count)
    var row = 0
    while (row < count) {
      column match
        case dates: DateColumn =>
          if dates.isValid(row) then
            present(row) = true
            out(row) = DateRule.lastDayOf(dates.values(row))
        case stamps: TimestampColumn =>
          if stamps.isValid(row) then
            present(row) = true
            out(row) = DateRule.lastDayOf(DateRule.floorDay(stamps.values(row)))
        case other =>
          throw ScarletFailure.unsupported(s"last_day of ${other.logicalType} is not supported")
      row += 1
    }
    DateColumn.of(out, Validity.pack(count, at => present(at)), count)

  /** A date or timestamp moved by a literal interval. A null stays null. */
  def step(column: Column, count: Int, unit: Int, subtract: Boolean, rows: Int): Column =
    column match
      case dates: DateColumn if calendar(unit) =>
        stampsOut(
          rows,
          dates.isValid,
          row => shiftDay(dates.values(row), count, unit, subtract).map(DateRule.midnightMicros),
        )
      case dates: DateColumn if clock(unit) =>
        stampsOut(
          rows,
          dates.isValid,
          row => shiftDayToStamp(dates.values(row), count, unit, subtract),
        )
      case stamps: TimestampColumn =>
        stampsOut(
          rows,
          stamps.isValid,
          row => shiftStamp(stamps.values(row), count, unit, subtract),
        )
      case other =>
        throw ScarletFailure.unsupported(s"an interval of ${other.logicalType} is not supported")

  /** `date_trunc` to a day, week, month, quarter, or year. A null stays null. */
  def trunc(column: Column, unit: Int, rows: Int): Column =
    column match
      case dates: DateColumn =>
        stampsOut(
          rows,
          dates.isValid,
          row => truncDay(dates.values(row), unit).map(DateRule.midnightMicros),
        )
      case stamps: TimestampColumn =>
        stampsOut(rows, stamps.isValid, row => truncStamp(stamps.values(row), unit))
      case other =>
        throw ScarletFailure.unsupported(s"date_trunc of ${other.logicalType} is not supported")

  private def calendar(unit: Int): Boolean =
    unit == DateUnits.Day || unit == DateUnits.Month || unit == DateUnits.Year

  private def clock(unit: Int): Boolean =
    unit == DateUnits.Hour || unit == DateUnits.Minute || unit == DateUnits.Second

  private def stampsOut(
      rows: Int,
      valid: Int => Boolean,
      at: Int => Option[Long],
  ): TimestampColumn =
    val out = new Array[Long](rows)
    val present = new Array[Boolean](rows)
    var row = 0
    while row < rows do
      if valid(row) then
        at(row) match
          case Some(micros) =>
            present(row) = true
            out(row) = micros
          case None =>
            throw ScarletFailure.user("that interval is outside the supported years")
      row += 1
    TimestampColumn.of(out, Validity.pack(rows, at => present(at)), rows)

  private def shiftDay(day: Int, count: Int, unit: Int, subtract: Boolean): Option[Int] =
    val signed = if subtract then -count else count
    unit match
      case DateUnits.Day => Some(DateRule.minusDays(day, -signed))
      case DateUnits.Month => DateRule.shiftMonths(day, signed)
      case DateUnits.Year => DateRule.shiftMonths(day, signed * 12)
      case _ => None

  private def shiftDayToStamp(day: Int, count: Int, unit: Int, subtract: Boolean): Option[Long] =
    Some(DateRule.midnightMicros(day) + signedMicros(count, unit, subtract))

  private def shiftStamp(micros: Long, count: Int, unit: Int, subtract: Boolean): Option[Long] =
    val signed = if subtract then -count else count
    unit match
      case DateUnits.Day | DateUnits.Hour | DateUnits.Minute | DateUnits.Second =>
        Some(micros + signedMicros(count, unit, subtract))
      case DateUnits.Month => shiftStampMonths(micros, signed)
      case DateUnits.Year => shiftStampMonths(micros, signed * 12)
      case _ => None

  private def shiftStampMonths(micros: Long, months: Int): Option[Long] =
    val day = DateRule.floorDay(micros)
    DateRule.shiftMonths(day, months).map { next =>
      DateRule.midnightMicros(next) + (micros - DateRule.midnightMicros(day))
    }

  private def signedMicros(count: Int, unit: Int, subtract: Boolean): Long =
    val magnitude = count.toLong * (unit match
      case DateUnits.Day => MicrosPerDay
      case DateUnits.Hour => 3600L * MicrosPerSecond
      case DateUnits.Minute => 60L * MicrosPerSecond
      case _ => MicrosPerSecond)
    if subtract then -magnitude else magnitude

  private def truncDay(day: Int, unit: Int): Option[Int] = DateRule.truncDay(day, unit)

  private def truncStamp(micros: Long, unit: Int): Option[Long] =
    DateRule.truncDay(DateRule.floorDay(micros), unit).map(DateRule.midnightMicros)

  private val MicrosPerSecond = 1_000_000L

  private val MicrosPerDay = 86_400_000_000L

  // Long range divided by MicrosPerDay, kept one day inside so the product never overflows.
  private val MinSafeDays = -106751990L

  private val MaxSafeDays = 106751990L

  /**
   * Microseconds since the epoch: day counts and dates at midnight, an int64 epoch in seconds, and
   * a timestamp's own microseconds. A null stays null.
   */
  def epochMicros(column: Column, count: Int): Int64Column =
    val out = new Array[Long](count)
    val present = new Array[Boolean](count)
    var row = 0
    while (row < count) {
      if column.isValid(row) then
        present(row) = true
        out(row) = epochMicrosOf(column, row)
      row += 1
    }
    Int64Column.of(out, Validity.pack(count, at => present(at)), count)

  private def epochMicrosOf(column: Column, row: Int): Long =
    column match
      case days: Int32Column => dayMicros(days.values(row).toLong)
      case dates: DateColumn => dayMicros(dates.values(row).toLong)
      case seconds: Int64Column => secondMicros(seconds.values(row))
      case stamps: TimestampColumn => stamps.values(row)
      case other =>
        throw ScarletFailure.unsupported(
          s"epoch micros of ${other.logicalType} is not supported",
        )

  private def dayMicros(days: Long): Long =
    if days < MinSafeDays || days > MaxSafeDays then
      throw ScarletFailure.user(s"the day $days is outside the TIMESTAMP range")
    else days * MicrosPerDay

  private def secondMicros(seconds: Long): Long =
    if seconds < Long.MinValue / MicrosPerSecond || seconds > Long.MaxValue / MicrosPerSecond then
      throw ScarletFailure.user(s"the epoch $seconds is outside the TIMESTAMP range")
    else seconds * MicrosPerSecond

  /**
   * Seconds after the epoch as a timestamp: whole seconds scaled, a fraction rounded to the
   * nearest microsecond. A null stays null.
   */
  def epochTimestamp(column: Column, count: Int): TimestampColumn =
    val out = new Array[Long](count)
    val present = new Array[Boolean](count)
    var row = 0
    while (row < count) {
      if column.isValid(row) then
        present(row) = true
        out(row) = epochTimestampOf(column, row)
      row += 1
    }
    TimestampColumn.of(out, Validity.pack(count, at => present(at)), count)

  private def epochTimestampOf(column: Column, row: Int): Long =
    column match
      case seconds: Int32Column => secondMicros(seconds.values(row).toLong)
      case seconds: Int64Column => secondMicros(seconds.values(row))
      case seconds: Float32Column => Math.round(seconds.values(row).toDouble * MicrosPerSecond)
      case seconds: Float64Column => Math.round(seconds.values(row) * MicrosPerSecond)
      case other =>
        throw ScarletFailure.unsupported(
          s"to_timestamp of ${other.logicalType} is not supported",
        )

  private def part(
      column: Column,
      count: Int,
      ofDay: Int => Int,
      ofEpoch: Long => Int,
      name: String,
      clock: Boolean = false,
  ): Int32Column =
    column match
      case days: Int32Column =>
        parts(count, days.isValid, row => ofDay(days.values(row)))
      case epochs: Int64Column =>
        parts(count, epochs.isValid, row => ofEpoch(epochs.values(row)))
      case dates: DateColumn =>
        parts(count, dates.isValid, row => ofDay(dates.values(row)))
      case stamps: TimestampColumn =>
        parts(count, stamps.isValid, row => ofEpoch(DateRule.secondsOf(stamps.values(row))))
      case clocks: TimeColumn if clock =>
        parts(count, clocks.isValid, row => ofEpoch(DateRule.secondsOf(clocks.values(row))))
      case other =>
        throw ScarletFailure.unsupported(s"$name of ${other.logicalType} is not supported")

  private def parts(count: Int, valid: Int => Boolean, partAt: Int => Int): Int32Column =
    val values = new Array[Int](count)
    val present = new Array[Boolean](count)
    var row = 0
    while row < count do
      if valid(row) then
        present(row) = true
        values(row) = partAt(row)
      row += 1
    Int32Column.of(values, Validity.pack(count, at => present(at)), count)
