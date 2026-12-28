package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.DateRule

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
        throw new IllegalArgumentException(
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
            throw new IllegalArgumentException(
              s"make_date $name ${values.values(row)} is outside int range",
            )
        else None
      case other =>
        throw new IllegalArgumentException(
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
              throw new IllegalArgumentException(s"make_date($y, $m, $d) is not a calendar date")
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
          throw new IllegalArgumentException(s"last_day of ${other.logicalType} is not supported")
      row += 1
    }
    DateColumn.of(out, Validity.pack(count, at => present(at)), count)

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
        throw new IllegalArgumentException(s"$name of ${other.logicalType} is not supported")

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
