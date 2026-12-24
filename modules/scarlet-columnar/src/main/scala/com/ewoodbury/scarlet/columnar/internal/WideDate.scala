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
