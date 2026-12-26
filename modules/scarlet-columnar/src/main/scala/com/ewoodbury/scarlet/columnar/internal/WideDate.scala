package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.DateRule

/**
 * Calendar year, month, day, hour, second, dow, doy, quarter, ISO week, isodow, or isoyear.
 *
 * An int32 day and a date use the day readers. An int64 epoch uses the epoch readers. A timestamp
 * is microseconds, so the epoch readers see whole seconds. Hour and second of a time of day use
 * those same seconds. A null cell stays null. An int32 or date hour or second is 0. Year of a time
 * is refused.
 *
 * The loops read the concrete value arrays and validity words directly. An all-present input skips
 * per-row validity checks and emits [[Validity.allValid]]; otherwise the output validity is the
 * input prefix, because a null cell stays null and every present cell becomes present.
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
        dayParts(count, days.validity, days.values, ofDay)
      case epochs: Int64Column =>
        epochParts(count, epochs.validity, epochs.values, ofEpoch)
      case dates: DateColumn =>
        dayParts(count, dates.validity, dates.values, ofDay)
      case stamps: TimestampColumn =>
        epochParts(
          count,
          stamps.validity,
          stamps.values,
          micros => ofEpoch(DateRule.secondsOf(micros)),
        )
      case clocks: TimeColumn if clock =>
        epochParts(
          count,
          clocks.validity,
          clocks.values,
          micros => ofEpoch(DateRule.secondsOf(micros)),
        )
      case other =>
        throw new IllegalArgumentException(s"$name of ${other.logicalType} is not supported")

  private def dayParts(
      count: Int,
      validity: Validity,
      values: Array[Int],
      partOf: Int => Int,
  ): Int32Column =
    val out = new Array[Int](count)
    if Validity.livePresent(validity, count) then
      var row = 0
      while row < count do
        out(row) = partOf(values(row))
        row += 1
      Int32Column.of(out, Validity.allValid(count), count)
    else
      val words = validity.words
      var row = 0
      while row < count do
        if Validity.isSet(words, row) then out(row) = partOf(values(row))
        row += 1
      Int32Column.of(out, Validity.copyPrefix(validity, count), count)

  private def epochParts(
      count: Int,
      validity: Validity,
      values: Array[Long],
      partOf: Long => Int,
  ): Int32Column =
    val out = new Array[Int](count)
    if Validity.livePresent(validity, count) then
      var row = 0
      while row < count do
        out(row) = partOf(values(row))
        row += 1
      Int32Column.of(out, Validity.allValid(count), count)
    else
      val words = validity.words
      var row = 0
      while row < count do
        if Validity.isSet(words, row) then out(row) = partOf(values(row))
        row += 1
      Int32Column.of(out, Validity.copyPrefix(validity, count), count)
