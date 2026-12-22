package com.ewoodbury.scarlet.columnar

import com.ewoodbury.scarlet.core.{DateRule, EpochMinute}

/**
 * Minute of the hour, and the epoch truncated to a minute.
 *
 * Minute reads an int64 epoch in seconds, a timestamp's whole seconds, a time of day, or a date. A
 * date is midnight, so its minute is 0. Truncation still reads only an int64 epoch in seconds. A
 * null cell stays null. Both clock results use [[com.ewoodbury.scarlet.core.EpochMinute]].
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object WideEpoch:

  def minute(column: Column, count: Int): Int32Column = column match
    case epochs: Int64Column =>
      clocks(count, epochs.isValid, row => EpochMinute.minute(epochs.values(row)))
    case stamps: TimestampColumn =>
      clocks(
        count,
        stamps.isValid,
        row => EpochMinute.minute(DateRule.secondsOf(stamps.values(row))),
      )
    case times: TimeColumn =>
      clocks(
        count,
        times.isValid,
        row => EpochMinute.minute(DateRule.secondsOf(times.values(row))),
      )
    case dates: DateColumn =>
      clocks(count, dates.isValid, _ => 0)
    case other =>
      throw new IllegalArgumentException(s"minute of ${other.logicalType} is not supported")

  private def clocks(count: Int, valid: Int => Boolean, minuteAt: Int => Int): Int32Column =
    val values = new Array[Int](count)
    val present = new Array[Boolean](count)
    var row = 0
    while row < count do
      if valid(row) then
        present(row) = true
        values(row) = minuteAt(row)
      row += 1
    Int32Column.of(values, Validity.pack(count, at => present(at)), count)

  def truncate(column: Column, count: Int): Int64Column = column match
    case epochs: Int64Column =>
      val values = new Array[Long](count)
      val present = new Array[Boolean](count)
      var row = 0
      while row < count do
        if epochs.isValid(row) then
          present(row) = true
          values(row) = EpochMinute.truncate(epochs.values(row))
        row += 1
      Int64Column.of(values, Validity.pack(count, at => present(at)), count)
    case other =>
      throw new IllegalArgumentException(s"minute of ${other.logicalType} is not supported")
