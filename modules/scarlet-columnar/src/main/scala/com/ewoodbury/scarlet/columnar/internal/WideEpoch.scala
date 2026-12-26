package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.{DateRule, EpochMinute}

/**
 * Minute of the hour, and the epoch truncated to a minute.
 *
 * Minute reads an int64 epoch in seconds, a timestamp's whole seconds, a time of day, or a date. A
 * date is midnight, so its minute is 0. Truncation reads an int64 epoch in seconds, or a timestamp
 * in microseconds floored to its minute. A null cell stays null. Clock results use
 * [[com.ewoodbury.scarlet.core.internal.EpochMinute]].
 *
 * The loops read the concrete value arrays and validity words directly. An all-present input skips
 * per-row validity checks and emits [[Validity.allValid]]; otherwise the output validity is the
 * input prefix, because a null cell stays null and every present cell becomes present.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object WideEpoch:

  private val MinuteMicros: Long = 60_000_000L

  def minute(column: Column, count: Int): Int32Column = column match
    case epochs: Int64Column =>
      clockParts(count, epochs.validity, epochs.values, EpochMinute.minute)
    case stamps: TimestampColumn =>
      clockParts(
        count,
        stamps.validity,
        stamps.values,
        micros => EpochMinute.minute(DateRule.secondsOf(micros)),
      )
    case times: TimeColumn =>
      clockParts(
        count,
        times.validity,
        times.values,
        micros => EpochMinute.minute(DateRule.secondsOf(micros)),
      )
    case dates: DateColumn =>
      // A date is midnight, so every present minute is 0; the array already holds zeros.
      val out = new Array[Int](count)
      if Validity.livePresent(dates.validity, count) then
        Int32Column.of(out, Validity.allValid(count), count)
      else Int32Column.of(out, Validity.copyPrefix(dates.validity, count), count)
    case other =>
      throw new IllegalArgumentException(s"minute of ${other.logicalType} is not supported")

  private def clockParts(
      count: Int,
      validity: Validity,
      values: Array[Long],
      minuteOf: Long => Int,
  ): Int32Column =
    val out = new Array[Int](count)
    if Validity.livePresent(validity, count) then
      var row = 0
      while row < count do
        out(row) = minuteOf(values(row))
        row += 1
      Int32Column.of(out, Validity.allValid(count), count)
    else
      val words = validity.words
      var row = 0
      while row < count do
        if Validity.isSet(words, row) then out(row) = minuteOf(values(row))
        row += 1
      Int32Column.of(out, Validity.copyPrefix(validity, count), count)

  def truncate(column: Column, count: Int): Column = column match
    case epochs: Int64Column =>
      val out = new Array[Long](count)
      if Validity.livePresent(epochs.validity, count) then
        var row = 0
        while row < count do
          out(row) = EpochMinute.truncate(epochs.values(row))
          row += 1
        Int64Column.of(out, Validity.allValid(count), count)
      else
        val words = epochs.validity.words
        var row = 0
        while row < count do
          if Validity.isSet(words, row) then out(row) = EpochMinute.truncate(epochs.values(row))
          row += 1
        Int64Column.of(out, Validity.copyPrefix(epochs.validity, count), count)
    case stamps: TimestampColumn =>
      val out = new Array[Long](count)
      if Validity.livePresent(stamps.validity, count) then
        var row = 0
        while row < count do
          out(row) = Math.floorDiv(stamps.values(row), MinuteMicros) * MinuteMicros
          row += 1
        TimestampColumn.of(out, Validity.allValid(count), count)
      else
        val words = stamps.validity.words
        var row = 0
        while row < count do
          if Validity.isSet(words, row) then
            out(row) = Math.floorDiv(stamps.values(row), MinuteMicros) * MinuteMicros
          row += 1
        TimestampColumn.of(out, Validity.copyPrefix(stamps.validity, count), count)
    case other =>
      throw new IllegalArgumentException(s"minute of ${other.logicalType} is not supported")
