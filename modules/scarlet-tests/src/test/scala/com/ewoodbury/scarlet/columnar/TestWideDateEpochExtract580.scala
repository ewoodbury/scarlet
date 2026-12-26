package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{DateRule, EpochMinute}

/**
 * The date/time extract kernels read the concrete arrays directly. These tests pin the all-present
 * and nullable paths against `DateRule` / `EpochMinute`, including pre-1970 values, empty batches,
 * and the refusals.
 */
class TestWideDateEpochExtract580 extends AnyFlatSpec with Matchers:

  private def valid(bits: Array[Boolean]): Validity = Validity.packed(bits)

  private val days = Array(-365, -1, 0, 1, 59, 60, 365, 19723, 20000)
  private val epochs = Array(-86401L, -1L, 0L, 1L, 86399L, 86400L, 1704067200L, 1704067260L)

  private val dayFields: Array[(String, Int => Int, (Column, Int) => Int32Column)] =
    Array(
      ("year", DateRule.yearOfDay, WideDate.year),
      ("month", DateRule.monthOfDay, WideDate.month),
      ("day", DateRule.dayOfMonth, WideDate.day),
      ("hour", DateRule.hourOfDay, WideDate.hour),
      ("second", DateRule.secondOfDay, WideDate.second),
      ("dow", DateRule.dowOfDay, WideDate.dow),
      ("doy", DateRule.doyOfDay, WideDate.doy),
      ("quarter", DateRule.quarterOfDay, WideDate.quarter),
      ("week", DateRule.weekOfDay, WideDate.week),
      ("isodow", DateRule.isodowOfDay, WideDate.isodow),
      ("isoyear", DateRule.isoyearOfDay, WideDate.isoyear),
    )

  private val epochFields: Array[(String, Long => Int, (Column, Int) => Int32Column)] =
    Array(
      ("year", DateRule.yearOfEpoch, WideDate.year),
      ("month", DateRule.monthOfEpoch, WideDate.month),
      ("day", DateRule.dayOfEpoch, WideDate.day),
      ("hour", DateRule.hourOfEpoch, WideDate.hour),
      ("second", DateRule.secondOfEpoch, WideDate.second),
      ("dow", DateRule.dowOfEpoch, WideDate.dow),
      ("doy", DateRule.doyOfEpoch, WideDate.doy),
      ("quarter", DateRule.quarterOfEpoch, WideDate.quarter),
      ("week", DateRule.weekOfEpoch, WideDate.week),
      ("isodow", DateRule.isodowOfEpoch, WideDate.isodow),
      ("isoyear", DateRule.isoyearOfEpoch, WideDate.isoyear),
    )

  "WideDate day fields" should "match DateRule for int32 and date inputs, all-present and nullable" in {
    for (_, oracle, run) <- dayFields do
      val allPresent = Int32Column.of(days, Validity.allValid(days.length), days.length)
      run(allPresent, days.length).values.toVector shouldBe days.map(oracle).toVector
      val nullable = Int32Column.of(
        days,
        valid(days.indices.map(i => i % 3 != 0).toArray),
        days.length,
      )
      val result = run(nullable, days.length)
      for i <- days.indices do
        if i % 3 == 0 then result.isValid(i) shouldBe false
        else
          result.isValid(i) shouldBe true
          result.values(i) shouldBe oracle(days(i))
      val asDate = DateColumn.of(days, Validity.allValid(days.length), days.length)
      run(asDate, days.length).values.toVector shouldBe days.map(oracle).toVector
  }

  "WideDate epoch fields" should "match DateRule for int64 and timestamp inputs" in {
    for (_, oracle, run) <- epochFields do
      val allPresent = Int64Column.of(epochs, Validity.allValid(epochs.length), epochs.length)
      run(allPresent, epochs.length).values.toVector shouldBe epochs.map(oracle).toVector
      val nullable = Int64Column.of(
        epochs,
        valid(epochs.indices.map(i => i % 2 == 0).toArray),
        epochs.length,
      )
      val result = run(nullable, epochs.length)
      for i <- epochs.indices do
        if i % 2 == 0 then
          result.isValid(i) shouldBe true
          result.values(i) shouldBe oracle(epochs(i))
        else result.isValid(i) shouldBe false
      val micros = epochs.map(_ * 1_000_000L)
      val stamps = TimestampColumn.of(micros, Validity.allValid(micros.length), micros.length)
      run(stamps, micros.length).values.toVector shouldBe epochs.map(oracle).toVector
  }

  "WideDate hour and second" should "read whole seconds of a time of day" in {
    val micros = Array(0L, 3_600_000_000L, 3_723_000_000L, 86_399_000_000L)
    val times = TimeColumn.of(micros, Validity.allValid(micros.length), micros.length)
    WideDate.hour(times, micros.length).values.toVector shouldBe
      micros.map(m => DateRule.hourOfEpoch(DateRule.secondsOf(m))).toVector
    WideDate.second(times, micros.length).values.toVector shouldBe
      micros.map(m => DateRule.secondOfEpoch(DateRule.secondsOf(m))).toVector
  }

  "WideDate" should "know 1970-01-01 and 2024-01-01" in {
    val epoch = Int64Column.of(Array(0L, 1704067200L), Validity.allValid(2), 2)
    WideDate.year(epoch, 2).values.toVector shouldBe Vector(1970, 2024)
    WideDate.month(epoch, 2).values.toVector shouldBe Vector(1, 1)
    WideDate.day(epoch, 2).values.toVector shouldBe Vector(1, 1)
    WideDate.dow(epoch, 2).values.toVector shouldBe Vector(4, 1)
    val pre = Int32Column.of(Array(-1), Validity.allValid(1), 1)
    WideDate.year(pre, 1).values(0) shouldBe 1969
    WideDate.month(pre, 1).values(0) shouldBe 12
    WideDate.day(pre, 1).values(0) shouldBe 31
  }

  "WideEpoch.minute" should "match EpochMinute for epochs, timestamps, times, and dates" in {
    val allPresent = Int64Column.of(epochs, Validity.allValid(epochs.length), epochs.length)
    WideEpoch.minute(allPresent, epochs.length).values.toVector shouldBe
      epochs.map(EpochMinute.minute).toVector
    val nullable = Int64Column.of(
      epochs,
      valid(epochs.indices.map(i => i % 3 != 1).toArray),
      epochs.length,
    )
    val result = WideEpoch.minute(nullable, epochs.length)
    for i <- epochs.indices do
      if i % 3 == 1 then result.isValid(i) shouldBe false
      else
        result.isValid(i) shouldBe true
        result.values(i) shouldBe EpochMinute.minute(epochs(i))
    val micros = epochs.map(_ * 1_000_000L)
    val stamps = TimestampColumn.of(micros, Validity.allValid(micros.length), micros.length)
    WideEpoch.minute(stamps, micros.length).values.toVector shouldBe
      epochs.map(EpochMinute.minute).toVector
    val timeMicros = Array(0L, 60_000_000L, 3_723_000_000L, 86_399_000_000L)
    val times = TimeColumn.of(timeMicros, Validity.allValid(timeMicros.length), timeMicros.length)
    WideEpoch.minute(times, timeMicros.length).values.toVector shouldBe
      timeMicros.map(m => EpochMinute.minute(DateRule.secondsOf(m))).toVector
    val dates = DateColumn.of(days, Validity.allValid(days.length), days.length)
    WideEpoch.minute(dates, days.length).values.toVector shouldBe Vector.fill(days.length)(0)
  }

  "WideEpoch.truncate" should "floor epochs and timestamps to the minute" in {
    val allPresent = Int64Column.of(epochs, Validity.allValid(epochs.length), epochs.length)
    WideEpoch.truncate(allPresent, epochs.length) match
      case truncated: Int64Column =>
        truncated.values.toVector shouldBe epochs.map(EpochMinute.truncate).toVector
      case other => fail(s"expected Int64Column, got $other")
    val nullable = Int64Column.of(
      epochs,
      valid(epochs.indices.map(i => i % 2 == 1).toArray),
      epochs.length,
    )
    val truncated = WideEpoch.truncate(nullable, epochs.length) match
      case found: Int64Column => found
      case other => fail(s"expected Int64Column, got $other")
    for i <- epochs.indices do
      if i % 2 == 1 then
        truncated.isValid(i) shouldBe true
        truncated.values(i) shouldBe EpochMinute.truncate(epochs(i))
      else truncated.isValid(i) shouldBe false
    val micros = Array(0L, 59_999_999L, 60_000_000L, 61_000_000L, -1L, -60_000_001L)
    val stamps = TimestampColumn.of(micros, Validity.allValid(micros.length), micros.length)
    WideEpoch.truncate(stamps, micros.length) match
      case truncated: TimestampColumn =>
        truncated.values.toVector shouldBe
          micros.map(m => Math.floorDiv(m, 60_000_000L) * 60_000_000L).toVector
      case other => fail(s"expected TimestampColumn, got $other")
  }

  "WideDate and WideEpoch" should "handle empty batches" in {
    val emptyInts = Int32Column.of(Array.emptyIntArray, Validity.allValid(0), 0)
    WideDate.year(emptyInts, 0).length shouldBe 0
    val emptyEpochs = Int64Column.of(Array.emptyLongArray, Validity.allValid(0), 0)
    WideEpoch.minute(emptyEpochs, 0).length shouldBe 0
    WideEpoch.truncate(emptyEpochs, 0).length shouldBe 0
  }

  "WideDate and WideEpoch" should "refuse unsupported kinds with the original messages" in {
    val times = TimeColumn.of(Array(0L), Validity.allValid(1), 1)
    an[IllegalArgumentException] should be thrownBy WideDate.year(times, 1)
    val ints = Int32Column.of(Array(0), Validity.allValid(1), 1)
    the[IllegalArgumentException] thrownBy WideEpoch.minute(ints, 1) should have message
      "minute of Int32 is not supported"
    val dates = DateColumn.of(Array(0), Validity.allValid(1), 1)
    an[IllegalArgumentException] should be thrownBy WideEpoch.truncate(dates, 1)
  }
