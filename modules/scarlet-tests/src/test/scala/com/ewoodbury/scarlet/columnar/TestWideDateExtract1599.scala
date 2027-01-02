package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.DateRule

/** Assignment 1599 part 1: every date from year 1 to 9999 matches the calendar rules. */
@SuppressWarnings(Array("org.wartremover.warts.All"))
final class TestWideDateExtract1599 extends AnyFlatSpec with Matchers:

  private val first = DateRule.dayOf(1, 1, 1).getOrElse(fail("year 1"))
  private val last = DateRule.dayOf(9999, 12, 31).getOrElse(fail("year 9999"))
  private val count = last - first + 1
  private val column = DateColumn.of(
    Array.tabulate(count)(index => first + index),
    Validity.allValid(count),
    count,
  )

  private def check(name: String, got: Int32Column, wanted: Int => Int): Unit =
    var bad = -1
    var row = 0
    while row < count && bad < 0 do
      if !got.isValid(row) || got.values(row) != wanted(first + row) then bad = row
      row += 1
    withClue(s"$name differs at row $bad: ") {
      bad shouldBe -1
    }

  "date extraction" should "match every year, leap day and pre-epoch date from 1 to 9999" in {
    check("year", WideDate.year(column, count), DateRule.yearOfDay)
    check("month", WideDate.month(column, count), DateRule.monthOfDay)
    check("day", WideDate.day(column, count), DateRule.dayOfMonth)
    check("dow", WideDate.dow(column, count), DateRule.dowOfDay)
    check("doy", WideDate.doy(column, count), DateRule.doyOfDay)
    check("quarter", WideDate.quarter(column, count), DateRule.quarterOfDay)
    check("week", WideDate.week(column, count), DateRule.weekOfDay)
    check("isodow", WideDate.isodow(column, count), DateRule.isodowOfDay)
    check("isoyear", WideDate.isoyear(column, count), DateRule.isoyearOfDay)
    check("hour", WideDate.hour(column, count), DateRule.hourOfDay)
    check("second", WideDate.second(column, count), DateRule.secondOfDay)
  }

  it should "keep null dates null and extract timestamp and time clocks" in {
    val days = Array[Int](DateRule.dayOf(1969, 12, 31).get, 0, DateRule.dayOf(2024, 2, 29).get, 0)
    val present = Array(true, true, true, false)
    val dates = DateColumn.of(days, Validity.packed(present), days.length)
    val year = WideDate.year(dates, days.length)
    year.isValid(3) shouldBe false
    year.values(0) shouldBe 1969
    year.values(1) shouldBe 1970
    year.values(2) shouldBe 2024
    val stamps = TimestampColumn.of(
      Array(-1_000_000L, 0L, 1_700_000_000_000_000L, 0L),
      Validity.packed(present),
      4,
    )
    val hour = WideDate.hour(stamps, 4)
    hour.isValid(3) shouldBe false
    hour.values(0) shouldBe 23
    hour.values(1) shouldBe 0
    hour.values(2) shouldBe 22
    val times = TimeColumn.of(Array(0L, 3_600_000_000L, 86_399_000_000L, 0L), Validity.packed(present), 4)
    val second = WideDate.second(times, 4)
    second.values(1) shouldBe 0
    second.values(2) shouldBe 59
    second.isValid(3) shouldBe false
  }
