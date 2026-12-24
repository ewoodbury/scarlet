package com.ewoodbury.scarlet.core

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.DateRule

class TestDateRule extends AnyFlatSpec with Matchers {

  "parseDay" should "count days since 1970-01-01" in {
    dayOf("1970-01-01") shouldBe 0
    dayOf("1970-01-02") shouldBe 1
    dayOf("1969-12-31") shouldBe -1
    dayOf("2013-07-01") shouldBe 15887
  }

  it should "round-trip 1995-09-01" in {
    val day = dayOf("1995-09-01")
    DateRule.yearOfDay(day) shouldBe 1995
    DateRule.monthOfDay(day) shouldBe 9
    DateRule.dayOfMonth(day) shouldBe 1
  }

  it should "refuse a day that is not a real YYYY-MM-DD date" in {
    DateRule.parseDay("2013-07-32") shouldBe Option.empty[Int]
    DateRule.parseDay("2013-13-01") shouldBe Option.empty[Int]
    DateRule.parseDay("2013-7-01") shouldBe Option.empty[Int]
    DateRule.parseDay("2013-07-01T00:00:00") shouldBe Option.empty[Int]
    DateRule.parseDay("1900-02-29") shouldBe Option.empty[Int]
    DateRule.parseDay("2000-02-29").isDefined shouldBe true
  }

  "yearOfEpoch" should "floor a second before the epoch onto 1969" in {
    DateRule.yearOfEpoch(-1L) shouldBe 1969
  }

  "parseEpoch" should "read 1998-12-01 as midnight" in {
    val day = dayOf("1998-12-01")
    val midnight = epochOf("1998-12-01")
    midnight shouldBe day.toLong * 86400L
    epochOf("1998-12-01 00:00:00") shouldBe midnight
    epochOf("1998-12-01 00:00:01") shouldBe midnight + 1L
    DateRule.yearOfEpoch(midnight) shouldBe 1998
  }

  "minusDays" should "subtract 90 days from 1998-12-01" in {
    val earlier = DateRule.minusDays(dayOf("1998-12-01"), 90)
    DateRule.yearOfDay(earlier) shouldBe 1998
    DateRule.monthOfDay(earlier) shouldBe 9
    DateRule.dayOfMonth(earlier) shouldBe 2
  }

  "plusMonth" should "step to the next first of the month" in {
    DateRule.plusMonth(dayOf("1995-09-01")) shouldBe Some(dayOf("1995-10-01"))
    DateRule.plusMonth(dayOf("1995-12-01")) shouldBe Some(dayOf("1996-01-01"))
    DateRule.plusMonth(dayOf("1995-09-02")) shouldBe Option.empty[Int]
  }

  "yearOfDay" should "read 1969-12-31" in {
    val day = dayOf("1969-12-31")
    DateRule.yearOfDay(day) shouldBe 1969
    DateRule.monthOfDay(day) shouldBe 12
    DateRule.dayOfMonth(day) shouldBe 31
  }

  "hourOfEpoch" should "read the clock hour and floor a second before the epoch onto 23" in {
    DateRule.hourOfEpoch(epochOf("2020-01-02 15:30:45")) shouldBe 15
    DateRule.hourOfEpoch(-1L) shouldBe 23
    DateRule.hourOfDay(dayOf("2020-01-02")) shouldBe 0
  }

  "secondOfEpoch" should "read the clock second and floor a second before the epoch onto 59" in {
    DateRule.secondOfEpoch(epochOf("2020-01-02 15:30:45")) shouldBe 45
    DateRule.secondOfEpoch(-1L) shouldBe 59
    DateRule.secondOfDay(dayOf("2020-01-02")) shouldBe 0
  }

  "dowOfDay" should "count Sunday as 0 and keep Thursday at the epoch" in {
    DateRule.dowOfDay(dayOf("1970-01-01")) shouldBe 4
    DateRule.dowOfDay(dayOf("1969-12-31")) shouldBe 3
    DateRule.dowOfDay(dayOf("2020-01-05")) shouldBe 0
    DateRule.dowOfDay(dayOf("2020-01-06")) shouldBe 1
    DateRule.dowOfEpoch(-1L) shouldBe 3
  }

  "doyOfDay" should "count from 1 January, including a leap day" in {
    DateRule.doyOfDay(dayOf("1970-01-01")) shouldBe 1
    DateRule.doyOfDay(dayOf("2020-02-29")) shouldBe 60
    DateRule.doyOfDay(dayOf("2020-12-31")) shouldBe 366
    DateRule.doyOfDay(dayOf("2019-12-31")) shouldBe 365
    DateRule.doyOfEpoch(epochOf("2020-02-29 15:00:00")) shouldBe 60
  }

  "quarterOfDay" should "split the year into four calendar quarters" in {
    DateRule.quarterOfDay(dayOf("2020-01-01")) shouldBe 1
    DateRule.quarterOfDay(dayOf("2020-03-31")) shouldBe 1
    DateRule.quarterOfDay(dayOf("2020-04-01")) shouldBe 2
    DateRule.quarterOfDay(dayOf("1969-12-31")) shouldBe 4
  }

  "weekOfDay" should "use the ISO week, including a week that belongs to the next year" in {
    DateRule.weekOfDay(dayOf("2020-01-01")) shouldBe 1
    DateRule.weekOfDay(dayOf("2019-12-30")) shouldBe 1
    DateRule.weekOfDay(dayOf("2020-12-31")) shouldBe 53
    DateRule.weekOfDay(dayOf("2021-01-01")) shouldBe 53
    DateRule.weekOfEpoch(epochOf("2021-01-01 00:00:00")) shouldBe 53
  }

  "isodowOfDay" should "count Monday as 1 and Sunday as 7" in {
    DateRule.isodowOfDay(dayOf("1970-01-01")) shouldBe 4
    DateRule.isodowOfDay(dayOf("1969-12-31")) shouldBe 3
    DateRule.isodowOfDay(dayOf("2020-01-05")) shouldBe 7
    DateRule.isodowOfDay(dayOf("2020-01-06")) shouldBe 1
    DateRule.isodowOfEpoch(-1L) shouldBe 3
  }

  "isoyearOfDay" should "follow the ISO week, including a day that belongs to the next year" in {
    DateRule.isoyearOfDay(dayOf("2020-01-01")) shouldBe 2020
    DateRule.isoyearOfDay(dayOf("2019-12-30")) shouldBe 2020
    DateRule.isoyearOfDay(dayOf("2020-12-31")) shouldBe 2020
    DateRule.isoyearOfDay(dayOf("2021-01-01")) shouldBe 2020
    DateRule.isoyearOfEpoch(epochOf("2021-01-01 00:00:00")) shouldBe 2020
  }

  private def dayOf(text: String): Int =

    DateRule.parseDay(text) match {
      case Some(day) => day
      case None => fail(s"$text is not a date")
    }

  private def epochOf(text: String): Long =
    DateRule.parseEpoch(text) match {
      case Some(epoch) => epoch
      case None => fail(s"$text is not a timestamp")
    }

}
