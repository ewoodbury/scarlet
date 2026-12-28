package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.*

/**
 * Assignment 845: `CountSumRows` bounds its grouped map against
 * `QueryOptions.current.memoryLimitBytes` as distinct keys grow. A 1-byte limit refuses a
 * non-empty input on every entry point, a generous limit and no limit keep today's rows, and empty
 * input estimates zero.
 */
@SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.Any"))
class TestCountSumRowsMemoryLimit845 extends AnyFlatSpec with Matchers:

  private val tiny = QueryOptions(memoryLimitBytes = Some(1L))
  private val generous = QueryOptions(memoryLimitBytes = Some(1L << 40))

  private val intRows: Seq[(Any, Any)] = Seq(
    (1, 10),
    (2, 20),
    (1, 5),
    (null, 99),
    (3, null),
  )
  private val longRows: Seq[(Any, Any)] = Seq(
    (1L, 10L),
    (2L, 20L),
    (1L, 5L),
  )
  private val intLongRows: Seq[(Any, Any)] = Seq(
    (1, 10L),
    (2, 20L),
    (1, 5L),
  )
  private val stringRows: Seq[(Any, Any)] = Seq(
    ("a", 10),
    ("b", 20),
    ("a", 5),
    ("", 1),
  )

  "of" should "keep counts and sums under a generous limit and with no limit" in {
    val expected = Seq((1, 2, 15L), (2, 1, 20L), (3, 1, 0L))
    CountSumRows.of(intRows) shouldBe expected
    QueryOptions.using(generous)(CountSumRows.of(intRows)) shouldBe expected
  }

  it should "refuse a 1-byte limit" in {
    an[MemoryLimitExceededException] should be thrownBy QueryOptions.using(tiny)(
      CountSumRows.of(intRows),
    )
  }

  it should "succeed on empty input under a 1-byte limit" in {
    QueryOptions.using(tiny)(CountSumRows.of(Seq.empty[(Any, Any)])) shouldBe Seq.empty
  }

  "longs" should "keep counts and sums under a generous limit and with no limit" in {
    val expected = Seq((1L, 2, 15L), (2L, 1, 20L))
    CountSumRows.longs(longRows) shouldBe expected
    QueryOptions.using(generous)(CountSumRows.longs(longRows)) shouldBe expected
  }

  it should "refuse a 1-byte limit" in {
    an[MemoryLimitExceededException] should be thrownBy QueryOptions.using(tiny)(
      CountSumRows.longs(longRows),
    )
  }

  it should "succeed on empty input under a 1-byte limit" in {
    QueryOptions.using(tiny)(CountSumRows.longs(Seq.empty[(Any, Any)])) shouldBe Seq.empty
  }

  "intLongs" should "keep counts and sums under a generous limit and with no limit" in {
    val expected = Seq((1, 2, 15L), (2, 1, 20L))
    CountSumRows.intLongs(intLongRows) shouldBe expected
    QueryOptions.using(generous)(CountSumRows.intLongs(intLongRows)) shouldBe expected
  }

  it should "refuse a 1-byte limit" in {
    an[MemoryLimitExceededException] should be thrownBy QueryOptions.using(tiny)(
      CountSumRows.intLongs(intLongRows),
    )
  }

  it should "succeed on empty input under a 1-byte limit" in {
    QueryOptions.using(tiny)(CountSumRows.intLongs(Seq.empty[(Any, Any)])) shouldBe Seq.empty
  }

  "strings" should "keep counts and sums, including the empty-string key, under a generous limit" in {
    val expected = Seq(("a", 2, 15L), ("b", 1, 20L), ("", 1, 1L))
    CountSumRows.strings(stringRows) shouldBe expected
    QueryOptions.using(generous)(CountSumRows.strings(stringRows)) shouldBe expected
  }

  it should "refuse a 1-byte limit" in {
    an[MemoryLimitExceededException] should be thrownBy QueryOptions.using(tiny)(
      CountSumRows.strings(stringRows),
    )
  }

  it should "succeed on empty input under a 1-byte limit" in {
    QueryOptions.using(tiny)(CountSumRows.strings(Seq.empty[(Any, Any)])) shouldBe Seq.empty
  }
