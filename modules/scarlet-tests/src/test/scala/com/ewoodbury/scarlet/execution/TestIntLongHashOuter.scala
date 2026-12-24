package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.internal.DatasetPlans.*

/**
 * Hash outer joins of `mapValues` from `(Int, Int)` to `(Int, Long)`.
 *
 * A null key does not match. The preserved side keeps it, and the other value is absent. A null
 * long stays null and is not a missing partner. An unhinted outer uses the hash node.
 */
class TestIntLongHashOuter extends IntLongJoinSupport:

  "outer join" should "match the row join for present longs" in {
    val left = widened(Array(1, 2, 2), Array(10, 20, 30))
    val right = widened(Array(2, 4), Array(5, 6))
    val leftJoin = left.leftOuterJoin(right)
    val rightJoin = left.rightOuterJoin(right)
    val fullJoin = left.fullOuterJoin(right)
    val filtered = left.filterValues((value: Long) => value > 15L).leftOuterJoin(right)

    shape(leftJoin) shouldBe leftShape
    shape(rightJoin) shouldBe rightShape
    shape(fullJoin) shouldBe fullShape
    shape(filtered) shouldBe
      "IntLongHashLeftOuter(Exchange(FilterValue(IntLongMapValue(Scan))), Exchange(IntLongMapValue(Scan)))"
    view(columnar(leftJoin)) shouldBe view(row(leftJoin.collect().toList))
    view(columnar(rightJoin)) shouldBe view(row(rightJoin.collect().toList))
    view(columnar(fullJoin)) shouldBe view(row(fullJoin.collect().toList))
    view(columnar(filtered)) shouldBe view(row(filtered.collect().toList))
  }

  it should "keep a null key on the preserved side" in {
    val left = pairs(
      Seq(cell(intRef(1), intRef(10)), cell(absentInt, intRef(4))),
    ).mapValues((value: Int) => value.toLong)
    val right = pairs(
      Seq(cell(intRef(1), intRef(5)), cell(absentInt, intRef(9))),
    ).mapValues((value: Int) => value.toLong)

    view(columnar(left.leftOuterJoin(right))) shouldBe view(
      row(left.leftOuterJoin(right).collect().toList),
    )
    view(columnar(left.rightOuterJoin(right))) shouldBe view(
      row(left.rightOuterJoin(right).collect().toList),
    )
    view(columnar(left.fullOuterJoin(right))) shouldBe view(
      row(left.fullOuterJoin(right).collect().toList),
    )
  }

  it should "keep a null long and still tell a missing partner apart" in {
    val left = pairs(
      Seq(cell(intRef(2), intRef(8)), cell(intRef(1), absentInt)),
    ).mapValues((value: Int) => value.toLong)
    val right = pairs(
      Seq(cell(intRef(1), intRef(5)), cell(intRef(3), intRef(7))),
    ).mapValues((value: Int) => value.toLong)

    // Row mapValues unboxes a null int to zero, so that collect is not the oracle.
    view(columnar(left.leftOuterJoin(right))) shouldBe Seq(
      (Some(1), LongCell.NullLong, LongCell.Value(5L)),
      (Some(2), LongCell.Value(8L), LongCell.Missing),
    )
    view(columnar(left.rightOuterJoin(right))) shouldBe Seq(
      (Some(1), LongCell.NullLong, LongCell.Value(5L)),
      (Some(3), LongCell.Missing, LongCell.Value(7L)),
    )
    view(columnar(left.fullOuterJoin(right))) shouldBe Seq(
      (Some(1), LongCell.NullLong, LongCell.Value(5L)),
      (Some(2), LongCell.Value(8L), LongCell.Missing),
      (Some(3), LongCell.Missing, LongCell.Value(7L)),
    )
  }

  private val leftShape =
    "IntLongHashLeftOuter(Exchange(IntLongMapValue(Scan)), Exchange(IntLongMapValue(Scan)))"

  private val rightShape =
    "IntLongHashRightOuter(Exchange(IntLongMapValue(Scan)), Exchange(IntLongMapValue(Scan)))"

  private val fullShape =
    "IntLongHashFullOuter(Exchange(IntLongMapValue(Scan)), Exchange(IntLongMapValue(Scan)))"
