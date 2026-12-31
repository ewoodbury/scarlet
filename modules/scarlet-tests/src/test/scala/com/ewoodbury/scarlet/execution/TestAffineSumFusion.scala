package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Global sums of `source + literal` fold in the scan's narrow pass instead of materializing a
 * computed column per sum. The fused sums raise on an int overflow, as the materialized path does,
 * skip null sources, and stay null when no row presents.
 */
class TestAffineSumFusion extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  override def beforeEach(): Unit =
    super.beforeEach()
    RunColumns.resetFoldedAffineSumsForTest()

  private val rows = 40000

  private val xs: Array[Int] =
    Array.tabulate(rows)(i =>
      if i == 7 then Int.MaxValue - 2
      else if i == 9 then Int.MinValue + 3
      else i % 977,
    )

  /** The same shape with the extremes in range, so every affine sum below stays in range. */
  private val safeXs: Array[Int] =
    Array.tabulate(rows)(i =>
      if i == 7 then 100
      else if i == 9 then -100
      else i % 977,
    )
  private val xPresent: Array[Boolean] = Array.tabulate(rows)(i => i % 13 != 0)
  private val ys: Array[Long] = Array.tabulate(rows)(i => (i.toLong * 1000003L) - 500000000000L)

  private def input = table(2)(
    WideInput.nullableInts("x", xs, xPresent),
    WideInput.longs("y", ys),
    WideInput.nullableInts("z", Array.fill(rows)(1), Array.fill(rows)(false)),
  )

  private def safeInput = table(2)(
    WideInput.nullableInts("x", safeXs, xPresent),
    WideInput.longs("y", ys),
    WideInput.nullableInts("z", Array.fill(rows)(1), Array.fill(rows)(false)),
  )

  private def intSumOf(values: Array[Int], delta: Int, keep: Int => Boolean): Option[Long] =
    val present = (0 until rows).filter(i => xPresent(i) && keep(values(i)))
    Option.when(present.nonEmpty)(present.map(i => (values(i) + delta).toLong).sum)

  private def intSum(delta: Int, keep: Int => Boolean = _ => true): Option[Long] =
    intSumOf(safeXs, delta, keep)

  private def longSum(delta: Long): Option[Long] =
    Some((0 until rows).map(i => ys(i) + delta).sum)

  private def cell(value: Option[Long]): Cell = value.fold(Cell.Null: Cell)(Cell.Int64(_))

  "affine int and long sums" should "fold in range" in {
    val (got, _) = rows(
      "select sum(x + 5), sum(x - 3), sum(y + 10), sum(x) from t",
      safeInput,
      true,
    )
    got shouldBe List(
      Vector(cell(intSum(5)), cell(intSum(-3)), cell(longSum(10L)), cell(intSum(0))),
    )
    RunColumns.foldedAffineSumsForTest shouldBe 1
  }

  "literal minus source sums" should "fold with the source negated" in {
    val (got, _) = rows("select sum(5 - x), sum(1000000 - y) from t", safeInput, true)
    val negatedInt = Option.when(xPresent.exists(identity))(
      (0 until rows).filter(i => xPresent(i)).map(i => (5 - safeXs(i)).toLong).sum,
    )
    val negatedLong = Some((0 until rows).map(i => 1000000L - ys(i)).sum)
    got shouldBe List(Vector(cell(negatedInt), cell(negatedLong)))
    RunColumns.foldedAffineSumsForTest shouldBe 1
    samePaths("select sum(5 - x), sum(1000000 - y) from t", safeInput)._1 shouldBe
      List(Vector(cell(negatedInt), cell(negatedLong)))
  }

  "affine sums" should "raise on an overflowing int sum" in {
    the[IllegalArgumentException] thrownBy rows(
      "select sum(x + 5), sum(x - 3) from t",
      input,
      true,
    ) should have message "integer overflow"
    RunColumns.foldedAffineSumsForTest shouldBe 1
  }

  "affine sums" should "keep filters before the computes" in {
    val (got, _) = rows(
      "select sum(x + 5), sum(x - 1) from t where x > 100",
      safeInput,
      true,
    )
    got shouldBe List(
      Vector(cell(intSum(5, _ > 100)), cell(intSum(-1, _ > 100))),
    )
    RunColumns.foldedAffineSumsForTest shouldBe 1
  }

  "affine sums" should "stay null when no row presents" in {
    val (got, _) = rows("select sum(z + 1), sum(z - 2) from t", input, true)
    got shouldBe List(Vector(Cell.Null, Cell.Null))
    RunColumns.foldedAffineSumsForTest shouldBe 1
  }

  "a non-affine sum" should "fall back to the staged group" in {
    val (got, _) = rows("select sum(x * 2), sum(x + 1) from t", safeInput, true)
    val present = (0 until rows).filter(i => xPresent(i))
    val doubled = Option.when(present.nonEmpty)(present.map(i => (safeXs(i) * 2).toLong).sum)
    got shouldBe List(Vector(cell(doubled), cell(intSum(1))))
    RunColumns.foldedAffineSumsForTest shouldBe 0
  }

  "affine sums over an empty table" should "match the staged group" in {
    val empty =
      table(1)(WideInput.ints("x", Array.empty[Int]), WideInput.longs("y", Array.empty[Long]))
    samePaths("select sum(x + 5), sum(y - 1) from t", empty)._1 shouldBe List(
      Vector(Cell.Null, Cell.Null),
    )
  }
