package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.SortKey

/**
 * [[WideOrder.top]] gives the same rows, in the same order, as [[WideOrder.sort]] cut by
 * [[WideOrder.limit]]: nulls last in both directions, ties in input order, across batches and
 * ranges, for int, long, double and string keys, and for a count of zero or past the end.
 */
final class TestWideOrderTop extends AnyFlatSpec with Matchers:

  private val n = 150000

  private def cell(column: Column, row: Int): Option[String] =
    if !column.isValid(row) then None
    else
      column match
        case c: Int32Column => Some(c.values(row).toString)
        case c: Int64Column => Some(c.values(row).toString)
        case c: Float64Column => Some(c.values(row).toString)
        case c: DictUtf8Column => Some(c.dictionary(c.codes(row)))
        case other => fail(s"unexpected $other")

  private def rows(batch: ColumnBatch): Vector[Vector[Option[String]]] =
    (0 until batch.length).toVector.map(row => batch.columns.toVector.map(cell(_, row)))

  private val batches: Seq[ColumnBatch] =
    def opt[A](i: Int, every: Int, value: A): Option[A] =
      if i % every == 0 then None else Some(value)
    val columns = Vector[Column](
      Int32Column.fromNullable((0 until n).map(i => opt(i, 13, (i * 7919) % 301 - 150))),
      Int64Column.fromNullable((0 until n).map(i => opt(i, 17, (i % 89).toLong << 33))),
      Float64Column.fromNullable((0 until n).map(i => opt(i, 11, ((i * 31) % 53) / 7.0))),
      DictUtf8Column.fromNullable((0 until n).map(i => opt(i, 19, s"s${(i * 13) % 41}"))),
      Int32Column((0 until n).map(identity)),
    )
    ColumnBatches.slice(new ColumnBatch(columns.map(_.logicalType), columns, n), 7000)

  private def expected(keys: Vector[SortKey], count: Int) =
    rows(WideOrder.limit(Seq(WideOrder.sort(batches, keys)), count))

  "a top" should "match sort then limit for every key kind and direction" in {
    val orders = Vector(
      Vector(SortKey(0, true)),
      Vector(SortKey(0, false), SortKey(1, true)),
      Vector(SortKey(2, true), SortKey(3, false)),
      Vector(SortKey(3, true)),
      Vector(SortKey(1, false), SortKey(2, false), SortKey(0, true)),
    )
    for keys <- orders; count <- Vector(0, 1, 7, 100, 5000); par <- Vector(1, 4) do
      withClue(s"$keys $count $par") {
        rows(WideOrder.top(batches, keys, count, par)) shouldBe expected(keys, count)
      }
  }

  it should "be the whole sort when the count covers every row" in {
    val keys = Vector(SortKey(0, true))
    rows(WideOrder.top(batches, keys, n, 4)) shouldBe expected(keys, n)
    rows(WideOrder.top(batches.take(1), keys, Int.MaxValue, 4)) shouldBe
      rows(WideOrder.sort(batches.take(1), keys))
  }

  it should "keep the best of a selection, in row order" in {
    val keys = Vector(SortKey(0, true), SortKey(1, false))
    val batch = batches.headOption.getOrElse(fail("no batch"))
    val kept = (0 until batch.length).filter(_ % 3 != 0).toArray
    val selected = new ColumnBatch(
      batch.schema,
      batch.columns.map(ColumnBatches.gather(_, kept, kept.length, kept.length)),
      kept.length,
    )
    for count <- Vector(0, 5, 100, kept.length + 3) do
      withClue(s"$count") {
        val top = WideOrder.topRows(batch, kept, kept.length, keys, count)
        rows(WideOrder.sort(Seq(top), keys)) shouldBe
          rows(WideOrder.limit(Seq(WideOrder.sort(Seq(selected), keys)), count))
      }
  }
