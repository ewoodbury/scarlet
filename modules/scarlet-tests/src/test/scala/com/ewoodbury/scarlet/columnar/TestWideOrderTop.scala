package com.ewoodbury.scarlet.columnar
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.SortKey

/**
 * [[WideOrder.top]] gives the same rows, in the same order, as [[WideOrder.sort]] cut by
 * [[WideOrder.limit]]: nulls last in both directions, ties in input order, across batches and
 * ranges, for int, long, double and string keys, and for a count of zero or past the end.
 */
final class TestWideOrderTop extends AnyFlatSpec with Matchers:

  // 20,000 rows sliced at 7,000: enough to cross batch boundaries without paying for a
  // full 150k-row sort for each of the 50 matrix cases.
  private val n = 20000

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

  it should "sort several fully present int keys by radix as a stable compare sort would" in {
    val keyed = (0 until 20000).map(i => ((i * 7919) % 37 - 18, (i * 31) % 11, i))
    val columns = Vector[Column](
      Int32Column(keyed.map(_._1)),
      Int64Column(keyed.map(_._2.toLong)),
      Int32Column(keyed.map(_._3)),
    )
    val batch = new ColumnBatch(columns.map(_.logicalType), columns, keyed.length)
    val parts = ColumnBatches.slice(batch, 3000)
    val sorted = WideOrder.sort(parts, Vector(SortKey(0, true), SortKey(1, false)))
    val ids = sorted.columns.lift(2) match
      case Some(ints: Int32Column) => ints.values.take(sorted.length).toVector
      case other => fail(s"unexpected $other")
    ids shouldBe keyed.sortBy(k => (-k._1, k._2, k._3)).map(_._3).toVector
  }
