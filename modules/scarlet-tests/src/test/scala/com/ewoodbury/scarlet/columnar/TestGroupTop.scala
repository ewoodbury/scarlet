package com.ewoodbury.scarlet.columnar

import scala.util.Random

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{Measure, SortKey}
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/** A table that leaves out groups a top-N drops gives the same first rows, ties included. */
class TestGroupTop extends AnyFlatSpec with Matchers:

  private val fields = Vector(
    ColumnField("a", ColumnKind.Int64),
    ColumnField("b", ColumnKind.Int32),
    ColumnField("t", ColumnKind.Utf8),
    ColumnField("x", ColumnKind.Int64),
    ColumnField("y", ColumnKind.Float64),
  )

  private val measures = Vector(
    Measure.Sum(3),
    Measure.Present(3),
    Measure.Min(4),
    Measure.Max(4),
    Measure.Present(4),
  )

  /** Rows of few enough values that many groups tie. One in `gaps` cells is null, if any. */
  private def batch(seed: Int, rows: Int, gaps: Int): ColumnBatch =
    val random = new Random(seed)
    def cells[A](value: => A): Vector[Option[A]] =
      Vector.fill(rows)(if gaps > 0 && random.nextInt(gaps) == 0 then None else Some(value))
    val columns = Vector[Column](
      Int64Column.fromNullable(cells(random.nextInt(300).toLong)),
      Int32Column.fromNullable(cells(random.nextInt(3))),
      DictUtf8Column.fromNullable(cells(s"t${random.nextInt(4)}")),
      Int64Column.fromNullable(cells((random.nextInt(9) - 4).toLong)),
      Float64Column.fromNullable(cells(random.nextInt(5) / 2.0)),
    )
    new ColumnBatch(columns.map(_.logicalType), columns, rows)

  private def grouped(
      batches: Vector[ColumnBatch],
      keys: Vector[Int],
      asked: Vector[Measure],
      top: Option[GroupTop],
  ): ColumnBatch =
    WideGroup
      .listed(batches, fields, keys, asked, top)
      .map(_._2)
      .getOrElse(fail(s"keys $keys do not group"))

  private def rowsOf(batch: ColumnBatch): Vector[Vector[String]] =
    Vector.tabulate(batch.length) { row =>
      batch.columns.toVector.map { column =>
        if !column.isValid(row) then "null"
        else
          column match
            case c: Int64Column => c.values(row).toString
            case c: Int32Column => c.values(row).toString
            case c: Float64Column => c.values(row).toString
            case c: DictUtf8Column => c.texts(c.codes(row))
            case other => fail(s"unexpected ${other.logicalType}")
      }
    }

  private def agree(keys: Vector[Int], asked: Vector[Measure], gaps: Int): Unit =
    val batches = Vector(batch(1, 2000, gaps), batch(2, 1500, gaps))
    val all = grouped(batches, keys, asked, None)
    val width = keys.size
    for
      count <- Vector(0, 1, 7, 40)
      at <- 0 to asked.size
      down <- Vector(true, false)
    do
      val order = Vector(SortKey(width + at, down), SortKey(width, !down)).distinctBy(_.ordinal)
      val some = grouped(batches, keys, asked, Some(GroupTop(order, count)))
      if count.toLong * 4 <= all.length then some.length shouldBe count
      if count > 0 then
        withClue(s"keys $keys, order $order, count $count, gaps $gaps: ") {
          val first = WideOrder.top(Seq(some), order, count, 1)
          val wanted = WideOrder.top(Seq(all), order, count, 1)
          rowsOf(first) shouldBe rowsOf(wanted)
        }

  private val keyLists =
    Vector(Vector(0), Vector(2, 1), Vector(0, 1), Vector(1, 0), Vector(0, 2), Vector(0, 1, 2))

  "a group for a top-N" should "keep the first groups of every kind of key" in
    keyLists.foreach(keys => agree(keys, measures, 0))

  it should "keep them when keys and values are null" in
    keyLists.foreach(keys => agree(keys, measures, 6))

  it should "keep them when it only counts rows or sums" in
    Vector(0, 6).foreach { gaps =>
      keyLists.foreach(keys => agree(keys, Vector(Measure.Present(0)), gaps))
      agree(Vector(0, 1), Vector(Measure.Sum(3), Measure.Present(3)), gaps)
      agree(Vector(0, 1), Vector.empty, gaps)
    }

  it should "keep every group when the order reads a key" in {
    val batches = Vector(batch(3, 2000, 0))
    val order = Vector(SortKey(3, true), SortKey(0, false))
    val all = grouped(batches, Vector(0, 1), measures, None)
    grouped(batches, Vector(0, 1), measures, Some(GroupTop(order, 5))).length shouldBe all.length
  }
