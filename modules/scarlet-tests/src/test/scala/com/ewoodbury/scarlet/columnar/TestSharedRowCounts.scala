package com.ewoodbury.scarlet.columnar

import scala.util.Random

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.Measure
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/** Measures of a two-key group count rows together until one of them meets a null. */
class TestSharedRowCounts extends AnyFlatSpec with Matchers:

  private val fields = Vector(
    ColumnField("a", ColumnKind.Int64),
    ColumnField("b", ColumnKind.Int64),
    ColumnField("x", ColumnKind.Int64),
    ColumnField("y", ColumnKind.Int32),
    ColumnField("z", ColumnKind.Int64),
  )

  private val measures = Vector(
    Measure.Sum(2),
    Measure.Present(2),
    Measure.Sum(3),
    Measure.Present(3),
    Measure.Present(4),
  )

  private type Cells = (Long, Long, Option[Long], Option[Int], Option[Long])

  private def batch(rows: Vector[Cells]): ColumnBatch =
    val columns = Vector[Column](
      Int64Column.fromNullable(rows.map(row => Some(row._1))),
      Int64Column.fromNullable(rows.map(row => Some(row._2))),
      Int64Column.fromNullable(rows.map(_._3)),
      Int32Column.fromNullable(rows.map(_._4)),
      Int64Column.fromNullable(rows.map(_._5)),
    )
    new ColumnBatch(columns.map(_.logicalType), columns, rows.size)

  private def longs(column: Column, row: Int): Option[Long] =
    Option.when(column.isValid(row))(column match
      case c: Int64Column => c.values(row)
      case c: Int32Column => c.values(row).toLong
      case other => fail(s"unexpected ${other.logicalType}"),
    )

  private def check(batches: Vector[Vector[Cells]]): Unit =
    val (_, out) = WideGroup
      .listed(batches.map(batch), fields, Vector(0, 1), measures)
      .getOrElse(fail("not grouped by the pair table"))
    val got = (0 until out.length).map { row =>
      out.columns.toVector.map(longs(_, row)) match
        case a +: b +: rest => (a, b) -> rest
        case _ => fail("no keys")
    }.toMap
    val want = batches.flatten.groupBy(row => (Option(row._1), Option(row._2))).map {
      (key, rows) =>
        val (xs, ys, zs) = (rows.flatMap(_._3), rows.flatMap(_._4), rows.flatMap(_._5))
        key -> Vector(
          Some(rows.size.toLong),
          Option.when(xs.nonEmpty)(xs.sum),
          Some(xs.size.toLong),
          Option.when(ys.nonEmpty)(ys.map(_.toLong).sum),
          Some(ys.size.toLong),
          Some(zs.size.toLong),
        )
    }
    got shouldBe want

  private def rows(random: Random, count: Int, keys: Int, nulls: Set[Int]): Vector[Cells] =
    def cell[A](at: Int, value: => A): Option[A] =
      if nulls(at) && random.nextInt(3) == 0 then None else Some(value)
    Vector.fill(count)(
      (
        random.nextInt(keys).toLong,
        random.nextInt(3).toLong,
        cell(2, random.nextLong() >> 8),
        cell(3, random.nextInt()),
        cell(4, 7L),
      ),
    )

  "a two-key group" should "keep right counts when nulls begin in a later batch" in {
    val random = new Random(7)
    for
      keys <- Vector(2, 5000)
      nulls <- Vector(Set.empty[Int], Set(2), Set(3), Set(4), Set(2, 3, 4))
    do
      check(
        Vector(
          rows(random, 3000, keys, Set.empty),
          rows(random, 2500, keys, nulls),
          rows(random, 4000, keys * 2, Set.empty),
        ),
      )
  }

  it should "count rows whose values could overflow a sum's quick path" in {
    val near = Long.MaxValue / 4
    check(
      Vector(
        Vector((1L, 1L, Some(5L), Some(1), None), (1L, 2L, Some(6L), Some(2), Some(1L))),
        Vector((1L, 1L, Some(near), Some(1), Some(1L)), (2L, 2L, Some(-near), None, None)),
        Vector((1L, 1L, Some(near), Some(1), Some(1L)), (3L, 3L, None, None, None)),
      ),
    )
  }
