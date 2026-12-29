package com.ewoodbury.scarlet.columnar

import scala.util.Random

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.Measure
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/** Measures of one group table count rows together until one of them meets a null. */
class TestSharedRowCounts extends AnyFlatSpec with Matchers:

  private def fields(key: ColumnKind) = Vector(
    ColumnField("a", key),
    ColumnField("b", key),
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

  /** Text keys leave out one value, so that the null group is there as well. */
  private def text(key: Long): Option[String] = Option.when(key != 1L)(s"key-$key")

  private def batch(rows: Vector[Cells], asText: Boolean): ColumnBatch =
    def key(of: Cells => Long): Column =
      if asText then DictUtf8Column.fromNullable(rows.map(row => text(of(row))))
      else Int64Column.fromNullable(rows.map(row => Some(of(row))))
    val columns = Vector[Column](
      key(_._1),
      key(_._2),
      Int64Column.fromNullable(rows.map(_._3)),
      Int32Column.fromNullable(rows.map(_._4)),
      Int64Column.fromNullable(rows.map(_._5)),
    )
    new ColumnBatch(columns.map(_.logicalType), columns, rows.size)

  private def longs(column: Column, row: Int): Option[Long] =
    Option.when(column.isValid(row))(column match
      case c: Int64Column => c.values(row)
      case c: Int32Column => c.values(row).toLong
      case other => fail(s"unexpected ${other.logicalType}"))

  private def check(batches: Vector[Vector[Cells]]): Unit =
    check(batches, asText = false)
    check(batches, asText = true)

  private def check(batches: Vector[Vector[Cells]], asText: Boolean): Unit =
    val kind = if asText then ColumnKind.Utf8 else ColumnKind.Int64
    val (_, out) = WideGroup
      .listed(batches.map(batch(_, asText)), fields(kind), Vector(0, 1), measures)
      .getOrElse(fail("not grouped by a table"))
    def named(key: Long): Option[String] = if asText then text(key) else Some(s"$key")
    def key(column: Column, row: Int): Option[String] = column match
      case c: DictUtf8Column => Option.when(c.isValid(row))(c.texts(c.codes(row)))
      case other => longs(other, row).map(value => s"$value")
    val got = (0 until out.length).map { row =>
      out.columns.toVector match
        case a +: b +: rest => (key(a, row), key(b, row)) -> rest.map(longs(_, row))
        case _ => fail("no keys")
    }.toMap
    val want =
      batches.flatten.groupBy(row => (named(row._1), named(row._2))).map { (key, rows) =>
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
    out.length shouldBe want.size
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

  "a group of two keys" should "keep right counts when nulls begin in a later batch" in {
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
