package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.Measure
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * A min and distinct count on a long key takes the ordered run path when keys never decrease, and
 * the hash table path otherwise. Both keep exact counts and min values across batches, nulls,
 * zero, and a group with more distinct values than the initial small set holds.
 */
final class TestWideGroupSortedDistinct extends AnyFlatSpec with Matchers:

  private val count = 4000
  private val fields = Vector(
    ColumnField("k", ColumnKind.Int64),
    ColumnField("v", ColumnKind.Int64),
    ColumnField("d", ColumnKind.Int64),
  )
  private val measures = Vector(Measure.Min(1), Measure.Distinct(2))

  private def cell(column: Column, row: Int): Option[Long] =
    if (!column.isValid(row)) then None
    else
      column match
        case c: Int64Column => Some(c.values(row))
        case other => fail(s"unexpected $other")

  private def rows(batch: ColumnBatch): Set[Vector[Option[Long]]] =
    (0 until batch.length).map(row => batch.columns.toVector.map(cell(_, row))).toSet

  private def input(keys: Seq[Option[Long]]): Seq[ColumnBatch] =
    val measureValues = (0 until count).map { i =>
      if i % 11 == 0 then None else Some((i * 7) % 101 - 50L)
    }
    val distinctValues = (0 until count).map { i =>
      if i % 13 == 0 then None
      else if i % 17 == 0 then Some(0L)
      else if i % 19 == 0 then Some(Long.MinValue)
      else Some((i % 25).toLong - 5L)
    }
    val columns = Vector[Column](
      Int64Column.fromNullable(keys),
      Int64Column.fromNullable(measureValues),
      Int64Column.fromNullable(distinctValues),
    )
    ColumnBatches.slice(new ColumnBatch(columns.map(_.logicalType), columns, count), 1500)

  private def agrees(batches: Seq[ColumnBatch]): ColumnBatch =
    val (out, batch) = WideGroup.listed(batches, fields, Vector(0), measures).get
    val (expectedFields, expected) = WideGroupList.aggregate(batches, fields, Vector(0), measures)
    out shouldBe expectedFields
    batch.schema shouldBe expected.schema
    rows(batch) shouldBe rows(expected)
    batch

  "a min and distinct group on sorted long keys" should "match the fold across batches and set growth" in {
    val keys = (0 until count).map { i =>
      if i % 41 == 0 then None
      else if i < 60 then Some(-5L)
      else Some(((i - 60) / 5).toLong)
    }
    val batch = agrees(input(keys))
    val first = batch.columns.headOption.getOrElse(fail("no key column"))
    first.isValid(0) shouldBe true
    cell(first, 0) shouldBe Some(-5L)
    val distinct = batch.columns.lastOption.getOrElse(fail("no distinct column"))
    distinct.isValid(0) shouldBe true
    distinct match
      case c: Int64Column => c.values(0) should be > 8L
      case other => fail(s"unexpected $other")
  }

  it should "keep exact groups when keys decrease and the hash table path runs" in {
    val keys = (0 until count).map { i =>
      if i % 37 == 0 then None
      else if i < count / 2 then Some((i / 4).toLong)
      else Some(((i - count / 2) / 4).toLong)
    }
    agrees(input(keys))
  }

  it should "emit no rows when every key is null" in {
    val batch = agrees(input((0 until count).map(_ => None)))
    batch.length shouldBe 0
  }

  it should "count adjacent duplicate distinct values, zero, and nulls in one run" in {
    val distinctValues = (0 until count).map { i =>
      if i % 29 == 0 then None
      else if i % 23 == 0 then Some(0L)
      else if i % 31 == 0 then Some(Long.MinValue)
      else Some(7L + (i / 3) % 19)
    }
    val keys = (0 until count).map(i => if i % 97 == 0 then None else Some(42L))
    val columns = Vector[Column](
      Int64Column.fromNullable(keys),
      Int64Column.fromNullable((0 until count).map(i => Some((i % 13).toLong))),
      Int64Column.fromNullable(distinctValues),
    )
    val batches =
      ColumnBatches.slice(new ColumnBatch(columns.map(_.logicalType), columns, count), 1500)
    val batch = agrees(batches)
    batch.length shouldBe 1
  }
