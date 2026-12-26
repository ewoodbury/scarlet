package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * The local partial fold + merge in [[WideGroup.localClassic]] gives the same groups and fields
 * as [[WideGroup.aggregate]] on one numeric key and one numeric measure, across batch boundaries:
 * a null key is dropped, a null measure counts but leaves sum, min, and max alone. Decimal, float,
 * string, and non-numeric keys decline so the partition path keeps them.
 */
final class TestWideGroupLocalClassic extends AnyFlatSpec with Matchers:

  private def cell(column: Column, row: Int): Option[Long] =
    if (!column.isValid(row)) then None
    else
      column match
        case c: Int32Column => Some(c.values(row).toLong)
        case c: Int64Column => Some(c.values(row))
        case other => fail(s"unexpected $other")

  private def rows(batch: ColumnBatch): Set[Vector[Option[Long]]] =
    (0 until batch.length).map(row => batch.columns.toVector.map(cell(_, row))).toSet

  private def batches(longKey: Boolean, longMeasure: Boolean): Seq[ColumnBatch] =
    val n = 5000
    val key: Column =
      if longKey then Int64Column.fromNullable((0 until n).map(i => if i % 31 == 0 then None else Some((i % 97).toLong << 40)))
      else Int32Column.fromNullable((0 until n).map(i => if i % 31 == 0 then None else Some(i % 97)))
    val measure: Column =
      if longMeasure then Int64Column.fromNullable((0 until n).map(i => if i % 7 == 0 then None else Some((i * 7919) % 2001 - 1000L)))
      else Int32Column.fromNullable((0 until n).map(i => if i % 7 == 0 then None else Some((i * 7919) % 2001 - 1000)))
    val all = new ColumnBatch(Vector(key.logicalType, measure.logicalType), Vector(key, measure), n)
    ColumnBatches.slice(all, 2000)

  private def fields(longKey: Boolean, longMeasure: Boolean) = Vector(
    ColumnField("k", if longKey then ColumnKind.Int64 else ColumnKind.Int32),
    ColumnField("v", if longMeasure then ColumnKind.Int64 else ColumnKind.Int32),
  )

  "a local int group" should "match the aggregate fold" in {
    val input = batches(longKey = false, longMeasure = false)
    val expected = WideGroup.aggregate(input, fields(false, false), 0, 1)
    val local = WideGroup.localClassic(input, fields(false, false), 0, 1)
    local shouldBe defined
    local.map((foundFields, found) => (foundFields, rows(found))) shouldBe Some(
      (expected._1, rows(expected._2)),
    )
  }

  it should "match the aggregate fold for long keys and long measures" in {
    val input = batches(longKey = true, longMeasure = true)
    val expected = WideGroup.aggregate(input, fields(true, true), 0, 1)
    val local = WideGroup.localClassic(input, fields(true, true), 0, 1)
    local shouldBe defined
    local.map((foundFields, found) => (foundFields, rows(found))) shouldBe Some(
      (expected._1, rows(expected._2)),
    )
  }

  it should "decline decimal, float, and string measures and string keys" in {
    val decimalFields = Vector(ColumnField("k", ColumnKind.Int32), ColumnField("v", ColumnKind.Decimal(10, 2)))
    val floatFields = Vector(ColumnField("k", ColumnKind.Int32), ColumnField("v", ColumnKind.Float64))
    val textFields = Vector(ColumnField("k", ColumnKind.Utf8), ColumnField("v", ColumnKind.Int32))
    val keyColumn = Int32Column.fromNullable(Vector(Some(1), Some(1)))
    val decimalColumn = DecimalColumn.of(10, 2, Array(100L, 200L), Validity.allValid(2), 2)
    val some = Seq(
      new ColumnBatch(
        Vector(keyColumn.logicalType, decimalColumn.logicalType),
        Vector(keyColumn, decimalColumn),
        2,
      ),
    )
    WideGroup.localClassic(some, decimalFields, 0, 1) shouldBe empty
    WideGroup.localClassic(some, floatFields, 0, 1) shouldBe empty
    WideGroup.localClassic(some, textFields, 0, 1) shouldBe empty
  }

  it should "report the distinct key count of a folded table" in {
    val input = batches(longKey = false, longMeasure = false)
    val table = WideGroup.localClassicTable(input, fields(false, false), 0, 1)
    table.map(_.distinct) shouldBe Some(97)
  }

  it should "decline empty input" in {
    WideGroup.localClassic(Seq.empty, fields(false, false), 0, 1) shouldBe empty
  }

  it should "match the aggregate fold when slices fold into three tables and merge once" in {
    val input = batches(longKey = false, longMeasure = false)
    val expected = WideGroup.aggregate(input, fields(false, false), 0, 1)
    val groups = Vector(input.slice(0, 2), input.slice(2, 3), input.slice(3, input.length))
    val tables = groups.map(group => WideGroup.localClassicTable(group, fields(false, false), 0, 1))
    tables.forall(_.isDefined) shouldBe true
    val merged = WideGroup.mergeLocalTables(tables.flatten, fields(false, false), 0, 1)
    merged shouldBe defined
    merged.map((foundFields, found) => (foundFields, rows(found))) shouldBe Some(
      (expected._1, rows(expected._2)),
    )
  }

  it should "match the aggregate fold with an empty slice among the groups" in {
    val input = batches(longKey = true, longMeasure = true)
    val expected = WideGroup.aggregate(input, fields(true, true), 0, 1)
    val groups = Vector(input.slice(0, 1), Seq.empty[ColumnBatch], input.slice(1, input.length))
    val tables = groups.map(group => WideGroup.localClassicTable(group, fields(true, true), 0, 1))
    tables.forall(_.isDefined) shouldBe true
    val merged = WideGroup.mergeLocalTables(tables.flatten, fields(true, true), 0, 1)
    merged.map((foundFields, found) => (foundFields, rows(found))) shouldBe Some(
      (expected._1, rows(expected._2)),
    )
  }
