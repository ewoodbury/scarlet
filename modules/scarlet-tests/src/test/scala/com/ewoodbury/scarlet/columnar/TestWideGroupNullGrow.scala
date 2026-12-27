package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * A null key seen before the table grows must survive every resize: `Keys.grow` reinserted the
 * null slot without incrementing `size`, so `emit` crashed once a table that had seen a null key
 * grew. These pin the null group and the group count at several distinct-key scales.
 */
final class TestWideGroupNullGrow extends AnyFlatSpec with Matchers:

  private def columnAt(batch: ColumnBatch, ordinal: Int): Column =
    batch.columns.lift(ordinal).getOrElse(fail(s"no column $ordinal"))

  private def longAt(column: Column, row: Int): Long =
    column match
      case c: Int64Column => c.values(row)
      case other => fail(s"unexpected $other")

  private def groupsOf(batch: ColumnBatch): Map[Option[Long], (Long, Long)] =
    (0 until batch.length).map { row =>
      val key = columnAt(batch, 0)
      val keyValue =
        if (!key.isValid(row)) then None
        else
          key match
            case c: Int32Column => Some(c.values(row).toLong)
            case c: Int64Column => Some(c.values(row))
            case other => fail(s"unexpected $other")
      keyValue -> (longAt(columnAt(batch, 1), row), longAt(columnAt(batch, 2), row))
    }.toMap

  private def aggregateNullFirst(distinct: Int): Map[Option[Long], (Long, Long)] =
    val keys = Array.fill(3)(0) ++ (1 until distinct).toArray
    val present = Array(false, false, false) ++ Array.fill(distinct - 1)(true)
    val values = Array(7L, 8L, 9L) ++ (1 until distinct).map(_.toLong * 2L).toArray
    val batch = new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int64),
      Vector(
        Int32Column.of(keys, Validity.packed(present), keys.length),
        Int64Column.of(values, Validity.allValid(values.length), values.length),
      ),
      keys.length,
    )
    val fields = Vector(ColumnField("k", ColumnKind.Int32), ColumnField("v", ColumnKind.Int64))
    val (_, grouped) = WideGroup.aggregate(Seq(batch), fields, 0, 1)
    groupsOf(grouped)

  "aggregate" should "keep the null group after small grows" in {
    val groups = aggregateNullFirst(100)
    groups.size shouldBe 100
    groups(None) shouldBe (3L, 24L)
    groups(Some(42L)) shouldBe (1L, 84L)
  }

  it should "keep the null group after medium grows" in {
    val groups = aggregateNullFirst(5000)
    groups.size shouldBe 5000
    groups(None) shouldBe (3L, 24L)
    groups(Some(4999L)) shouldBe (1L, 9998L)
  }

  it should "keep the null group after many grows" in {
    val groups = aggregateNullFirst(70000)
    groups.size shouldBe 70000
    groups(None) shouldBe (3L, 24L)
    groups(Some(69999L)) shouldBe (1L, 139998L)
  }

  it should "keep the null group after grows on the hash path" in {
    // Permuted keys defeat the dense window, so inserts go through place() and grow().
    val distinct = 70000
    val keys = Array.fill(3)(0) ++ (0 until distinct).map(i => (i * 7919) % distinct).toArray
    val present = Array(false, false, false) ++ Array.fill(distinct)(true)
    val values = Array(7L, 8L, 9L) ++ (0 until distinct).map(_.toLong * 2L).toArray
    val batch = new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int64),
      Vector(
        Int32Column.of(keys, Validity.packed(present), keys.length),
        Int64Column.of(values, Validity.allValid(values.length), values.length),
      ),
      keys.length,
    )
    val fields = Vector(ColumnField("k", ColumnKind.Int32), ColumnField("v", ColumnKind.Int64))
    val (_, grouped) = WideGroup.aggregate(Seq(batch), fields, 0, 1)
    val groups = groupsOf(grouped)
    groups.size shouldBe distinct + 1
    groups(None) shouldBe (3L, 24L)
    val rowOf42 = keys.indexOf(42)
    groups(Some(42L)) shouldBe (1L, values(rowOf42))
  }

  "Keys.add" should "keep the null group after grows" in {
    val table = new WideGroup.Keys(true, ColumnKind.Int64)
    table.add(0L, keyPresent = false, 7L, valuePresent = true)
    table.add(0L, keyPresent = false, 8L, valuePresent = true)
    (1 until 70000).foreach { key =>
      table.add(key.toLong, keyPresent = true, key.toLong * 2L, valuePresent = true)
    }
    val emitted = table.emit()
    val groups = groupsOf(emitted)
    groups.size shouldBe 70000
    groups(None) shouldBe (2L, 15L)
    groups(Some(69999L)) shouldBe (1L, 139998L)
  }
