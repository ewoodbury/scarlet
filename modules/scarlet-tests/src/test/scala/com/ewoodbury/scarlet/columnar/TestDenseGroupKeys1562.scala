package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * Assignment 1562. A dense group window rebuilds each key from its slot, so the table does not
 * keep a second copy. A key outside the window, or a null key, still leaves through the probing
 * table and keeps the same sums.
 */
final class TestDenseGroupKeys1562 extends AnyFlatSpec with Matchers:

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

  private def aggregateInts(
      keys: Array[Int],
      present: Array[Boolean],
      values: Array[Long],
  ): Map[Option[Long], (Long, Long)] =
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

  private def aggregateLongs(
      keys: Array[Long],
      values: Array[Long],
  ): Map[Option[Long], (Long, Long)] =
    val batch = new ColumnBatch(
      Vector(LogicalType.Int64, LogicalType.Int64),
      Vector(
        Int64Column.of(keys, Validity.allValid(keys.length), keys.length),
        Int64Column.of(values, Validity.allValid(values.length), values.length),
      ),
      keys.length,
    )
    val fields = Vector(ColumnField("k", ColumnKind.Int64), ColumnField("v", ColumnKind.Int64))
    val (_, grouped) = WideGroup.aggregate(Seq(batch), fields, 0, 1)
    groupsOf(grouped)

  "a dense int window" should "store no key array" in {
    val keys = Array.tabulate(1000)(identity)
    val values = Array.tabulate(1000)(i => (i + 1).toLong)
    val groups = aggregateInts(keys, Array.fill(1000)(true), values)
    WideGroupKeys.lastKeyArrayBytes shouldBe 0L
    // main stores one long per slot. 1000 consecutive keys size a 2048-slot window: 16,384 bytes.
    WideGroupKeys.lastKeyCapacity shouldBe 2048
    groups.size shouldBe 1000
    groups(Some(0L)) shouldBe (1L, 1L)
    groups(Some(999L)) shouldBe (1L, 1000L)
  }

  it should "rebuild keys that share low bits" in {
    // Fifty even keys. The span still fits the window, and every key shares one low bit.
    val keys = Array.tabulate(50)(i => i * 2)
    val values = Array.fill(50)(7L)
    val groups = aggregateInts(keys, Array.fill(50)(true), values)
    WideGroupKeys.lastKeyArrayBytes shouldBe 0L
    WideGroupKeys.lastKeyCapacity shouldBe 128
    groups.size shouldBe 50
    groups(Some(0L)) shouldBe (1L, 7L)
    groups(Some(98L)) shouldBe (1L, 7L)
  }

  it should "add duplicate keys inside the window" in {
    val keys = Array(0, 0, 1, 1, 2, 2)
    val values = Array(3L, 4L, 5L, 6L, 7L, 8L)
    val groups = aggregateInts(keys, Array.fill(6)(true), values)
    WideGroupKeys.lastKeyArrayBytes shouldBe 0L
    groups(Some(0L)) shouldBe (2L, 7L)
    groups(Some(1L)) shouldBe (2L, 11L)
    groups(Some(2L)) shouldBe (2L, 15L)
  }

  it should "keep a long key window without a key array" in {
    val keys = Array.tabulate(200)(_.toLong)
    val values = Array.tabulate(200)(_.toLong)
    val groups = aggregateLongs(keys, values)
    WideGroupKeys.lastKeyArrayBytes shouldBe 0L
    groups.size shouldBe 200
    groups(Some(0L)) shouldBe (1L, 0L)
    groups(Some(199L)) shouldBe (1L, 199L)
  }

  "a key outside the window" should "fall back to the probing table" in {
    val keys = Array.tabulate(100)(identity) :+ 100000
    val values = Array.fill(101)(5L)
    val groups = aggregateInts(keys, Array.fill(101)(true), values)
    WideGroupKeys.lastKeyArrayBytes should be > 0L
    groups.size shouldBe 101
    groups(Some(0L)) shouldBe (1L, 5L)
    groups(Some(99L)) shouldBe (1L, 5L)
    groups(Some(100000L)) shouldBe (1L, 5L)
  }

  "a null key" should "leave the dense window and keep both groups" in {
    val keys = Array.tabulate(40)(identity) :+ 0
    val present = Array.fill(40)(true) :+ false
    val values = Array.fill(41)(9L)
    val groups = aggregateInts(keys, present, values)
    WideGroupKeys.lastKeyArrayBytes should be > 0L
    groups(None: Option[Long]) shouldBe (1L, 9L)
    groups(Some(0L)) shouldBe (1L, 9L)
    groups(Some(39L)) shouldBe (1L, 9L)
  }

  "negative keys" should "stay in the window" in {
    val keys = Array.tabulate(41)(i => i - 20)
    val values = Array.tabulate(41)(_.toLong)
    val groups = aggregateInts(keys, Array.fill(41)(true), values)
    WideGroupKeys.lastKeyArrayBytes shouldBe 0L
    groups(Some(-20L)) shouldBe (1L, 0L)
    groups(Some(20L)) shouldBe (1L, 40L)
  }

  it should "rebuild negative keys that share a low bit" in {
    val keys = Array.tabulate(21)(i => -20 + i * 2)
    val values = Array.fill(21)(4L)
    val groups = aggregateInts(keys, Array.fill(21)(true), values)
    WideGroupKeys.lastKeyArrayBytes shouldBe 0L
    groups.size shouldBe 21
    groups(Some(-20L)) shouldBe (1L, 4L)
    groups(Some(20L)) shouldBe (1L, 4L)
  }

  "two batches inside one window" should "store no key array" in {
    val first = Array.tabulate(500)(identity)
    val second = Array.tabulate(500)(i => i + 500)
    val batches = Seq(first, second).map { keys =>
      val values = Array.tabulate(keys.length)(_.toLong)
      new ColumnBatch(
        Vector(LogicalType.Int32, LogicalType.Int64),
        Vector(
          Int32Column.of(keys, Validity.allValid(keys.length), keys.length),
          Int64Column.of(values, Validity.allValid(values.length), values.length),
        ),
        keys.length,
      )
    }
    val fields = Vector(ColumnField("k", ColumnKind.Int32), ColumnField("v", ColumnKind.Int64))
    val (_, grouped) = WideGroup.aggregate(batches, fields, 0, 1)
    val groups = groupsOf(grouped)
    WideGroupKeys.lastKeyArrayBytes shouldBe 0L
    WideGroupKeys.lastKeyCapacity shouldBe 2048
    groups.size shouldBe 1000
    groups(Some(0L)) shouldBe (1L, 0L)
    groups(Some(999L)) shouldBe (1L, 499L)
  }

  "a later key outside the window" should "keep the groups already in it" in {
    val keys = Array.tabulate(40)(identity)
    val column = Int32Column.of(keys, Validity.allValid(keys.length), keys.length)
    val table = new WideGroupKeys.Keys(true, ColumnKind.Int64)
    table.keyColumn(column, 0, keys.length)
    WideGroupKeys.lastKeyArrayBytes shouldBe 0L
    WideGroupKeys.lastKeyCapacity shouldBe 128
    keys.foreach(key => table.add(key.toLong, true, 3L, true))
    table.add(100000L, true, 3L, true)
    WideGroupKeys.lastKeyArrayBytes should be > 0L
    val groups = groupsOf(table.emit())
    groups.size shouldBe 41
    groups(Some(0L)) shouldBe (1L, 3L)
    groups(Some(39L)) shouldBe (1L, 3L)
    groups(Some(100000L)) shouldBe (1L, 3L)
  }

  "a hundred thousand consecutive keys" should "keep a zero key array" in {
    val rows = 100000
    val keys = Array.tabulate(rows)(identity)
    val values = Array.fill(rows)(1L)
    val batch = new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int64),
      Vector(
        Int32Column.of(keys, Validity.allValid(rows), rows),
        Int64Column.of(values, Validity.allValid(rows), rows),
      ),
      rows,
    )
    val table = new WideGroupKeys.Keys(true, ColumnKind.Int64)
    table.absorb(Seq(batch), 0, Vector(1))
    WideGroupKeys.lastKeyArrayBytes shouldBe 0L
    WideGroupKeys.lastKeyCapacity shouldBe 131072
    val groups = groupsOf(table.emit())
    groups(Some(0L)) shouldBe (1L, 1L)
    groups(Some(99999L)) shouldBe (1L, 1L)
  }
