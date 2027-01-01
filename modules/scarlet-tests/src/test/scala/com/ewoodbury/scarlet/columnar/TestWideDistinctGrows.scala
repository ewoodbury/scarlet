package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{HeapArrays, MemoryScope}
import com.ewoodbury.scarlet.execution.{BatchColumns, MemoryAccount}

/**
 * Assignment 1521: `COUNT(DISTINCT)` sets start small and reserve each growth with the query's
 * memory account, so a tight limit refuses the query instead of overflowing the heap, and the
 * reservation is given back when the count returns.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.SeqApply"))
final class TestWideDistinctGrows extends AnyFlatSpec with Matchers:

  private def account(limit: Long): MemoryAccount =
    new MemoryAccount(() => 0L, () => false, () => Some(limit))

  private def run[A](limit: Long)(body: => A): A =
    val memory = account(limit)
    val result = MemoryScope.using(Some(memory))(body)
    memory.usedBytes shouldBe 0L
    result

  private def refuse(limit: Long)(body: => Unit): MemoryLimitExceededException =
    val memory = account(limit)
    val thrown = intercept[MemoryLimitExceededException](MemoryScope.using(Some(memory))(body))
    memory.usedBytes shouldBe 0L
    thrown.limitBytes shouldBe limit
    thrown.observedBytes should be > limit
    thrown

  private def longs(values: Array[Long], present: Array[Boolean] = Array.empty): ColumnBatch =
    BatchColumns.single(
      BatchColumns.int64(values, if present.isEmpty then Array.fill(values.length)(true) else present),
    )

  private def distinctLongs(distinct: Int): Vector[ColumnBatch] =
    Vector(longs(Array.tabulate(distinct)(index => index.toLong)))

  "integer count" should "reserve only the set it grows to, not the row total" in {
    // 100,000 rows, 8 distinct values: the set stays at its initial 64 slots.
    val repeated = longs(Array.tabulate(100000)(row => (row % 8).toLong))
    run(HeapArrays.bytes(64, 8))(WideDistinct.count(Seq(repeated), 0, ColumnKind.Int64)) shouldBe 8L
  }

  it should "refuse a limit below the grown set size" in {
    // 100 distinct values grow the set to 128 slots, past a 64-slot limit.
    refuse(HeapArrays.bytes(64, 8))(WideDistinct.count(distinctLongs(100), 0, ColumnKind.Int64))
  }

  it should "count many distinct values across growths" in {
    run(Long.MaxValue)(WideDistinct.count(distinctLongs(100000), 0, ColumnKind.Int64)) shouldBe
      100000L
  }

  it should "count with nulls and across batches" in {
    val batches = Vector(
      longs(Array(1L, 2L, 0L, 3L), Array(true, true, false, true)),
      longs(Array(2L, 4L)),
    )
    run(Long.MaxValue)(WideDistinct.count(batches, 0, ColumnKind.Int64)) shouldBe 4L
  }

  "text count" should "reserve its dictionary growth" in {
    val texts = (0 until 5000).map(index => Option(s"text $index")).toArray
    val column = plainStrings(texts)
    val batch = BatchColumns.single(column)
    run(Long.MaxValue)(WideDistinct.count(Seq(batch), 0, ColumnKind.Utf8)) shouldBe 5000L
    // The dictionary holds 5000 entries; a few kilobytes cannot cover it.
    refuse(1024)(WideDistinct.count(Seq(batch), 0, ColumnKind.Utf8))
  }

  it should "count the ids and the texts together" in {
    val texts = (0 until 5000).map(index => Option(s"text $index")).toArray
    val memory = account(Long.MaxValue)
    // Two dictionaries, so that the texts are copied into one of their own.
    val batches = texts.grouped(2500).map(part => BatchColumns.single(plainStrings(part))).toVector
    MemoryScope.using(Some(memory))(WideDistinct.count(batches, 0, ColumnKind.Utf8)) shouldBe
      5000L
    val ids = HeapArrays.bytes(8192, 4) + HeapArrays.bytes(8192, 1)
    val words = HeapArrays.bytes(8192, 4) + texts.iterator.flatten.map(_.length.toLong).sum
    memory.highWaterBytes should be >= ids + words
  }

  "binary count" should "reserve intern growth and the byte arena" in {
    val batches = Vector(
      BatchColumns.single(binaryColumn((0 until 3000).map(index => Some(Array((index & 0xff).toByte, ((index >>> 8) & 0xff).toByte, (index % 7).toByte))).toVector)),
    )
    run(Long.MaxValue)(WideDistinct.count(batches, 0, ColumnKind.Binary)) shouldBe 3000L
    refuse(1024)(WideDistinct.count(batches, 0, ColumnKind.Binary))
  }

  "uuid count" should "reserve intern growth" in {
    val batches = Vector(
      BatchColumns.single(uuidColumn((0 until 2000).map(index => Some((index.toLong, index.toLong))).toVector)),
    )
    run(Long.MaxValue)(WideDistinct.count(batches, 0, ColumnKind.Uuid)) shouldBe 2000L
    refuse(1024)(WideDistinct.count(batches, 0, ColumnKind.Uuid))
  }

  private def plainStrings(values: Array[Option[String]]): Column =
    val present = values.map(_.isDefined)
    val texts = values.map(_.getOrElse(""))
    val encoded = WideBatch.encode(
      com.ewoodbury.scarlet.core.internal.WideColumns(
        Vector(com.ewoodbury.scarlet.core.internal.WideInput.nullableStrings("s", texts, present)),
      ),
    )
    encoded.columns.headOption.getOrElse(fail("plain string batch has no column"))

  private def binaryColumn(values: Vector[Option[Array[Byte]]]): BinaryColumn =
    val offsets = new Array[Int](values.length + 1)
    values.zipWithIndex.foreach { (value, index) =>
      offsets(index + 1) = offsets(index) + value.map(_.length).getOrElse(0)
    }
    val bytes = new Array[Byte](offsets(values.length))
    var at = 0
    values.foreach { value =>
      value.foreach { array =>
        System.arraycopy(array, 0, bytes, at, array.length)
        at += array.length
      }
    }
    val validity = Validity.pack(values.length, row => values(row).isDefined)
    BinaryColumn.of(offsets, bytes, validity, values.length)

  private def uuidColumn(values: Vector[Option[(Long, Long)]]): UuidColumn =
    val present = values.map(_.isDefined).toArray
    val msbs = values.map(_.map(_._1).getOrElse(0L)).toArray
    val lssbs = values.map(_.map(_._2).getOrElse(0L)).toArray
    UuidColumn.of(msbs, lssbs, Validity.pack(values.length, row => present(row)), values.length)
