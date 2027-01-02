package com.ewoodbury.scarlet.columnar

import java.nio.file.{Files, Path}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{HeapArrays, MemoryScope}
import com.ewoodbury.scarlet.support.CountingMemory

/**
 * Assignment 1641: a spill store writes through one shared buffer, counts that buffer and a fixed
 * file share while it writes, and leaves nothing reserved when a write fails or a tiny budget
 * makes it spill.
 */
class TestSpillWriteMemory1641 extends AnyFlatSpec with Matchers:

  private val Rows = 150000
  private val Share = HeapArrays.bytes(SpillCodec.ScratchBytes, 1) +
    HeapArrays.bytes(SpillCodec.FileOverheadBytes, 1)

  private def directory(): Path = Files.createTempDirectory("scarlet-spill-account")

  private def int64Pair(count: Int): ColumnBatch =
    val keys = Array.tabulate(count)(row => (row % 4096).toLong)
    val values = Array.tabulate(count)(row => row.toLong * 31L)
    val all = Validity.allValid(count)
    new ColumnBatch(
      Vector(LogicalType.Int64, LogicalType.Int64),
      Vector(Int64Column.of(keys, all, count), Int64Column.of(values, all, count)),
      count,
    )

  private def clean(dir: Path): Unit =
    SpillStore.listForTest(dir).foreach(path => Files.deleteIfExists(path))
    val _ = Files.deleteIfExists(dir)

  "a spill writer" should "reserve the shared buffer and its file share only while it writes" in {
    val dir = directory()
    val store = SpillStore.open(dir)
    try
      val batch = int64Pair(Rows)
      val memory = new CountingMemory(Share)
      val file = MemoryScope.using(Some(memory)) {
        val writer = store.openWriter(batch.schema)
        writer.write(batch)
        writer.finish().getOrElse(fail("a written spill has no file"))
      }
      memory.most shouldBe Share
      memory.used shouldBe 0L
      file.delete()
    finally
      store.close()
      clean(dir)
  }

  it should "write columns larger than its buffer through the shared buffer" in {
    val dir = directory()
    val store = SpillStore.open(dir)
    try
      val batch = int64Pair(Rows)
      val memory = new CountingMemory(Share)
      val file = MemoryScope.using(Some(memory)) {
        val writer = store.openWriter(batch.schema)
        writer.write(batch)
        writer.finish().getOrElse(fail("a written spill has no file"))
      }
      memory.most shouldBe Share
      memory.used shouldBe 0L
      val read = file.read().headOption.getOrElse(fail("the spill is empty"))
      read.columns.toList match
        case (keys: Int64Column) :: (values: Int64Column) :: Nil =>
          keys.values(Rows - 1) shouldBe (Rows - 1) % 4096L
          values.values(Rows - 1) shouldBe (Rows - 1).toLong * 31L
        case other => fail(s"unexpected columns: $other")
    finally
      store.close()
      clean(dir)
  }

  it should "still write under a limit smaller than its buffer, and reserve nothing" in {
    val dir = directory()
    val store = SpillStore.open(dir)
    try
      val batch = int64Pair(1024)
      val memory = new CountingMemory(64L)
      val file = MemoryScope.using(Some(memory)) {
        val writer = store.openWriter(batch.schema)
        writer.write(batch)
        writer.finish().getOrElse(fail("a written spill has no file"))
      }
      memory.used shouldBe 0L
      file.read().headOption.map(_.length) shouldBe Some(1024)
      file.delete()
    finally
      store.close()
      clean(dir)
  }

  it should "leave nothing reserved when a streaming write fails" in {
    val dir = directory()
    val store = SpillStore.open(dir)
    try
      val batch = int64Pair(1024)
      val schema = batch.schema.toVector
      val memory = new CountingMemory(Share)
      intercept[IllegalStateException] {
        MemoryScope.using(Some(memory)) {
          store.writeStreaming(schema) { sink =>
            sink.write(batch)
            throw new IllegalStateException("stop")
          }
        }
      }
      memory.used shouldBe 0L
      SpillStore.listForTest(dir) shouldBe empty
    finally
      store.close()
      clean(dir)
  }

  it should "leave no file and no reservation after abort or finish" in {
    val dir = directory()
    val store = SpillStore.open(dir)
    try
      val batch = int64Pair(1024)
      val memory = new CountingMemory(Share)
      MemoryScope.using(Some(memory)) {
        val writer = store.openWriter(batch.schema)
        writer.abort()
        memory.used shouldBe 0L
        val again = store.openWriter(batch.schema)
        again.write(batch)
        val file = again.finish().getOrElse(fail("a written spill has no file"))
        memory.used shouldBe 0L
        file.delete()
      }
      SpillStore.listForTest(dir) shouldBe empty
    finally
      store.close()
      clean(dir)
  }
