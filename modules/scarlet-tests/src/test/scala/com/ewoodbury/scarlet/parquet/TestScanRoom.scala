package com.ewoodbury.scarlet.parquet.internal

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.MemoryScope
import com.ewoodbury.scarlet.parquet.internal.ParquetMeta.{ColumnChunkMeta, FileMeta, RowGroupMeta}

/** A scan runs as many workers as memory holds, and never none. */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
class TestScanRoom extends AnyFlatSpec with Matchers:

  private val MB = 1L << 20

  private final class Memory(val limit: Long, var free: Long) extends MemoryScope:
    def reserve(bytes: Long): Long = bytes
    def release(bytes: Long): Long = bytes

  /** One column of 10 MB in one page that is stored in 2 MB. A worker holds 12.2 MB for it. */
  private val meta = FileMeta(
    1L,
    Vector.empty,
    Vector(RowGroupMeta(1L, Vector(ColumnChunkMeta(6, 1, 1L, 10 * MB, 2 * MB, 4L, None, None)))),
  )

  private def room(memory: Option[MemoryScope]): ScanRoom =
    MemoryScope.using(memory)(ScanRoom.of(meta, Vector(0), 8))

  "a scan" should "start the workers that fit three quarters of the limit" in {
    room(None).workers shouldBe 8
    room(Some(new Memory(1000 * MB, 1000 * MB))).workers shouldBe 8
    room(Some(new Memory(66 * MB, 66 * MB))).workers shouldBe 4
    room(Some(new Memory(66 * MB, 0L))).workers shouldBe 1
  }

  it should "start all workers when something else holds the memory and their pages are few" in {
    room(Some(new Memory(4000 * MB, 1000 * MB))).workers shouldBe 8
    room(Some(new Memory(4000 * MB, 100 * MB))).workers should (be > 1 and be < 8)
  }

  it should "let workers go while little is left, but keep one" in {
    val memory = new Memory(66 * MB, 66 * MB)
    val scan = room(Some(memory))
    scan.stays() shouldBe true
    memory.free = MB
    Vector.fill(5)(scan.stays()) shouldBe Vector(false, false, false, true, true)
  }

  it should "keep all workers when their pages are not what takes the memory" in {
    val scan = room(Some(new Memory(4000 * MB, 4000 * MB)))
    scan.workers shouldBe 8
    val small = new Memory(4000 * MB, 4000 * MB)
    val full = room(Some(small))
    small.free = 0L
    Vector.fill(8)(full.stays()) shouldBe Vector.fill(8)(true)
  }
