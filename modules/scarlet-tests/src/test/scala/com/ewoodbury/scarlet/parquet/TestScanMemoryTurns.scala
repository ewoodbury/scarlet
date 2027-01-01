package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.locks.LockSupport

import org.scalatest.concurrent.TimeLimitedTests
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Seconds, Span}

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.MemoryScope
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.{ParallelParquetBatches, ParquetFiles}

/**
 * A scan that decodes ahead under a tight limit. A row group that finds no memory has to wait
 * until the reader of the scan is done with the rows before it, and must not fail the query
 * earlier.
 */
class TestScanMemoryTurns extends AnyFlatSpec with Matchers with TimeLimitedTests:

  val timeLimit: Span = Span(60, Seconds)

  private val schema =
    Vector(ColumnField("id", ColumnKind.Int32), ColumnField("s", ColumnKind.Utf8))
  private val groups = 24
  private val each = 2000

  /** Refuses above `cap`, and tells the scan that there is room, so that all workers start. */
  private final class Account(val cap: Long) extends MemoryScope:
    private val held = new AtomicLong(0L)
    val peak = new AtomicLong(0L)
    def now: Long = held.get()
    def reserve(bytes: Long): Long =
      val total = held.addAndGet(bytes)
      if total > cap then
        val _ = held.addAndGet(-bytes)
        throw new MemoryLimitExceededException(cap, total)
      peak.accumulateAndGet(total, math.max)
      total
    def release(bytes: Long): Long = held.addAndGet(-bytes)
    def limit: Long = 1L << 40
    def free: Long = 1L << 40

  private def withFile[A](body: ParquetFiles => A): A =
    ExecutionModuleSupport.initialize()
    val path: Path = Files.createTempFile("scarlet-memory-turns", ".parquet")
    try
      val ids = Array.range(0, groups * each)
      val data =
        Dataset.fromColumns(
          Vector(Column.int32("id", ids), Column.utf8("s", ids.map(i => s"v$i"))),
        )
      ParquetWriter.write(data, path, rowGroupRows = each)
      body(ParquetFiles.declared(path, schema))
    finally Files.deleteIfExists(path)

  /** Reads all rows, and holds `mine` bytes while it works on each batch. */
  private def read(files: ParquetFiles, workers: Int, account: Account, mine: Long): Int =
    // What is decoded ahead stays within a quarter of this.
    val options = QueryOptions(memoryLimitBytes = Some(account.cap))
    QueryOptions.using(options) {
      MemoryScope.using(Some(account)) {
        val batches = new ParallelParquetBatches(files, Vector(0, 1), None, workers)
        try
          batches.map { batch =>
            // A group that is decoded ahead may have been quicker, and then this does without.
            val got =
              try
                val _ = account.reserve(mine)
                mine
              catch case _: MemoryLimitExceededException => 0L
            LockSupport.parkNanos(1_000_000L)
            val _ = account.release(got)
            batch.headOption.fold(0)(_.length)
          }.sum
        finally batches.close()
      }
    }

  "a row group that finds no memory" should "wait for the reader and then be decoded" in {
    withFile { files =>
      val alone = new Account(Long.MaxValue)
      read(files, 1, alone, 0L) shouldBe groups * each
      val one = alone.peak.get()
      for
        tenths <- 1 to 9
        workers <- Vector(1, 2, 4)
      do
        // Room for one row group and a quarter of the limit, if the reader holds nothing.
        val account = new Account(one * 3L / 2L)
        withClue(s"$tenths tenths, $workers workers: ") {
          read(files, workers, account, account.cap * tenths / 10L) shouldBe groups * each
          account.now shouldBe 0L
        }
    }
  }

  it should "still fail the query when it does not fit alone" in {
    withFile { files =>
      val account = new Account(4096L)
      a[MemoryLimitExceededException] shouldBe thrownBy(read(files, 4, account, 0L))
      account.now shouldBe 0L
    }
  }
