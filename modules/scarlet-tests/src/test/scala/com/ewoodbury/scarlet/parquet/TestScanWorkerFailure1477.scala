package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}

import org.scalatest.concurrent.TimeLimitedTests
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Seconds, Span}

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.{
  ParallelParquetBatches,
  ParquetChunkFold,
  ParquetFiles,
}

/**
 * A scan must fail when one of its workers fails, whatever the worker could still do. It must
 * never return the rows of the other workers as if they were all.
 */
class TestScanWorkerFailure1477 extends AnyFlatSpec with Matchers with TimeLimitedTests:

  val timeLimit: Span = Span(30, Seconds)

  private val schema = Vector(ColumnField("id", ColumnKind.Int32))
  private val groups = 24
  private val rows = groups * 4

  // Made once, as the JVM does with the error of a full heap.
  private val noMemory = new OutOfMemoryError("Java heap space, made by the test")

  private def withFile[A](body: ParquetFiles => A): A =
    ExecutionModuleSupport.initialize()
    val path: Path = Files.createTempFile("scarlet-worker-failure", ".parquet")
    try
      val data = Dataset.fromColumns(Vector(Column.int32("id", Array.range(0, rows))))
      ParquetWriter.write(data, path, rowGroupRows = 4)
      body(ParquetFiles.declared(path, schema))
    finally Files.deleteIfExists(path)

  private def fold(files: ParquetFiles, onRow: Long => Unit, onWorker: Int => Unit): Long =
    ParquetChunkFold
      .foldChunks[AtomicLong](
        files,
        None,
        None,
        None,
        None,
        Vector.empty,
        4,
        () => new AtomicLong(0L),
        (state, columns, _) =>
          val length = columns.headOption.fold(0)(_.length)
          onRow(state.addAndGet(length.toLong))
          true
        ,
        onWorker,
      )
      .map(_.get())
      .sum

  private def read(files: ParquetFiles, onDecode: Int => Unit, onWorker: Int => Unit): Int =
    val batches = new ParallelParquetBatches(
      files,
      Vector(0),
      None,
      4,
      (group, _) => onDecode(group),
      onWorker = onWorker,
    )
    try batches.map(_.headOption.fold(0)(_.length)).sum
    finally batches.close()

  "a folded scan" should "return every row when no worker fails" in {
    withFile(files => fold(files, _ => (), _ => ()) shouldBe rows.toLong)
  }

  it should "fail when one worker runs out of memory" in {
    withFile { files =>
      val calls = new AtomicInteger(0)
      val thrown = the[OutOfMemoryError] thrownBy fold(
        files,
        _ => if calls.incrementAndGet() == 3 then throw noMemory,
        _ => (),
      )
      thrown shouldBe theSameInstanceAs(noMemory)
    }
  }

  it should "fail when a worker ends and could not say why" in {
    withFile { files =>
      val thrown = the[IllegalStateException] thrownBy
        fold(files, _ => (), worker => if worker == 1 then throw new Error("made by the test"))
      thrown.getMessage should include("ended before its rows were read")
    }
  }

  "a scan of batches" should "return every row when no worker fails" in {
    withFile(files => read(files, _ => (), _ => ()) shouldBe rows)
  }

  it should "fail when a worker runs out of memory in a row group" in {
    withFile { files =>
      Vector(0, 5, groups - 1).foreach { failing =>
        val thrown = the[OutOfMemoryError] thrownBy
          read(files, group => if group == failing then throw noMemory, _ => ())
        thrown shouldBe theSameInstanceAs(noMemory)
      }
    }
  }

  it should "fail when every worker ends with an error before it claims a row group" in {
    withFile { files =>
      Vector[Throwable](noMemory, new NoClassDefFoundError("made by the test")).foreach { error =>
        val thrown = the[Throwable] thrownBy read(files, _ => (), _ => throw error)
        thrown shouldBe theSameInstanceAs(error)
      }
    }
  }

  it should "never return fewer rows when one worker ends before it claims a row group" in {
    withFile { files =>
      (0 until 20).foreach { _ =>
        val thrown = the[OutOfMemoryError] thrownBy
          read(files, _ => (), worker => if worker == 2 then throw noMemory)
        thrown shouldBe theSameInstanceAs(noMemory)
      }
    }
  }
