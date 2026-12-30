package com.ewoodbury.scarlet.parquet

import java.nio.file.Files
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.internal.ChunkedTableSource
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/** A scan thread that runs out of memory ends the scan with that error, not with a later one. */
class TestScanThreadDeath extends AnyFlatSpec with Matchers:

  "a scan" should "end with the error that ended one of its threads" in {
    ExecutionModuleSupport.initialize()
    val path = Files.createTempFile("scarlet-thread-death", ".parquet")
    try
      val data = Dataset.fromColumns(Vector(Column.int32("id", Array.tabulate(20000)(identity))))
      ParquetWriter.write(data, path, rowGroupRows = 5000)
      ParquetReader.source(path, Vector(ColumnField("id", ColumnKind.Int32))) match
        case chunked: ChunkedTableSource =>
          Vector(1, 4).foreach { workers =>
            val error = intercept[OutOfMemoryError] {
              chunked.foldChunks[Unit](
                None,
                None,
                None,
                None,
                Vector.empty,
                workers,
                () => (),
                (_, _, span) =>
                  if span.group == 2 then throw new OutOfMemoryError("planted") else true,
              )
            }
            error.getMessage shouldBe "planted"
          }
        case other => fail(s"not a chunked source: $other")
    finally
      val _ = Files.deleteIfExists(path)
  }

  it should "not end with some of the rows when the reader is interrupted" in {
    ExecutionModuleSupport.initialize()
    val path = Files.createTempFile("scarlet-interrupted", ".parquet")
    try
      val data = Dataset.fromColumns(Vector(Column.int32("id", Array.tabulate(40000)(identity))))
      ParquetWriter.write(data, path, rowGroupRows = 5000)
      ParquetReader.source(path, Vector(ColumnField("id", ColumnKind.Int32))) match
        case chunked: ChunkedTableSource =>
          val entered = new CountDownLatch(1)
          val leave = new CountDownLatch(1)
          val inside = new AtomicInteger(0)
          val end = new AtomicReference[Option[Throwable]](None)
          val query = new Thread(() =>
            try
              val _ = chunked.foldChunks[Unit](
                None,
                None,
                None,
                None,
                Vector.empty,
                4,
                () => (),
                (_, _, _) =>
                  val _ = inside.incrementAndGet()
                  entered.countDown()
                  try leave.await()
                  finally { val _ = inside.decrementAndGet() }
                  true,
              )
            catch
              case error: Exception =>
                inside.get() shouldBe 0
                end.set(Some(error)),
          )
          query.start()
          entered.await()
          query.interrupt()
          // The flag goes when the reader hears of it. A scan that ends before that has all rows.
          while query.isInterrupted do Thread.onSpinWait()
          leave.countDown()
          query.join()
          end.get().map(_.getClass.getSimpleName) shouldBe Some("ScarletCancellationException")
        case other => fail(s"not a chunked source: $other")
    finally
      val _ = Files.deleteIfExists(path)
  }
