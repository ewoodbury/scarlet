package com.ewoodbury.scarlet.execution

import java.nio.file.Files
import java.util.concurrent.{Callable, CyclicBarrier, Executors, TimeUnit}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}

/** Scans that share decoded batches give all rows when the batches are dropped under them. */
class TestDroppedDecodeCache extends AnyFlatSpec with Matchers:

  private val rows = 40
  private val readers = 4
  private val loops = 4000
  private val fields = Vector(ColumnField("id", ColumnKind.Int64))

  "a scan" should "give all rows when the shared batches are dropped as it starts" in {
    ExecutionModuleSupport.initialize()
    val file = Files.createTempFile("scarlet-dropped", ".parquet")
    val pool = Executors.newFixedThreadPool(readers)
    try
      val ids = Column.int64("id", Array.tabulate(rows)(_.toLong))
      ParquetWriter.write(Dataset.fromColumns(Vector(ids)), file, rowGroupRows = 10)
      val source = ParquetReader.source(file, fields)
      val names = Some(Vector("id"))
      val key = TableScanRun.DecodeKey(fields, names, None, Vector.empty)
      val wrong = (0 until loops).iterator.flatMap { _ =>
        val input = new TableScanRun.InputRows(0L)
        val scans = Vector.fill(readers) {
          val scan = new TableScanStream.ScanPartitions(
            fields,
            source,
            names,
            None,
            None,
            Vector.empty,
            input,
          )
          input.track(scan)
          scan
        }
        val start = new CyclicBarrier(readers + 1)
        val found = scans.map { scan =>
          val read: Callable[Int] = () =>
            val _ = start.await(30L, TimeUnit.SECONDS)
            scan.iterator.map(_.data.size).sum
          pool.submit(read)
        }
        // Drops the batches as soon as one scan has started to share them.
        val _ = start.await(30L, TimeUnit.SECONDS)
        while input.decodeReplay(source, key).isEmpty do Thread.onSpinWait()
        input.abortDecode(source, key)
        found.map(_.get(30L, TimeUnit.SECONDS)).filter(_ != rows)
      }.toVector
      info(s"${wrong.size} of ${loops * readers} scans lost rows")
      wrong shouldBe empty
    finally
      val _ = pool.shutdownNow()
      val _ = Files.deleteIfExists(file)
  }
