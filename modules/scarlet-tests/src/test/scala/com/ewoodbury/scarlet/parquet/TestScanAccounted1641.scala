package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicLong

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.MemoryScope
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.{ParquetChunkFold, ParquetFiles}
import com.ewoodbury.scarlet.support.CountingMemory

/**
 * Assignment 1641: a fused scan reserves the gathered text batches it holds, and gives all of it
 * back when the worker ends.
 */
class TestScanAccounted1641 extends AnyFlatSpec with Matchers:

  private val rows = 64
  private val textBytes = 64L * 64000L

  private val schema = Vector(ColumnField("s", ColumnKind.Utf8))

  private def withFile[A](body: Path => A): A =
    ExecutionModuleSupport.initialize()
    val path = Files.createTempFile("scarlet-scan-accounted", ".parquet")
    try
      val text = Array.tabulate(rows)(i => s"$i" + ("x" * 64000))
      ParquetWriter.write(
        Dataset.fromColumns(Vector(Column.utf8("s", text))),
        path,
        rowGroupRows = rows,
      )
      body(path)
    finally Files.deleteIfExists(path)

  "a fused scan of long texts" should "reserve its gathered batches and release them" in {
    withFile { path =>
      val memory = new CountingMemory
      val total = new AtomicLong(0L)
      MemoryScope.using(Some(memory)) {
        val _ = ParquetChunkFold.foldChunks(
          ParquetFiles.declared(path, schema),
          None,
          None,
          None,
          None,
          Vector.empty,
          1,
          () => 0L,
          (_, _, span) =>
            total.addAndGet(span.rows.toLong)
            true,
        )
      }
      total.get() shouldBe rows.toLong
      memory.most should be > (2L * textBytes)
      memory.used shouldBe 0L
    }
  }
