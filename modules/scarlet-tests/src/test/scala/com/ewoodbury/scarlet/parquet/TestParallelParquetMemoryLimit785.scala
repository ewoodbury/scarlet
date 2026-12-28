package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{WideColumns, WideInput}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.ParquetReaderInternal

/**
 * Assignment 785: `ParallelParquetBatches` captures `memoryLimitBytes` on the consumer thread and
 * fails the read with [[MemoryLimitExceededException]] when the decoded groups held in `arrived`
 * would exceed it, instead of holding them outside the limit.
 */
class TestParallelParquetMemoryLimit785 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("name", ColumnKind.Utf8),
    ColumnField("score", ColumnKind.Int64),
  )

  private def withTempPath[A](body: Path => A): A =
    val path = Files.createTempFile("scarlet-parallel-limit-785", ".parquet")
    try body(path)
    finally Files.deleteIfExists(path)

  private def writeFile(path: Path): Unit =
    val ids = (1 to 12).toArray
    val data = Dataset.fromColumns(
      Vector(
        Column.int32("id", ids),
        Column.utf8("name", ids.map(id => s"n$id")),
        Column.int64("score", ids.map(_.toLong * 100L)),
      ),
    )
    ParquetWriter.write(data, path, rowGroupRows = 3)

  private def idsOf(batches: Iterator[Vector[WideInput]] & AutoCloseable): Vector[Int] =
    try
      batches.toVector.flatMap(batch =>
        WideColumns(batch).rows.flatMap(_.cells.headOption.collect { case Cell.Int32(id) => id }),
      )
    finally batches.close()

  "parallel Parquet prefetch" should "read every row in file order with no limit" in {
    withTempPath { path =>
      writeFile(path)
      idsOf(ParquetReaderInternal.openBatches(path, schema, None)) shouldBe (1 to 12).toVector
    }
  }

  it should "fail with MemoryLimitExceededException under a 1-byte limit" in {
    withTempPath { path =>
      writeFile(path)
      val thrown = intercept[MemoryLimitExceededException] {
        QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L))) {
          val _ = idsOf(ParquetReaderInternal.openBatches(path, schema, None))
        }
      }
      thrown.limitBytes shouldBe 1L
    }
  }

  it should "succeed under a generous limit and keep file order" in {
    withTempPath { path =>
      writeFile(path)
      val ids = QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L << 40))) {
        idsOf(ParquetReaderInternal.openBatches(path, schema, None))
      }
      ids shouldBe (1 to 12).toVector
    }
  }

  it should "stop after an early close and still read a fresh iterator" in {
    withTempPath { path =>
      writeFile(path)
      val batches = ParquetReaderInternal.openBatches(path, schema, None)
      batches.hasNext shouldBe true
      val _ = batches.next()
      batches.close()
      an[IllegalStateException] shouldBe thrownBy(batches.hasNext)
      idsOf(ParquetReaderInternal.openBatches(path, schema, None)) shouldBe (1 to 12).toVector
    }
  }
