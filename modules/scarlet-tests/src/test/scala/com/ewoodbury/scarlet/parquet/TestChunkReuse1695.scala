package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.util.concurrent.ConcurrentLinkedQueue

import scala.jdk.CollectionConverters.*

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.{ParquetChunkFold, ParquetFiles}

/** A worker reuses its decode chunk arrays over row groups without changing retained batches. */
class TestChunkReuse1695 extends AnyFlatSpec with Matchers:

  private val schema = Vector(ColumnField("k", ColumnKind.Int32))

  private def withFile(rows: Int, groups: Int)(body: Path => Unit): Unit =
    ExecutionModuleSupport.initialize()
    val path = Files.createTempFile("scarlet-chunk-reuse", ".parquet")
    try
      ParquetWriter.write(
        Dataset.fromColumns(Vector(Column.int32("k", Array.tabulate(rows)(identity)))),
        path,
        rowGroupRows = rows / groups,
      )
      body(path)
    finally
      val _ = Files.deleteIfExists(path)

  private def value(input: WideInput, row: Int): Int =
    input.toColumn.cell(row) match
      case Cell.Int32(v) => v
      case other => throw new IllegalStateException(s"unexpected $other")

  "a worker reusing chunk buffers" should "keep every row over several row groups with 8 workers" in {
    withFile(rows = 8 * 65, groups = 8) { path =>
      val held = ParquetChunkFold.foldChunks(
        ParquetFiles.declared(path, schema),
        None,
        None,
        None,
        None,
        Vector.empty,
        8,
        () => new ConcurrentLinkedQueue[Int](),
        (state, columns, span) =>
          val input = columns match
            case Vector(one) => one
            case other => throw new IllegalStateException(s"expected one column, got ${other.size}")
          var i = 0
          while i < span.rows do
            state.add(value(input, i))
            i += 1
          true,
      )
      held.iterator.flatMap(_.iterator.asScala).toVector.sorted shouldBe
        (0 until 8 * 65).toVector
    }
  }

  it should "leave batches whose rows a consumer holds unchanged" in {
    withFile(rows = 4 * 100, groups = 4) { path =>
      val held = new ConcurrentLinkedQueue[Vector[WideInput]]()
      val _ = ParquetChunkFold.foldChunks(
        ParquetFiles.declared(path, schema),
        None,
        None,
        None,
        None,
        Vector.empty,
        8,
        () => 0,
        (_, columns, _) =>
          held.add(columns)
          false,
      )
      val values = held.asScala.toVector.flatMap { columns =>
        val input = columns match
          case Vector(one) => one
          case other => throw new IllegalStateException(s"expected one column, got ${other.size}")
        val rows = input.length
        Vector.tabulate(rows)(row => value(input, row))
      }
      values.sorted shouldBe (0 until 4 * 100).toVector
    }
  }
