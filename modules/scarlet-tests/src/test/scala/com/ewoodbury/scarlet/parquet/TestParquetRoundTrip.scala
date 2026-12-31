package com.ewoodbury.scarlet.parquet

import java.io.{ByteArrayOutputStream, OutputStream}
import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{Plan, WideInput}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.ParquetReaderInternal

/**
 * Pins the Parquet writer and reader against each other: every kind round-trips with its nulls,
 * decimals ride INT32 and INT64 by precision, row groups split at `rowGroupRows` and the batch
 * iterator yields one batch per group, projection reorders and narrows, the plan carries the
 * requested partitions, and the stream and path forms own their streams the way the CSV and NDJSON
 * writers do.
 */
class TestParquetRoundTrip extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("score", ColumnKind.Float64),
    ColumnField("name", ColumnKind.Utf8),
    ColumnField("active", ColumnKind.Bool),
  )

  private def collection(): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("id", Array(1, 2, 3), Array(true, false, true)),
        WideInput.nullableDoubles("score", Array(1.5, 2.5, 3.5), Array(true, true, false)),
        WideInput.nullableStrings("name", Array("ada", "bob", "ca\"ry"), Array(true, false, true)),
        WideInput.nullableBools("active", Array(true, false, true), Array(true, true, true)),
      ),
      1,
    )

  "a written file" should "round-trip every kind with its nulls" in {
    withTempPath { path =>
      ParquetWriter.write(collection(), path)
      cellsOf(ParquetReader.read(path, schema)) shouldBe Vector(
        Vector(Cell.Int32(1), Cell.Float64(1.5), Cell.Utf8("ada"), Cell.Bool(true)),
        Vector(Cell.Null, Cell.Float64(2.5), Cell.Null, Cell.Bool(false)),
        Vector(Cell.Int32(3), Cell.Null, Cell.Utf8("ca\"ry"), Cell.Bool(true)),
      )
    }
  }

  it should "round-trip the remaining kinds, extremes, and unicode" in {
    val wide = Vector(
      ColumnField("big", ColumnKind.Int64),
      ColumnField("small", ColumnKind.Float32),
      ColumnField("p9", ColumnKind.Decimal(9, 2)),
      ColumnField("p18", ColumnKind.Decimal(18, 4)),
      ColumnField("text", ColumnKind.Utf8),
    )
    val data = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableLongs("big", Array(Long.MaxValue, Long.MinValue), Array(true, true)),
        WideInput.nullableFloats("small", Array(0.5f, -1.25f), Array(true, true)),
        WideInput.nullableDecimals("p9", 9, 2, Array(12345L, -67890L), Array(true, true)),
        WideInput.nullableDecimals(
          "p18",
          18,
          4,
          Array(123456789012345L, -987654321098765L),
          Array(true, true),
        ),
        WideInput.nullableStrings("text", Array("caf\u00e9 \uD83D\uDE00", ""), Array(true, false)),
      ),
      1,
    )
    withTempPath { path =>
      ParquetWriter.write(data, path)
      cellsOf(ParquetReader.read(path, wide)) shouldBe Vector(
        Vector(
          Cell.Int64(Long.MaxValue),
          Cell.Float32(0.5f),
          Cell.Decimal(9, 2, 12345L),
          Cell.Decimal(18, 4, 123456789012345L),
          Cell.Utf8("caf\u00e9 \uD83D\uDE00"),
        ),
        Vector(
          Cell.Int64(Long.MinValue),
          Cell.Float32(-1.25f),
          Cell.Decimal(9, 2, -67890L),
          Cell.Decimal(18, 4, -987654321098765L),
          Cell.Null,
        ),
      )
    }
  }

  it should "round-trip dates and timestamps with nulls and pre-1970 values" in {
    val temporal = Vector(
      ColumnField("day", ColumnKind.Date),
      ColumnField("moment", ColumnKind.Timestamp),
    )
    val data = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableDates("day", Array(19789, -25442, 0), Array(true, false, true)),
        WideInput.nullableTimestamps(
          "moment",
          Array(1709807400_000000L, -500_000L, 0L),
          Array(true, true, false),
        ),
      ),
      1,
    )
    withTempPath { path =>
      ParquetWriter.write(data, path)
      cellsOf(ParquetReader.read(path, temporal)) shouldBe Vector(
        Vector(Cell.Date(19789), Cell.Timestamp(1709807400_000000L)),
        Vector(Cell.Null, Cell.Timestamp(-500_000L)),
        Vector(Cell.Date(0), Cell.Null),
      )
    }
  }

  it should "answer a row-group filter from a date column's statistics" in {
    val temporal = Vector(ColumnField("day", ColumnKind.Date))
    val data = DatasetPlans.ofColumns(
      Vector(WideInput.nullableDates("day", Array(100, 200, 300), Array(true, true, true))),
      1,
    )
    withTempPath { path =>
      ParquetWriter.write(data, path)
      // The group's day range 100..300 overlaps the filter, so it is read.
      cellsOf(
        ParquetReader.read(path, temporal, filter = Some(RowGroupFilter.IntRange("day", 150, 250))),
      ).length shouldBe 3
      // A range entirely above the group's max skips it, and the read is empty.
      cellsOf(
        ParquetReader.read(path, temporal, filter = Some(RowGroupFilter.IntRange("day", 400, 500))),
      ).length shouldBe 0
    }
  }

  it should "split row groups at rowGroupRows and batch one group per step" in {
    val many = DatasetPlans.ofColumns(
      Vector(WideInput.ints("n", Array(1, 2, 3, 4, 5))),
      1,
    )
    withTempPath { path =>
      ParquetWriter.write(many, path, rowGroupRows = 2)
      val iterator = ParquetReader.batches(path, Vector(ColumnField("n", ColumnKind.Int32)))
      try
        val batches = iterator.toList
        batches.length shouldBe 3
        batches
          .map(batch => Dataset.fromColumns(batch).collect().size) shouldBe List(2, 2, 1)
        iterator.hasNext shouldBe false
      finally iterator.close()
      cellsOf(ParquetReader.read(path, Vector(ColumnField("n", ColumnKind.Int32)))) shouldBe
        Vector(
          Vector(Cell.Int32(1)),
          Vector(Cell.Int32(2)),
          Vector(Cell.Int32(3)),
          Vector(Cell.Int32(4)),
          Vector(Cell.Int32(5)),
        )
    }
  }

  it should "project columns in the requested order" in {
    withTempPath { path =>
      ParquetWriter.write(collection(), path)
      val read = ParquetReader.read(
        path,
        schema,
        projection = Some(Vector("name", "id")),
      )
      read.collect().map(_.fields.map(_.name)).toVector.distinct shouldBe Vector(
        Vector("name", "id"),
      )
      // The fixture nulls row 2's id and name (present = true/false/true for id, same for name),
      // so the projected middle row is two nulls; rows 1 and 3 pin the requested order.
      cellsOf(read) shouldBe Vector(
        Vector(Cell.Utf8("ada"), Cell.Int32(1)),
        Vector(Cell.Null, Cell.Null),
        Vector(Cell.Utf8("ca\"ry"), Cell.Int32(3)),
      )
    }
  }

  it should "honor numPartitions" in {
    withTempPath { path =>
      ParquetWriter.write(collection(), path)
      val read = ParquetReaderInternal.readPartitioned(path, schema, 3)
      read.plan match
        case Plan.Source(partitions, _) => partitions.size shouldBe 3
        case other => throw new AssertionError(s"expected a source plan, got $other")
    }
  }

  it should "write an empty collection with a schema on its plan" in {
    val empty = DatasetPlans.ofColumns(Vector(WideInput.ints("n", Array.empty[Int])), 1)
    withTempPath { path =>
      ParquetWriter.write(empty, path)
      cellsOf(ParquetReader.read(path, Vector(ColumnField("n", ColumnKind.Int32)))) shouldBe
        Vector.empty[Vector[Cell]]
    }
  }

  it should "write and flush the stream form without closing it, and close the path form" in {
    val out = new CountingStream()
    ParquetWriter.write(collection(), out, rowGroupRows = 2)
    out.closes.get() shouldBe 0
    out.size() should be > 0
    // The stream stays open, so the caller can keep writing after the flush.
    out.write(42)

    withTempPath { path =>
      ParquetWriter.write(collection(), path)
      Files.size(path) should be > 0L
    }
  }

  it should "refuse a row group size below one" in {
    withTempPath { path =>
      val failure = intercept[IllegalArgumentException](
        ParquetWriter.write(collection(), path, rowGroupRows = 0),
      )
      failure.getMessage should include("rowGroupRows")
    }
  }

  it should "read a single-row file as one batch" in {
    val one = DatasetPlans.ofColumns(Vector(WideInput.ints("n", Array(7))), 1)
    withTempPath { path =>
      ParquetWriter.write(one, path)
      val iterator = ParquetReader.batches(path, Vector(ColumnField("n", ColumnKind.Int32)))
      try
        iterator.hasNext shouldBe true
        cellsOf(Dataset.fromColumns(iterator.next())) shouldBe Vector(
          Vector(Cell.Int32(7)),
        )
        iterator.hasNext shouldBe false
      finally iterator.close()
    }
  }

  private def cellsOf(collection: Dataset[Row]): Vector[Vector[Cell]] =
    collection.collect().map(_.cells).toVector

  private final class CountingStream extends OutputStream:
    private val buffer = ByteArrayOutputStream()
    private val closed = AtomicInteger(0)
    def closes: AtomicInteger = closed
    def size(): Int = buffer.size()
    override def write(b: Int): Unit = buffer.write(b)
    override def close(): Unit =
      closed.incrementAndGet()
      buffer.close()

  private def withTempPath(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet")
    val file = dir.resolve("data.parquet")
    try body(file)
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)

end TestParquetRoundTrip
