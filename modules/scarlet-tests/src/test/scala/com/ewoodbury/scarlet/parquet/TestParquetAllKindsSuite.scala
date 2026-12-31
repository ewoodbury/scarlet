package com.ewoodbury.scarlet.parquet

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{Plan, WideInput}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.io.{CsvReader, CsvWriter, NdjsonReader, NdjsonWriter}
import com.ewoodbury.scarlet.parquet.internal.{
  ColumnBuffer,
  LeafSchema,
  ParquetFormat,
  ParquetReaderInternal,
}

/**
 * Cross-kind Parquet round-trip, projection, row-group, and refusal coverage: boundary values,
 * nulls in every position, awkward strings, writer and reader options, TIME and malformed-file
 * refusals, and cross-format parity with CSV and NDJSON.
 */
class TestParquetAllKindsSuite extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val parquetSchema = Vector(
    ColumnField("i32", ColumnKind.Int32),
    ColumnField("i64", ColumnKind.Int64),
    ColumnField("f64", ColumnKind.Float64),
    ColumnField("f32", ColumnKind.Float32),
    ColumnField("ok", ColumnKind.Bool),
    ColumnField("txt", ColumnKind.Utf8),
    ColumnField("d1", ColumnKind.Decimal(1, 0)),
    ColumnField("d9", ColumnKind.Decimal(9, 2)),
    ColumnField("d18", ColumnKind.Decimal(18, 4)),
    ColumnField("day", ColumnKind.Date),
    ColumnField("moment", ColumnKind.Timestamp),
  )

  private val parquetTable = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("i32", Array(Int.MinValue, Int.MaxValue, 0)),
      WideInput.longs("i64", Array(Long.MinValue, Long.MaxValue, 0L)),
      WideInput.doubles("f64", Array(-0.0, Double.MaxValue, Double.MinPositiveValue)),
      WideInput.floats("f32", Array(Float.MinPositiveValue, -0.0f, 0.1f)),
      WideInput.bools("ok", Array(true, false, true)),
      WideInput.strings("txt", Array("plain", "héllo \uD83D\uDE00", "x")),
      WideInput.decimals("d1", 1, 0, Array(-9L, 9L, 0L)),
      WideInput.decimals("d9", 9, 2, Array(-999_999_999L, 999_999_999L, 0L)),
      WideInput.decimals(
        "d18",
        18,
        4,
        Array(-999_999_999_999_999_999L, 999_999_999_999_999_999L, 0L),
      ),
      WideInput.dates("day", Array(-1, -25442, 0)),
      WideInput.timestamps("moment", Array(-500_000L, -1L, 0L)),
    ),
    2,
  )

  private val parquetExpected = Vector(
    Vector(
      Cell.Int32(Int.MinValue),
      Cell.Int64(Long.MinValue),
      Cell.Float64(-0.0),
      Cell.Float32(Float.MinPositiveValue),
      Cell.Bool(true),
      Cell.Utf8("plain"),
      Cell.Decimal(1, 0, -9L),
      Cell.Decimal(9, 2, -999_999_999L),
      Cell.Decimal(18, 4, -999_999_999_999_999_999L),
      Cell.Date(-1),
      Cell.Timestamp(-500_000L),
    ),
    Vector(
      Cell.Int32(Int.MaxValue),
      Cell.Int64(Long.MaxValue),
      Cell.Float64(Double.MaxValue),
      Cell.Float32(-0.0f),
      Cell.Bool(false),
      Cell.Utf8("héllo \uD83D\uDE00"),
      Cell.Decimal(1, 0, 9L),
      Cell.Decimal(9, 2, 999_999_999L),
      Cell.Decimal(18, 4, 999_999_999_999_999_999L),
      Cell.Date(-25442),
      Cell.Timestamp(-1L),
    ),
    Vector(
      Cell.Int32(0),
      Cell.Int64(0L),
      Cell.Float64(Double.MinPositiveValue),
      Cell.Float32(0.1f),
      Cell.Bool(true),
      Cell.Utf8("x"),
      Cell.Decimal(1, 0, 0L),
      Cell.Decimal(9, 2, 0L),
      Cell.Decimal(18, 4, 0L),
      Cell.Date(0),
      Cell.Timestamp(0L),
    ),
  )

  "a Parquet round-trip" should "preserve boundary values across every supported kind" in {
    withTempDir { dir =>
      val path = dir.resolve("boundary.parquet")
      ParquetWriter.write(parquetTable, path, rowGroupRows = 2)
      sameRows(cellsOf(ParquetReader.read(path, parquetSchema)), parquetExpected)

      val iterator = ParquetReader.batches(path, parquetSchema)
      try
        val batches = iterator.toList
        batches.length shouldBe 2
        val rows = batches.flatMap(batch => cellsOf(Dataset.fromColumns(batch)))
        sameRows(rows, parquetExpected)
      finally iterator.close()
    }
  }

  private val nullSchema = Vector(
    ColumnField("i32", ColumnKind.Int32),
    ColumnField("i64", ColumnKind.Int64),
    ColumnField("f64", ColumnKind.Float64),
    ColumnField("f32", ColumnKind.Float32),
    ColumnField("ok", ColumnKind.Bool),
    ColumnField("txt", ColumnKind.Utf8),
    ColumnField("d9", ColumnKind.Decimal(9, 2)),
    ColumnField("day", ColumnKind.Date),
    ColumnField("moment", ColumnKind.Timestamp),
    ColumnField("gone", ColumnKind.Int32),
  )

  private val nullTable =
    val present = Array(false, true, false, false, true, false)
    val gone = Array(false, false, false, false, false, false)
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("i32", Array(0, 1, 0, 0, 2, 0), present),
        WideInput.nullableLongs("i64", Array(0L, 10L, 0L, 0L, 20L, 0L), present),
        WideInput.nullableDoubles("f64", Array(0.0, 1.5, 0.0, 0.0, 2.5, 0.0), present),
        WideInput.nullableFloats("f32", Array(0.0f, 0.5f, 0.0f, 0.0f, 1.5f, 0.0f), present),
        WideInput.nullableBools("ok", Array(false, true, false, false, false, false), present),
        WideInput.nullableStrings("txt", Array("", "one", "", "", "two", ""), present),
        WideInput.nullableDecimals("d9", 9, 2, Array(0L, 1234L, 0L, 0L, -5678L, 0L), present),
        WideInput.nullableDates("day", Array(0, 1, 0, 0, -1, 0), present),
        WideInput.nullableTimestamps(
          "moment",
          Array(0L, 1_000_000L, 0L, 0L, -500_000L, 0L),
          present,
        ),
        WideInput.nullableInts("gone", Array(0, 0, 0, 0, 0, 0), gone),
      ),
      1,
    )

  private val nullExpected = Vector(
    Vector.fill(10)(Cell.Null),
    Vector(
      Cell.Int32(1),
      Cell.Int64(10L),
      Cell.Float64(1.5),
      Cell.Float32(0.5f),
      Cell.Bool(true),
      Cell.Utf8("one"),
      Cell.Decimal(9, 2, 1234L),
      Cell.Date(1),
      Cell.Timestamp(1_000_000L),
      Cell.Null,
    ),
    Vector.fill(10)(Cell.Null),
    Vector.fill(10)(Cell.Null),
    Vector(
      Cell.Int32(2),
      Cell.Int64(20L),
      Cell.Float64(2.5),
      Cell.Float32(1.5f),
      Cell.Bool(false),
      Cell.Utf8("two"),
      Cell.Decimal(9, 2, -5678L),
      Cell.Date(-1),
      Cell.Timestamp(-500_000L),
      Cell.Null,
    ),
    Vector.fill(10)(Cell.Null),
  )

  "nulls" should "stay null in every kind, position, all-null column, and all-null row group" in {
    withTempDir { dir =>
      val path = dir.resolve("nulls.parquet")
      ParquetWriter.write(nullTable, path, rowGroupRows = 2)
      val rows = cellsOf(ParquetReader.read(path, nullSchema))
      sameRows(rows, nullExpected)
      rows.headOption.map(_.forall(cell => cell == Cell.Null)) shouldBe Some(true)
      rows.lastOption.map(_.forall(cell => cell == Cell.Null)) shouldBe Some(true)
      rows.lift(2) shouldBe Some(Vector.fill(10)(Cell.Null))
      rows.lift(3) shouldBe Some(Vector.fill(10)(Cell.Null))

      val iterator = ParquetReader.batches(path, nullSchema)
      try
        val batches = iterator.toList
        batches.length shouldBe 3
        val batchRows = batches.map(batch => cellsOf(Dataset.fromColumns(batch)))
        batchRows
          .lift(1)
          .foreach(rows => rows.foreach(row => row shouldBe Vector.fill(10)(Cell.Null)))
        sameRows(batchRows.flatten, nullExpected)
      finally iterator.close()
    }
  }

  private val longText = Vector.fill(2048)("long").mkString("-")

  private val stringSchema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("txt", ColumnKind.Utf8),
  )

  private val stringTable = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6)),
      WideInput.nullableStrings(
        "txt",
        Array(
          "",
          "unused-null-placeholder",
          "héllo \uD83D\uDE00",
          "quote \"inside\"",
          "line\nbreak\rcr",
          longText,
        ),
        Array(true, false, true, true, true, true),
      ),
    ),
    1,
  )

  private val stringExpected = Vector(
    Vector(Cell.Int32(1), Cell.Utf8("")),
    Vector(Cell.Int32(2), Cell.Null),
    Vector(Cell.Int32(3), Cell.Utf8("héllo \uD83D\uDE00")),
    Vector(Cell.Int32(4), Cell.Utf8("quote \"inside\"")),
    Vector(Cell.Int32(5), Cell.Utf8("line\nbreak\rcr")),
    Vector(Cell.Int32(6), Cell.Utf8(longText)),
  )

  "awkward strings" should "round-trip empty string, null, Unicode, quotes, CR/LF, and long text" in {
    withTempDir { dir =>
      val path = dir.resolve("strings.parquet")
      ParquetWriter.write(stringTable, path)
      sameRows(cellsOf(ParquetReader.read(path, stringSchema)), stringExpected)
      val iterator = ParquetReader.batches(path, stringSchema)
      try
        sameRows(
          iterator.toList.flatMap(batch => cellsOf(Dataset.fromColumns(batch))),
          stringExpected,
        )
      finally iterator.close()
    }
  }

  "writer and reader options" should "honor rowGroupRows, batches, projection, and numPartitions" in {
    val optionSchema = Vector(
      ColumnField("n", ColumnKind.Int32),
      ColumnField("txt", ColumnKind.Utf8),
    )
    val optionTable = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("n", Array(1, 2, 3, 4, 5)),
        WideInput.strings("txt", Array("a", "b", "c", "d", "e")),
      ),
      1,
    )
    val optionExpected = Vector(
      Vector(Cell.Int32(1), Cell.Utf8("a")),
      Vector(Cell.Int32(2), Cell.Utf8("b")),
      Vector(Cell.Int32(3), Cell.Utf8("c")),
      Vector(Cell.Int32(4), Cell.Utf8("d")),
      Vector(Cell.Int32(5), Cell.Utf8("e")),
    )
    withTempDir { dir =>
      Vector(1, 2, 10).foreach { size =>
        val path = dir.resolve(s"groups-$size.parquet")
        ParquetWriter.write(optionTable, path, rowGroupRows = size)
        sameRows(cellsOf(ParquetReader.read(path, optionSchema)), optionExpected)
        val iterator = ParquetReader.batches(path, optionSchema)
        try
          val batches = iterator.toList
          val expectedCount = (5 + size - 1) / size
          batches.length shouldBe expectedCount
          val batchRows = batches.map(batch => cellsOf(Dataset.fromColumns(batch)))
          batchRows.map(_.length).sum shouldBe 5
          sameRows(batchRows.flatten, optionExpected)
        finally iterator.close()
      }

      val boundaryPath = dir.resolve("boundary-projection.parquet")
      ParquetWriter.write(parquetTable, boundaryPath)
      val inOrder = ParquetReader.read(
        boundaryPath,
        parquetSchema,
        projection = Some(Vector("i32", "txt", "d9")),
      )
      inOrder.collect().map(_.fields.map(_.name)).toVector.distinct shouldBe
        Vector(Vector("i32", "txt", "d9"))
      sameRows(
        cellsOf(inOrder),
        parquetExpected.map(row => Vector(at(row, 0), at(row, 5), at(row, 7))),
      )
      val reordered = ParquetReader.read(
        boundaryPath,
        parquetSchema,
        projection = Some(Vector("moment", "i64", "txt")),
      )
      reordered.collect().map(_.fields.map(_.name)).toVector.distinct shouldBe
        Vector(Vector("moment", "i64", "txt"))
      sameRows(
        cellsOf(reordered),
        parquetExpected.map(row => Vector(at(row, 10), at(row, 1), at(row, 5))),
      )
      val batchIterator = ParquetReader.batches(
        boundaryPath,
        parquetSchema,
        projection = Some(Vector("txt", "i32")),
      )
      try
        sameRows(
          batchIterator.toList.flatMap(batch => cellsOf(Dataset.fromColumns(batch))),
          parquetExpected.map(row => Vector(at(row, 5), at(row, 0))),
        )
      finally batchIterator.close()

      val partitioned = ParquetReaderInternal.readPartitioned(boundaryPath, parquetSchema, 3)
      partitioned.plan match
        case Plan.Source(partitions, _) => partitions.size shouldBe 3
        case other => throw new AssertionError(s"expected a source plan, got $other")
    }
  }

  "refusals" should "refuse TIME by name, unknown projection, schema mismatch, and bad files" in {
    withTempDir { dir =>
      val timeTable = DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1)),
          WideInput.times("clock", Array(0L)),
        ),
        1,
      )
      val timePath = dir.resolve("time.parquet")
      val timeFailure = intercept[IllegalArgumentException](
        ParquetWriter.write(timeTable, timePath),
      )
      timeFailure.getMessage should include("TIME")
      timeFailure.getMessage should include("clock")

      val timeLeaf = LeafSchema(
        "clock",
        ParquetFormat.TypeInt64,
        optional = true,
        None,
        Some(ParquetFormat.ConvertedTimeMicros),
        None,
        None,
        None,
        None,
      )
      val leafReason = timeLeaf.kind match
        case ColumnKind.Unsupported(reason) => reason
        case other => fail(s"expected an unsupported kind, got $other")
      leafReason should include("TIME")
      val bufferFailure = intercept[IllegalArgumentException](
        ColumnBuffer.of(ColumnField("clock", ColumnKind.Time), timeLeaf),
      )
      bufferFailure.getMessage should include("TIME")

      val boundaryPath = dir.resolve("boundary.parquet")
      ParquetWriter.write(parquetTable, boundaryPath)
      val unknownProjection = intercept[IllegalArgumentException](
        ParquetReader.read(boundaryPath, parquetSchema, projection = Some(Vector("nope"))),
      )
      unknownProjection.getMessage should include("projection column 'nope' is not in the schema")

      val wrongCount = intercept[IllegalArgumentException](
        ParquetReader.read(
          boundaryPath,
          parquetSchema :+ ColumnField("extra", ColumnKind.Int32),
        ),
      )
      wrongCount.getMessage should include("the file has 11 columns, the schema declares 12")

      val wrongName = intercept[IllegalArgumentException](
        ParquetReader.read(
          boundaryPath,
          ColumnField("identifier", ColumnKind.Int32) +: parquetSchema.drop(1),
        ),
      )
      wrongName.getMessage should include(
        "column 0 is 'i32' in the file, the schema expects 'identifier'",
      )

      val wrongKind = intercept[IllegalArgumentException](
        ParquetReader.read(
          boundaryPath,
          ColumnField("i32", ColumnKind.Int64) +: parquetSchema.drop(1),
        ),
      )
      wrongKind.getMessage should include(
        "column 'i32' is Int32 in the file, the schema expects Int64",
      )

      val wrongDecimal = intercept[IllegalArgumentException](
        ParquetReader.read(
          boundaryPath,
          parquetSchema.map(field =>
            if field.name == "d9" then ColumnField("d9", ColumnKind.Decimal(9, 3)) else field,
          ),
        ),
      )
      wrongDecimal.getMessage should include(
        "Decimal(9, 2) in the file, the schema expects Decimal(9, 3)",
      )

      val bytes = Files.readAllBytes(boundaryPath)
      val truncatedPath = dir.resolve("truncated.parquet")
      val _ = Files.write(truncatedPath, bytes.take(4))
      val truncated = intercept[IllegalArgumentException](
        ParquetReader.read(truncatedPath, parquetSchema),
      )
      truncated.getMessage should include("too short")

      val nonParquetPath = dir.resolve("not.parquet")
      val _ = Files.write(nonParquetPath, "not a parquet file".getBytes(StandardCharsets.UTF_8))
      val nonParquet = intercept[IllegalArgumentException](
        ParquetReader.read(nonParquetPath, parquetSchema),
      )
      nonParquet.getMessage should include("does not end with the Parquet magic")

      val badStartPath = dir.resolve("bad-start.parquet")
      val badStart = bytes.clone()
      badStart(0) = 'Z'.toByte
      val _ = Files.write(badStartPath, badStart)
      val wrongStart = intercept[IllegalArgumentException](
        ParquetReader.read(badStartPath, parquetSchema),
      )
      wrongStart.getMessage should include("does not start with the Parquet magic")

      val tooPrecise = intercept[IllegalArgumentException] {
        val _ = WideInput.decimals("d", 19, 0, Array(1L))
      }
      tooPrecise.getMessage should include("decimal precision 19")
    }
  }

  "cross-format parity" should "match CSV and NDJSON rows for the same table" in {
    withTempDir { dir =>
      val parquetPath = dir.resolve("parity.parquet")
      val csvPath = dir.resolve("parity.csv")
      val jsonPath = dir.resolve("parity.ndjson")
      ParquetWriter.write(parquetTable, parquetPath)
      CsvWriter.write(parquetTable, csvPath)
      NdjsonWriter.write(parquetTable, jsonPath)
      val parquetRows = cellsOf(ParquetReader.read(parquetPath, parquetSchema))
      val csvRows = cellsOf(CsvReader.read(csvPath, parquetSchema))
      val jsonRows = cellsOf(NdjsonReader.read(jsonPath, parquetSchema))
      sameRows(parquetRows, parquetExpected)
      sameRows(csvRows, parquetExpected)
      sameRows(jsonRows, parquetExpected)
      sameRows(parquetRows, csvRows)
      sameRows(parquetRows, jsonRows)
    }
  }

  private def at(row: Vector[Cell], index: Int): Cell =
    row.lift(index).getOrElse(throw new AssertionError(s"missing cell $index"))

  private def cellsOf(collection: Dataset[Row]): Vector[Vector[Cell]] =
    collection.collect().map(_.cells).toVector

  private def sameRows(actual: Seq[Seq[Cell]], expected: Seq[Seq[Cell]]): Unit =
    actual.length shouldBe expected.length
    actual.zip(expected).foreach { (actualRow, expectedRow) =>
      actualRow.length shouldBe expectedRow.length
      actualRow.zip(expectedRow).foreach { (actualCell, expectedCell) =>
        sameCell(actualCell, expectedCell)
      }
    }

  private def sameCell(actual: Cell, expected: Cell): Unit = (actual, expected) match
    case (Cell.Null, Cell.Null) => ()
    case (Cell.Float64(left), Cell.Float64(right)) =>
      java.lang.Double.doubleToRawLongBits(left) shouldBe
        java.lang.Double.doubleToRawLongBits(right)
    case (Cell.Float32(left), Cell.Float32(right)) =>
      java.lang.Float.floatToRawIntBits(left) shouldBe java.lang.Float.floatToRawIntBits(right)
    case (left, right) => left shouldBe right

  private def withTempDir(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-allkinds")
    try body(dir)
    finally
      val stream = Files.walk(dir)
      try
        stream
          .sorted(java.util.Comparator.reverseOrder())
          .forEach(path => { val _ = Files.deleteIfExists(path) })
      finally stream.close()

end TestParquetAllKindsSuite
