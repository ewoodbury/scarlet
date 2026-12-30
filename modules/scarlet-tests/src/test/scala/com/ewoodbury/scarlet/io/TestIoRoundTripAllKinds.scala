package com.ewoodbury.scarlet.io

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Cross-kind CSV and NDJSON round-trip and refusal coverage: boundary values for every kind, nulls
 * in every position, awkward strings, CSV and NDJSON options, malformed or out-of-range refusals,
 * non-finite writer refusals, and cross-format parity.
 */
class TestIoRoundTripAllKinds extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val boundarySchema = Vector(
    ColumnField("i32", ColumnKind.Int32),
    ColumnField("i64", ColumnKind.Int64),
    ColumnField("f64", ColumnKind.Float64),
    ColumnField("f32", ColumnKind.Float32),
    ColumnField("ok", ColumnKind.Bool),
    ColumnField("txt", ColumnKind.Utf8),
    ColumnField("d0", ColumnKind.Decimal(1, 0)),
    ColumnField("d4", ColumnKind.Decimal(9, 4)),
    ColumnField("d2", ColumnKind.Decimal(18, 2)),
    ColumnField("day", ColumnKind.Date),
    ColumnField("moment", ColumnKind.Timestamp),
    ColumnField("clock", ColumnKind.Time),
  )

  private val boundaryTable = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("i32", Array(Int.MinValue, Int.MaxValue, 0)),
      WideInput.longs("i64", Array(Long.MinValue, Long.MaxValue, 0L)),
      WideInput.doubles("f64", Array(-0.0, Double.MaxValue, Double.MinPositiveValue)),
      WideInput.floats("f32", Array(Float.MinPositiveValue, -0.0f, 0.1f)),
      WideInput.bools("ok", Array(true, false, true)),
      WideInput.strings("txt", Array("plain", "héllo \uD83D\uDE00", "x")),
      WideInput.decimals("d0", 1, 0, Array(-9L, 9L, 0L)),
      WideInput.decimals("d4", 9, 4, Array(-999_999_999L, 999_999_999L, 0L)),
      WideInput.decimals(
        "d2",
        18,
        2,
        Array(-999_999_999_999_999_999L, 999_999_999_999_999_999L, 0L),
      ),
      WideInput.dates("day", Array(-1, -25442, 0)),
      WideInput.timestamps("moment", Array(-500_000L, -1L, 0L)),
      WideInput.times("clock", Array(0L, 86_399_999_999L, 3_723_500_000L)),
    ),
    2,
  )

  private val boundaryExpected = Vector(
    Vector(
      Cell.Int32(Int.MinValue),
      Cell.Int64(Long.MinValue),
      Cell.Float64(-0.0),
      Cell.Float32(Float.MinPositiveValue),
      Cell.Bool(true),
      Cell.Utf8("plain"),
      Cell.Decimal(1, 0, -9L),
      Cell.Decimal(9, 4, -999_999_999L),
      Cell.Decimal(18, 2, -999_999_999_999_999_999L),
      Cell.Date(-1),
      Cell.Timestamp(-500_000L),
      Cell.Time(0L),
    ),
    Vector(
      Cell.Int32(Int.MaxValue),
      Cell.Int64(Long.MaxValue),
      Cell.Float64(Double.MaxValue),
      Cell.Float32(-0.0f),
      Cell.Bool(false),
      Cell.Utf8("héllo \uD83D\uDE00"),
      Cell.Decimal(1, 0, 9L),
      Cell.Decimal(9, 4, 999_999_999L),
      Cell.Decimal(18, 2, 999_999_999_999_999_999L),
      Cell.Date(-25442),
      Cell.Timestamp(-1L),
      Cell.Time(86_399_999_999L),
    ),
    Vector(
      Cell.Int32(0),
      Cell.Int64(0L),
      Cell.Float64(Double.MinPositiveValue),
      Cell.Float32(0.1f),
      Cell.Bool(true),
      Cell.Utf8("x"),
      Cell.Decimal(1, 0, 0L),
      Cell.Decimal(9, 4, 0L),
      Cell.Decimal(18, 2, 0L),
      Cell.Date(0),
      Cell.Timestamp(0L),
      Cell.Time(3_723_500_000L),
    ),
  )

  "a round-trip across every kind" should "preserve boundary values and cross-format parity" in {
    withTempDir { dir =>
      val csvPath = dir.resolve("boundary.csv")
      CsvWriter.write(boundaryTable, csvPath)
      val csvRows = IoTestSupport.cellsOf(CsvReader.read(csvPath, boundarySchema))
      sameRows(csvRows, boundaryExpected)

      val jsonPath = dir.resolve("boundary.ndjson")
      NdjsonWriter.write(boundaryTable, jsonPath)
      val jsonRows = IoTestSupport.cellsOf(NdjsonReader.read(jsonPath, boundarySchema))
      sameRows(jsonRows, boundaryExpected)
      sameRows(csvRows, jsonRows)
    }
  }

  private val nullSchema = Vector(
    ColumnField("i32", ColumnKind.Int32),
    ColumnField("i64", ColumnKind.Int64),
    ColumnField("f64", ColumnKind.Float64),
    ColumnField("f32", ColumnKind.Float32),
    ColumnField("ok", ColumnKind.Bool),
    ColumnField("txt", ColumnKind.Utf8),
    ColumnField("dec", ColumnKind.Decimal(6, 2)),
    ColumnField("day", ColumnKind.Date),
    ColumnField("moment", ColumnKind.Timestamp),
    ColumnField("clock", ColumnKind.Time),
    ColumnField("gone", ColumnKind.Int32),
  )

  private val nullTable =
    val present = Array(false, true, false)
    val gone = Array(false, false, false)
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("i32", Array(0, 1, 0), present),
        WideInput.nullableLongs("i64", Array(0L, 2L, 0L), present),
        WideInput.nullableDoubles("f64", Array(0.0, 1.5, 0.0), present),
        WideInput.nullableFloats("f32", Array(0.0f, 0.5f, 0.0f), present),
        WideInput.nullableBools("ok", Array(false, true, false), present),
        WideInput.nullableStrings("txt", Array("", "present", ""), present),
        WideInput.nullableDecimals("dec", 6, 2, Array(0L, 1234L, 0L), present),
        WideInput.nullableDates("day", Array(0, 1, 0), present),
        WideInput.nullableTimestamps("moment", Array(0L, 1_000_000L, 0L), present),
        WideInput.nullableTimes("clock", Array(0L, 3_723_000_000L, 0L), present),
        WideInput.nullableInts("gone", Array(0, 0, 0), gone),
      ),
      1,
    )

  private val nullExpected = Vector(
    Vector.fill(11)(Cell.Null),
    Vector(
      Cell.Int32(1),
      Cell.Int64(2L),
      Cell.Float64(1.5),
      Cell.Float32(0.5f),
      Cell.Bool(true),
      Cell.Utf8("present"),
      Cell.Decimal(6, 2, 1234L),
      Cell.Date(1),
      Cell.Timestamp(1_000_000L),
      Cell.Time(3_723_000_000L),
      Cell.Null,
    ),
    Vector.fill(11)(Cell.Null),
  )

  "nulls" should "stay null in every kind, position, and all-null column" in {
    withTempDir { dir =>
      val csvPath = dir.resolve("nulls.csv")
      CsvWriter.write(nullTable, csvPath)
      val csvRows = IoTestSupport.cellsOf(CsvReader.read(csvPath, nullSchema))
      sameRows(csvRows, nullExpected)
      csvRows.headOption.map(_.forall(cell => cell == Cell.Null)) shouldBe Some(true)
      csvRows.lastOption.map(_.forall(cell => cell == Cell.Null)) shouldBe Some(true)

      val jsonPath = dir.resolve("nulls.ndjson")
      NdjsonWriter.write(nullTable, jsonPath)
      val jsonRows = IoTestSupport.cellsOf(NdjsonReader.read(jsonPath, nullSchema))
      sameRows(jsonRows, nullExpected)
      jsonRows.headOption.map(_.forall(cell => cell == Cell.Null)) shouldBe Some(true)
      jsonRows.lastOption.map(_.forall(cell => cell == Cell.Null)) shouldBe Some(true)
    }
  }

  private val awkwardSchema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("txt", ColumnKind.Utf8),
  )

  private val awkwardValues = Vector(
    "comma,inside",
    "quote \"inside\"",
    "line\nbreak",
    "cr\rreturn",
    " leading and trailing ",
    "héllo \uD83D\uDE00",
    "\uFEFFleading-bom",
    "",
  )

  private val awkwardTable =
    val ids = Array(1, 2, 3, 4, 5, 6, 7, 8, 9)
    val texts = (awkwardValues :+ "unused-null-placeholder").toArray
    val present = Array(true, true, true, true, true, true, true, true, false)
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", ids),
        WideInput.nullableStrings("txt", texts, present),
      ),
      1,
    )

  "awkward strings" should "round-trip quoting, newlines, spaces, Unicode, and BOM" in {
    withTempDir { dir =>
      val csvPath = dir.resolve("strings.csv")
      CsvWriter.write(awkwardTable, csvPath)
      val csvText = Files.readString(csvPath, StandardCharsets.UTF_8)
      csvText should include("8,\n")
      csvText should include("9,\n")
      val csvRows = IoTestSupport.cellsOf(CsvReader.read(csvPath, awkwardSchema))
      val expectedCsv = awkwardValues.take(7).zipWithIndex.map { (value, index) =>
        Vector(Cell.Int32(index + 1), Cell.Utf8(value))
      } ++ Vector(
        Vector(Cell.Int32(8), Cell.Null),
        Vector(Cell.Int32(9), Cell.Null),
      )
      sameRows(csvRows, expectedCsv)

      val jsonPath = dir.resolve("strings.ndjson")
      NdjsonWriter.write(awkwardTable, jsonPath)
      val jsonText = Files.readString(jsonPath, StandardCharsets.UTF_8)
      jsonText should include("{\"id\":8,\"txt\":\"\"}")
      jsonText should include("{\"id\":9,\"txt\":null}")
      val jsonRows = IoTestSupport.cellsOf(NdjsonReader.read(jsonPath, awkwardSchema))
      val expectedJson = awkwardValues.zipWithIndex.map { (value, index) =>
        Vector(Cell.Int32(index + 1), Cell.Utf8(value))
      } :+ Vector(Cell.Int32(9), Cell.Null)
      sameRows(jsonRows, expectedJson)
    }
  }

  "format options" should "honor CSV headers, delimiters, partitions, and NDJSON key order" in {
    val schema = Vector(
      ColumnField("id", ColumnKind.Int32),
      ColumnField("txt", ColumnKind.Utf8),
      ColumnField("clock", ColumnKind.Time),
    )
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4)),
        WideInput
          .nullableStrings("txt", Array("a", "b", "c", "d"), Array(true, true, false, true)),
        WideInput.nullableTimes(
          "clock",
          Array(0L, 3_723_000_000L, 86_399_999_999L, 0L),
          Array(true, true, true, false),
        ),
      ),
      2,
    )
    val expected = Vector(
      Vector(Cell.Int32(1), Cell.Utf8("a"), Cell.Time(0L)),
      Vector(Cell.Int32(2), Cell.Utf8("b"), Cell.Time(3_723_000_000L)),
      Vector(Cell.Int32(3), Cell.Null, Cell.Time(86_399_999_999L)),
      Vector(Cell.Int32(4), Cell.Utf8("d"), Cell.Null),
    )
    withTempDir { dir =>
      val headerCsv = dir.resolve("header.csv")
      CsvWriter.write(table, headerCsv, ',', includeHeader = true)
      sameRows(
        IoTestSupport.cellsOf(CsvReader.read(headerCsv, schema, hasHeader = true)),
        expected,
      )

      val noHeaderCsv = dir.resolve("no-header.csv")
      CsvWriter.write(table, noHeaderCsv, ',', includeHeader = false)
      sameRows(
        IoTestSupport.cellsOf(CsvReader.read(noHeaderCsv, schema, hasHeader = false)),
        expected,
      )

      val semiCsv = dir.resolve("semi.csv")
      CsvWriter.write(table, semiCsv, ';', includeHeader = true)
      sameRows(
        IoTestSupport.cellsOf(CsvReader.read(semiCsv, schema, delimiter = ';', hasHeader = true)),
        expected,
      )

      sameRows(IoTestSupport.cellsOf(CsvReader.readPartitioned(headerCsv, schema, 3)), expected)

      val jsonPath = dir.resolve("options.ndjson")
      NdjsonWriter.write(table, jsonPath)
      sameRows(IoTestSupport.cellsOf(NdjsonReader.readPartitioned(jsonPath, schema, 3)), expected)

      val reordered = dir.resolve("reordered.ndjson")
      val content =
        """{"clock":"00:00:00","txt":"a","id":1}
          |{"id":2,"clock":"01:02:03","txt":"b"}
          |{"txt":null,"id":3,"clock":"23:59:59.999999"}
          |{"clock":null,"txt":"d","id":4}
          |""".stripMargin
      Files.write(reordered, content.getBytes(StandardCharsets.UTF_8))
      sameRows(IoTestSupport.cellsOf(NdjsonReader.read(reordered, schema)), expected)
    }
  }

  "text readers" should "refuse malformed or out-of-range values naming line and column" in {
    val csvCases = Vector(
      (ColumnKind.Int32, "2147483648", "outside the Int32 range"),
      (ColumnKind.Int64, "9223372036854775808", "outside the Int64 range"),
      (ColumnKind.Float64, "not-a-number", "not a number"),
      (ColumnKind.Float32, "not-a-number", "not a number"),
      (ColumnKind.Bool, "yes", "is not true or false"),
      (ColumnKind.Decimal(6, 2), "12.345", "more than 2 fractional digits"),
      (ColumnKind.Decimal(6, 2), "99999.99", "does not fit precision 6"),
      (ColumnKind.Date, "2020-13-01", "not a DATE"),
      (ColumnKind.Timestamp, "2024-03-07T25:00:00", "not a TIMESTAMP"),
      (ColumnKind.Time, "24:00:00", "not a TIME"),
    )
    csvCases.foreach { (kind, bad, hint) =>
      csvRefusal(kind, bad, hint)
    }
    val ndjsonCases = Vector(
      (ColumnKind.Int32, "2147483648", "outside the Int32 range"),
      (ColumnKind.Int64, "9223372036854775808", "outside the Int64 range"),
      (ColumnKind.Float64, "\"nope\"", "is Float64, found a string"),
      (ColumnKind.Float32, "\"nope\"", "is Float32, found a string"),
      (ColumnKind.Bool, "\"yes\"", "is Bool, found a string"),
      (ColumnKind.Utf8, "1", "is Utf8, found a number"),
      (ColumnKind.Decimal(6, 2), "12.345", "more than 2 fractional digits"),
      (ColumnKind.Date, "\"2020-13-01\"", "not a DATE"),
      (ColumnKind.Timestamp, "\"2024-03-07T25:00:00\"", "not a TIMESTAMP"),
      (ColumnKind.Time, "\"24:00:00\"", "not a TIME"),
      (ColumnKind.Date, "1", "is Date, found a number"),
      (ColumnKind.Timestamp, "1", "is Timestamp, found a number"),
      (ColumnKind.Time, "1", "is Time, found a number"),
    )
    ndjsonCases.foreach { (kind, bad, hint) =>
      ndjsonRefusal(kind, bad, hint)
    }
  }

  "text writers" should "refuse non-finite Float64 and Float32 values" in {
    writerRefusal(WideInput.doubles("f", Array(Double.NaN)), "Float64")
    writerRefusal(WideInput.doubles("f", Array(Double.PositiveInfinity)), "Float64")
    writerRefusal(WideInput.floats("f", Array(Float.NaN)), "Float32")
    writerRefusal(WideInput.floats("f", Array(Float.NegativeInfinity)), "Float32")
  }

  private def csvRefusal(kind: ColumnKind, bad: String, hint: String): Unit =
    withTempDir { dir =>
      val file = dir.resolve("bad.csv")
      val _ = Files.write(file, s"x\n$bad\n".getBytes(StandardCharsets.UTF_8))
      val thrown = the[IllegalArgumentException] thrownBy {
        val _ = IoTestSupport.cellsOf(CsvReader.read(file, Vector(ColumnField("x", kind))))
      }
      thrown.getMessage should include("line 2")
      thrown.getMessage should include("column x")
      thrown.getMessage should include(hint)
    }

  private def ndjsonRefusal(kind: ColumnKind, badJson: String, hint: String): Unit =
    withTempDir { dir =>
      val file = dir.resolve("bad.ndjson")
      val _ = Files.write(file, s"""{"x":$badJson}\n""".getBytes(StandardCharsets.UTF_8))
      val thrown = the[IllegalArgumentException] thrownBy {
        val _ = IoTestSupport.cellsOf(NdjsonReader.read(file, Vector(ColumnField("x", kind))))
      }
      thrown.getMessage should include("line 1")
      thrown.getMessage should include("column 'x'")
      thrown.getMessage should include(hint)
    }

  private def writerRefusal(input: WideInput, kindName: String): Unit =
    val table = DatasetPlans.ofColumns(Vector(input), 1)
    val csv = the[IllegalArgumentException] thrownBy
      CsvWriter.write(table, new ByteArrayOutputStream(), ',', includeHeader = false)
    csv.getMessage should include("row 1, column 1")
    csv.getMessage should include(kindName)
    csv.getMessage should include("has no CSV form")
    val json = the[IllegalArgumentException] thrownBy
      NdjsonWriter.write(table, new ByteArrayOutputStream())
    json.getMessage should include(kindName)
    json.getMessage should include("has no JSON form")

  private def sameRows(actual: Vector[Vector[Cell]], expected: Vector[Vector[Cell]]): Unit =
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
    val dir = IoTestSupport.tempDir("scarlet-io-roundtrip")
    try body(dir)
    finally
      val stream = Files.walk(dir)
      try
        stream
          .sorted(java.util.Comparator.reverseOrder())
          .forEach(path => { val _ = Files.deleteIfExists(path) })
      finally stream.close()

end TestIoRoundTripAllKinds
