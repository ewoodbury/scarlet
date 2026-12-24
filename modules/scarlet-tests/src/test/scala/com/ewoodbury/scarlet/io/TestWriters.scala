package com.ewoodbury.scarlet.io

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.time.{LocalDate, LocalDateTime, ZoneOffset}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Pins both writers: exact CSV and NDJSON output (quoting, escaping, null rendering, header
 * handling, key order), round trips that preserve every kind and every null, the refusal of
 * non-finite floats, and the stream ownership rules — the path form closes the file, the stream
 * form only flushes.
 */
class TestWriters extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val sample = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts("id", Array(1, 2, 3), Array(true, false, true)),
      WideInput.nullableStrings("name", Array("ada", "bob", "ca\"ry"), Array(true, true, false)),
      WideInput.nullableStrings(
        "note",
        Array("a,b", "say \"hi\"", "line\nbreak"),
        Array(true, true, true),
      ),
    ),
    1,
  )

  "the CSV writer" should "write quoted fields minimally and nulls as empty fields" in {
    output(out => CsvWriter.write(sample, out, ',', includeHeader = true)) shouldBe
      "id,name,note\n" +
      "1,ada,\"a,b\"\n" +
      ",bob,\"say \"\"hi\"\"\"\n" +
      "3,,\"line\nbreak\"\n"
  }

  it should "write a header only when asked, and any ASCII delimiter" in {
    output(out => CsvWriter.write(sample, out, ',', includeHeader = false)) shouldBe
      "1,ada,\"a,b\"\n" +
      ",bob,\"say \"\"hi\"\"\"\n" +
      "3,,\"line\nbreak\"\n"
    output(out => CsvWriter.write(sample, out, ';', includeHeader = false)) shouldBe
      "1;ada;a,b\n" +
      ";bob;\"say \"\"hi\"\"\"\n" +
      "3;;\"line\nbreak\"\n"
  }

  it should "refuse a non-finite float and write finite ones round-trip" in {
    val wide = DatasetPlans.ofColumns(
      Vector(
        WideInput.doubles("d", Array(1.5, -2.25, 1.0e10)),
        WideInput.nullableFloats("f", Array(0.5f, Float.NaN, 1.0f), Array(true, true, true)),
      ),
      1,
    )
    val good = DatasetPlans.ofColumns(
      Vector(WideInput.doubles("d", Array(1.5, -2.25, 1.0e10))),
      1,
    )
    output(out => CsvWriter.write(good, out, ',', includeHeader = false)) shouldBe
      "1.5\n-2.25\n1.0E10\n"
    val thrown = the[IllegalArgumentException] thrownBy
      CsvWriter.write(wide, new ByteArrayOutputStream(), ',', includeHeader = false)
    thrown.getMessage should include("row 2, column 2")
    thrown.getMessage should include("Float32")
  }

  it should "write nothing for an empty collection" in {
    val empty = DatasetPlans.ofColumns(Vector(WideInput.ints("id", Array.empty[Int])), 1)
    output(out => CsvWriter.write(empty, out, ',', includeHeader = true)) shouldBe ""
  }

  it should "round-trip every kind, null, decimal, and Unicode through a file" in {
    withTempPath { path =>
      CsvWriter.write(matrix, path)
      val read = CsvReader.read(path, matrixSchema)
      read.collect().map(_.cells).toVector shouldBe matrixCells
    }
  }

  it should "quote values containing the delimiter and round-trip them" in {
    val schema = Vector(
      ColumnField("n", ColumnKind.Int32),
      ColumnField("d", ColumnKind.Decimal(6, 2)),
      ColumnField("day", ColumnKind.Date),
      ColumnField("clock", ColumnKind.Time),
    )
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("n", Array(-5, 6)),
        WideInput.decimals("d", 6, 2, Array(-125L, 250L)),
        WideInput.dates("day", Array(-1, 0)),
        WideInput.times("clock", Array(3723_000_000L, 0L)),
      ),
      1,
    )
    val cells = Vector(
      Vector(Cell.Int32(-5), Cell.Decimal(6, 2, -125L), Cell.Date(-1), Cell.Time(3723_000_000L)),
      Vector(Cell.Int32(6), Cell.Decimal(6, 2, 250L), Cell.Date(0), Cell.Time(0L)),
    )
    withTempPath { path =>
      CsvWriter.write(table, path, delimiter = '-', includeHeader = true)
      val text = Files.readString(path, StandardCharsets.UTF_8)
      text should include("\"-5\"")
      text should include("\"1969-12-31\"")
      val read = CsvReader.read(path, schema, delimiter = '-', hasHeader = true)
      read.collect().map(_.cells).toVector shouldBe cells
    }
    withTempPath { path =>
      CsvWriter.write(table, path, delimiter = '.', includeHeader = true)
      val text = Files.readString(path, StandardCharsets.UTF_8)
      text should include("\"-1.25\"")
      val read = CsvReader.read(path, schema, delimiter = '.', hasHeader = true)
      read.collect().map(_.cells).toVector shouldBe cells
    }
  }

  "the NDJSON writer" should "write one object per row with keys in schema order and nulls" in {
    output(out => NdjsonWriter.write(sample, out)) shouldBe
      "{\"id\":1,\"name\":\"ada\",\"note\":\"a,b\"}\n" +
      "{\"id\":null,\"name\":\"bob\",\"note\":\"say \\\"hi\\\"\"}\n" +
      "{\"id\":3,\"name\":null,\"note\":\"line\\nbreak\"}\n"
  }

  it should "escape control characters as unicode escapes" in {
    val control = DatasetPlans.ofColumns(
      Vector(WideInput.strings("s", Array("a\u0001b\bc\td\u001Fe"))),
      1,
    )
    output(out => NdjsonWriter.write(control, out)) shouldBe
      "{\"s\":\"a\\u0001b\\u0008c\\td\\u001Fe\"}\n"
  }

  it should "refuse a non-finite float" in {
    val wide = DatasetPlans.ofColumns(
      Vector(WideInput.doubles("d", Array(java.lang.Double.POSITIVE_INFINITY))),
      1,
    )
    val thrown = the[IllegalArgumentException] thrownBy
      NdjsonWriter.write(wide, new ByteArrayOutputStream())
    thrown.getMessage should include("has no JSON form")
  }

  it should "round-trip every kind, null, decimal, and Unicode through a file" in {
    withTempPath { path =>
      NdjsonWriter.write(matrix, path)
      val read = NdjsonReader.read(path, matrixSchema)
      read.collect().map(_.cells).toVector shouldBe matrixCells
    }
  }

  "a temporal file" should "write the pinned CSV and NDJSON text forms" in {
    output(out => CsvWriter.write(temporal, out, ',', includeHeader = true)) shouldBe
      "day,moment\n" +
      "2024-03-07,2024-03-07T10:30:00\n" +
      ",1969-12-31T23:59:59.500000\n" +
      "1970-01-01,\n"
    output(out => NdjsonWriter.write(temporal, out)) shouldBe
      "{\"day\":\"2024-03-07\",\"moment\":\"2024-03-07T10:30:00\"}\n" +
      "{\"day\":null,\"moment\":\"1969-12-31T23:59:59.500000\"}\n" +
      "{\"day\":\"1970-01-01\",\"moment\":null}\n"
  }

  it should "round-trip dates and timestamps through CSV" in {
    withTempPath { path =>
      CsvWriter.write(temporal, path)
      CsvReader.read(path, temporalSchema).collect().map(_.cells).toVector shouldBe temporalCells
    }
  }

  it should "round-trip dates and timestamps through NDJSON" in {
    withTempPath { path =>
      NdjsonWriter.write(temporal, path)
      NdjsonReader
        .read(path, temporalSchema)
        .collect()
        .map(_.cells)
        .toVector shouldBe temporalCells
    }
  }

  it should "refuse malformed temporal text with the line, the column, and a preview" in {
    val badDay = the[IllegalArgumentException] thrownBy {
      withContent("day,moment\nnope,2024-03-07T10:30:00\n") { path =>
        CsvReader.read(path, temporalSchema)
      }
    }
    badDay.getMessage should include("line 2")
    badDay.getMessage should include("column day")
    badDay.getMessage should include("'nope'")
    badDay.getMessage should include("not a DATE")

    val badMonth = the[IllegalArgumentException] thrownBy {
      withContent("day,moment\n2024-13-01,2024-03-07T10:30:00\n") { path =>
        CsvReader.read(path, temporalSchema)
      }
    }
    badMonth.getMessage should include("not a DATE")

    val badHour = the[IllegalArgumentException] thrownBy {
      withContent("day,moment\n1970-01-01,2024-03-07T25:00:00\n") { path =>
        CsvReader.read(path, temporalSchema)
      }
    }
    badHour.getMessage should include("column moment")
    badHour.getMessage should include("not a TIMESTAMP")

    val longFraction = the[IllegalArgumentException] thrownBy {
      withContent("day,moment\n1970-01-01,1970-01-01T00:00:00.1234567\n") { path =>
        CsvReader.read(path, temporalSchema)
      }
    }
    longFraction.getMessage should include("a TIMESTAMP fraction must be 1 to 6 digits")

    val emptyFraction = the[IllegalArgumentException] thrownBy {
      withContent("day,moment\n1970-01-01,1970-01-01T00:00:00.\n") { path =>
        CsvReader.read(path, temporalSchema)
      }
    }
    emptyFraction.getMessage should include("a TIMESTAMP fraction must be 1 to 6 digits")
  }

  it should "refuse a number and a malformed string in a temporal NDJSON field" in {
    val number = the[IllegalArgumentException] thrownBy {
      withContent("{\"day\":19789,\"moment\":\"2024-03-07T10:30:00\"}\n") { path =>
        NdjsonReader.read(path, temporalSchema)
      }
    }
    number.getMessage should include("column 'day' is Date, found a number")

    val badText = the[IllegalArgumentException] thrownBy {
      withContent("{\"day\":\"nope\"}\n") { path =>
        NdjsonReader.read(path, temporalSchema)
      }
    }
    badText.getMessage should include("line 1")
    badText.getMessage should include("column 'day'")
    badText.getMessage should include("'nope'")
    badText.getMessage should include("not a DATE")
  }

  it should "refuse a temporal value whose year has no text form" in {
    val tenThousandDay = LocalDate.of(10000, 1, 1).toEpochDay.toInt
    val dates = DatasetPlans.ofColumns(Vector(WideInput.dates("day", Array(tenThousandDay))), 1)
    val csv = the[IllegalArgumentException] thrownBy
      CsvWriter.write(dates, new ByteArrayOutputStream, ',', false)
    csv.getMessage should include("row 1, column 1")
    csv.getMessage should include("has no CSV form")
    csv.getMessage should include("outside the writable range")
    val json = the[IllegalArgumentException] thrownBy
      NdjsonWriter.write(dates, new ByteArrayOutputStream)
    json.getMessage should include("has no JSON form")

    val tenThousandMicros =
      LocalDateTime.of(10000, 1, 1, 0, 0).toInstant(ZoneOffset.UTC).getEpochSecond * 1_000_000L
    val stamps =
      DatasetPlans.ofColumns(Vector(WideInput.timestamps("moment", Array(tenThousandMicros))), 1)
    val stampCsv = the[IllegalArgumentException] thrownBy
      CsvWriter.write(stamps, new ByteArrayOutputStream, ',', false)
    stampCsv.getMessage should include("has no CSV form")
    stampCsv.getMessage should include("outside the writable range")
    val stampJson = the[IllegalArgumentException] thrownBy
      NdjsonWriter.write(stamps, new ByteArrayOutputStream)
    stampJson.getMessage should include("has no JSON form")
  }

  "the writers" should "leave the caller's stream open and flush it" in {
    val out = ByteArrayOutputStream()
    CsvWriter.write(sample, out, ',', includeHeader = false)
    out.size() should be > 0
    NdjsonWriter.write(sample, out)
    out.size() should be > 0
    val text = new String(out.toByteArray(), StandardCharsets.UTF_8)
    text should include("1,ada")
    text should include("{\"id\":1")
  }

  private val matrixSchema = Vector(
    ColumnField("i32", ColumnKind.Int32),
    ColumnField("i64", ColumnKind.Int64),
    ColumnField("f64", ColumnKind.Float64),
    ColumnField("f32", ColumnKind.Float32),
    ColumnField("ok", ColumnKind.Bool),
    ColumnField("txt", ColumnKind.Utf8),
    ColumnField("dec", ColumnKind.Decimal(18, 2)),
  )

  private val matrix = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts("i32", Array(-1, 0, Int.MaxValue), Array(true, true, true)),
      WideInput
        .nullableLongs("i64", Array(Long.MinValue, 0L, 9000000000L), Array(true, true, false)),
      WideInput.nullableDoubles("f64", Array(1.5, -2.25, 1.0e10), Array(true, true, true)),
      WideInput.nullableFloats("f32", Array(0.5f, -1.25f, 3.0f), Array(true, false, true)),
      WideInput.nullableBools("ok", Array(true, false, true), Array(true, true, false)),
      WideInput.nullableStrings(
        "txt",
        Array("ada, \"x\"", "héllo \uD83D\uDE00", "line\nbreak\"q\""),
        Array(true, true, false),
      ),
      WideInput.nullableDecimals(
        "dec",
        18,
        2,
        Array(-12345L, 0L, 9999999999999999L),
        Array(true, true, true),
      ),
    ),
    1,
  )

  private val matrixCells = Vector(
    Vector(
      Cell.Int32(-1),
      Cell.Int64(Long.MinValue),
      Cell.Float64(1.5),
      Cell.Float32(0.5f),
      Cell.Bool(true),
      Cell.Utf8("ada, \"x\""),
      Cell.Decimal(18, 2, -12345L),
    ),
    Vector(
      Cell.Int32(0),
      Cell.Int64(0L),
      Cell.Float64(-2.25),
      Cell.Null,
      Cell.Bool(false),
      Cell.Utf8("héllo \uD83D\uDE00"),
      Cell.Decimal(18, 2, 0L),
    ),
    Vector(
      Cell.Int32(Int.MaxValue),
      Cell.Null,
      Cell.Float64(1.0e10),
      Cell.Float32(3.0f),
      Cell.Null,
      Cell.Null,
      Cell.Decimal(18, 2, 9999999999999999L),
    ),
  )

  // Day 19789 is 2024-03-07, -25442 is 1900-05-06, and 0 is the epoch; moment
  // 1709807400000000 is 2024-03-07T10:30:00 and -500000 is 1969-12-31T23:59:59.500000.
  private val temporalSchema = Vector(
    ColumnField("day", ColumnKind.Date),
    ColumnField("moment", ColumnKind.Timestamp),
  )

  private val temporal = DatasetPlans.ofColumns(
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

  private val temporalCells = Vector(
    Vector(Cell.Date(19789), Cell.Timestamp(1709807400_000000L)),
    Vector(Cell.Null, Cell.Timestamp(-500_000L)),
    Vector(Cell.Date(0), Cell.Null),
  )

  private def output(write: (java.io.OutputStream) => Unit): String =
    val out = ByteArrayOutputStream()
    write(out)
    new String(out.toByteArray(), StandardCharsets.UTF_8)

  private def withTempPath(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-writers")
    val file = dir.resolve("data")
    try body(file)
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)

  private def withContent(content: String)(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-writers")
    val file = dir.resolve("data")
    Files.write(file, content.getBytes(StandardCharsets.UTF_8))
    try body(file)
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)

end TestWriters
