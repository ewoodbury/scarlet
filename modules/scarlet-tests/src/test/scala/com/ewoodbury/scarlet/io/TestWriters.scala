package com.ewoodbury.scarlet.io

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, WideInput}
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

  private val sample = DistCollection.ofColumns(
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
    val wide = DistCollection.ofColumns(
      Vector(
        WideInput.doubles("d", Array(1.5, -2.25, 1.0e10)),
        WideInput.nullableFloats("f", Array(0.5f, Float.NaN, 1.0f), Array(true, true, true)),
      ),
      1,
    )
    val good = DistCollection.ofColumns(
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
    val empty = DistCollection.ofColumns(Vector(WideInput.ints("id", Array.empty[Int])), 1)
    output(out => CsvWriter.write(empty, out, ',', includeHeader = true)) shouldBe ""
  }

  it should "round-trip every kind, null, decimal, and Unicode through a file" in {
    withTempPath { path =>
      CsvWriter.write(matrix, path)
      val read = CsvReader.read(path, matrixSchema)
      read.collect().map(_.cells).toVector shouldBe matrixCells
    }
  }

  "the NDJSON writer" should "write one object per row with keys in schema order and nulls" in {
    output(out => NdjsonWriter.write(sample, out)) shouldBe
      "{\"id\":1,\"name\":\"ada\",\"note\":\"a,b\"}\n" +
      "{\"id\":null,\"name\":\"bob\",\"note\":\"say \\\"hi\\\"\"}\n" +
      "{\"id\":3,\"name\":null,\"note\":\"line\\nbreak\"}\n"
  }

  it should "escape control characters as unicode escapes" in {
    val control = DistCollection.ofColumns(
      Vector(WideInput.strings("s", Array("a\u0001b\bc\td\u001Fe"))),
      1,
    )
    output(out => NdjsonWriter.write(control, out)) shouldBe
      "{\"s\":\"a\\u0001b\\u0008c\\td\\u001Fe\"}\n"
  }

  it should "refuse a non-finite float" in {
    val wide = DistCollection.ofColumns(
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

  private val matrix = DistCollection.ofColumns(
    Vector(
      WideInput.nullableInts("i32", Array(-1, 0, Int.MaxValue), Array(true, true, true)),
      WideInput.nullableLongs("i64", Array(Long.MinValue, 0L, 9000000000L), Array(true, true, false)),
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

end TestWriters