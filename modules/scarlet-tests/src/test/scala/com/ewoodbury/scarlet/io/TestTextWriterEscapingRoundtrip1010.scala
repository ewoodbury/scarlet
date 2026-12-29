package com.ewoodbury.scarlet.io

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, File}
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.sql.DriverManager

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Assignment 1010: CSV and NDJSON writer escaping of control characters and edge text. Each case
 * writes through [[CsvWriter]] or [[NdjsonWriter]] and reads the bytes back with Scarlet and with
 * DuckDB (`read_csv` all-varchar, `read_ndjson` with an explicit VARCHAR column); the two reads
 * must agree. CSV treats an empty field as null in both engines, so an empty string and a null
 * read back the same (NDJSON keeps them apart). A single-column null row writes a blank line,
 * which Scarlet's reader drops while DuckDB reads it as a null row; that one difference is pinned
 * Scarlet-only and recorded in the assignment's `## Results`.
 */
final class TestTextWriterEscapingRoundtrip1010
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val schema1 = Vector(ColumnField("t", ColumnKind.Utf8))
  private val schema2 =
    Vector(ColumnField("t", ColumnKind.Utf8), ColumnField("u", ColumnKind.Utf8))

  private def oneCol(name: String, values: Array[String], present: Array[Boolean]): Dataset[Row] =
    DatasetPlans.ofColumns(Vector(WideInput.nullableStrings(name, values, present)), 1)

  private def twoCol(
      first: Array[String],
      firstPresent: Array[Boolean],
      second: Array[String],
      secondPresent: Array[Boolean],
  ): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableStrings("t", first, firstPresent),
        WideInput.nullableStrings("u", second, secondPresent),
      ),
      1,
    )

  private def writeCsv(dataset: Dataset[Row], delim: Char): Array[Byte] =
    val out = new ByteArrayOutputStream()
    CsvWriter.write(dataset, out, delim, true)
    out.toByteArray

  private def writeNdjson(dataset: Dataset[Row]): Array[Byte] =
    val out = new ByteArrayOutputStream()
    NdjsonWriter.write(dataset, out)
    out.toByteArray

  private def scarletCsv(
      bytes: Array[Byte],
      schema: Vector[ColumnField],
      delim: Char,
  ): List[Vector[Cell]] =
    val file = File.createTempFile("writer1010", ".csv")
    try
      Files.write(file.toPath, bytes)
      CsvReader.read(file.toPath, schema, delim, true).collect().toList.map(_.cells)
    finally file.delete()

  private def duckCsv(bytes: Array[Byte], delim: Char, cols: Int): List[Vector[Cell]] =
    val file = File.createTempFile("writer1010", ".csv")
    try
      Files.write(file.toPath, bytes)
      val delimSql = s"'${if delim == '\t' then "\\t" else delim}'"
      val connection = DriverManager.getConnection("jdbc:duckdb:")
      try
        val rs = connection
          .createStatement()
          .executeQuery(
            s"select * from read_csv('${file.getAbsolutePath}', header = true, all_varchar = true, " +
              s"sample_size = -1, delim = $delimSql) order by ${if cols == 1 then "1" else "1, 2"}",
          )
        def cell(index: Int): Cell =
          if rs.getObject(index) == null then Cell.Null else Cell.Utf8(rs.getString(index))
        def loop(): List[Vector[Cell]] =
          if rs.next() then (1 to cols).toVector.map(cell) :: loop() else List.empty
        loop().reverse.sortBy(_.toString)
      finally connection.close()
    finally file.delete()

  private def scarletNdjson(bytes: Array[Byte]): List[Vector[Cell]] =
    NdjsonReader.read(new ByteArrayInputStream(bytes), schema1).collect().toList.map(_.cells)

  private def duckNdjson(bytes: Array[Byte]): List[Vector[Cell]] =
    val file = File.createTempFile("writer1010", ".ndjson")
    try
      Files.write(file.toPath, bytes)
      val connection = DriverManager.getConnection("jdbc:duckdb:")
      try
        val rs = connection
          .createStatement()
          .executeQuery(
            s"select * from read_ndjson('${file.getAbsolutePath}', columns = {'t': 'VARCHAR'}) order by 1 nulls last",
          )
        def loop(): List[Vector[Cell]] =
          if rs.next() then
            Vector(
              if rs.getObject(1) == null then Cell.Null else Cell.Utf8(rs.getString(1)),
            ) :: loop()
          else List.empty
        loop().reverse.sortBy(_.toString)
      finally connection.close()
    finally file.delete()

  private def agreeCsv(values: Array[String], present: Array[Boolean], delim: Char = ','): Unit =
    val bytes = writeCsv(oneCol("t", values, present), delim)
    scarletCsv(bytes, schema1, delim).sortBy(_.toString) shouldBe
      duckCsv(bytes, delim, 1).sortBy(_.toString)

  private def agreeNdjson(values: Array[String], present: Array[Boolean]): Unit =
    val bytes = writeNdjson(oneCol("t", values, present))
    scarletNdjson(bytes).sortBy(_.toString) shouldBe duckNdjson(bytes).sortBy(_.toString)

  "CSV" should "read an empty string and a NULL back as NULL in both engines" in {
    Class.forName("org.duckdb.DuckDBDriver")
    val bytes = writeCsv(
      twoCol(Array("", "ignored"), Array(true, false), Array("a", "b"), Array(true, true)),
      ',',
    )
    scarletCsv(bytes, schema2, ',') shouldBe List(
      Vector(Cell.Null, Cell.Utf8("a")),
      Vector(Cell.Null, Cell.Utf8("b")),
    )
    duckCsv(bytes, ',', 2) shouldBe scarletCsv(bytes, schema2, ',').sortBy(_.toString)
  }

  it should "preserve spaces-only and edge-space text" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agreeCsv(Array("   ", " x", "x "), Array(true, true, true))
  }

  it should "preserve commas, quotes and backslashes" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agreeCsv(Array("a,b", "a\"b", "a\\b"), Array(true, true, true))
  }

  it should "preserve CR, LF and CRLF" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agreeCsv(Array("a\rb", "a\nb", "a\r\nb"), Array(true, true, true))
  }

  it should "preserve control characters, NUL and DEL" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agreeCsv(
      Array(
        (1 to 31).filter(i => i != 10 && i != 13).map(_.toChar).mkString,
        "a\u0000b",
        "a\u007fb",
      ),
      Array(true, true, true),
    )
  }

  it should "preserve supplementary Unicode and the Unicode line separator" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agreeCsv(Array("a\uD83D\uDE00b", "a\u2028b"), Array(true, true))
  }

  it should "quote fields holding a tab delimiter" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agreeCsv(Array("a\tb", "a,b"), Array(true, true), '\t')
  }

  it should "quote fields holding a semicolon delimiter" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agreeCsv(Array("a;b", "a,b"), Array(true, true), ';')
  }

  it should "quote header names needing it" in {
    Class.forName("org.duckdb.DuckDBDriver")
    val headerSchema =
      Vector(ColumnField("a,b", ColumnKind.Utf8), ColumnField("a\"b", ColumnKind.Utf8))
    val dataset = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableStrings("a,b", Array("v1", "v2"), Array(true, true)),
        WideInput.nullableStrings("a\"b", Array("v1", "v2"), Array(true, true)),
      ),
      1,
    )
    val bytes = writeCsv(dataset, ',')
    scarletCsv(bytes, headerSchema, ',') shouldBe List(
      Vector(Cell.Utf8("v1"), Cell.Utf8("v1")),
      Vector(Cell.Utf8("v2"), Cell.Utf8("v2")),
    )
    duckCsv(bytes, ',', 2) shouldBe scarletCsv(bytes, headerSchema, ',').sortBy(_.toString)
  }

  it should "round-trip one row" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agreeCsv(Array("only"), Array(true))
  }

  it should "drop a single-column NULL row, which DuckDB reads as a null row" in {
    val bytes = writeCsv(oneCol("t", Array("ignored"), Array(false)), ',')
    new String(bytes, StandardCharsets.UTF_8) shouldBe "t\n\n"
    scarletCsv(bytes, schema1, ',') shouldBe List.empty[Vector[Cell]]
  }

  "NDJSON" should "keep an empty string apart from a NULL" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agreeNdjson(Array("", "ignored"), Array(true, false))
  }

  it should "preserve commas, quotes, backslashes and line endings" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agreeNdjson(
      Array("a,b", "a\"b", "a\\b", "a\nb", "a\rb", "a\tb"),
      Array(true, true, true, true, true, true),
    )
  }

  it should "preserve every ASCII control character" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agreeNdjson(Array((0 to 31).map(_.toChar).mkString), Array(true))
  }

  it should "preserve DEL, supplementary Unicode and the Unicode line separator" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agreeNdjson(Array("a\u007fb", "a\uD83D\uDE00b", "a\u2028b"), Array(true, true, true))
  }

  "zero rows" should "write nothing in either format" in {
    Class.forName("org.duckdb.DuckDBDriver")
    val csv = writeCsv(oneCol("t", Array.empty[String], Array.empty[Boolean]), ',')
    new String(csv, StandardCharsets.UTF_8) shouldBe ""
    scarletCsv(csv, schema1, ',') shouldBe List.empty[Vector[Cell]]
    val ndjson = writeNdjson(oneCol("t", Array.empty[String], Array.empty[Boolean]))
    new String(ndjson, StandardCharsets.UTF_8) shouldBe ""
    scarletNdjson(ndjson) shouldBe List.empty[Vector[Cell]]
    duckNdjson(ndjson) shouldBe List.empty[Vector[Cell]]
  }
