package com.ewoodbury.scarlet.io

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.sql.DriverManager

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Assignment 1193: Scarlet's CSV writer writes a string fixture with delimiters, quotes, CR/LF
 * newlines, leading and trailing spaces, tabs, non-ASCII text, a lone quote, doubled quotes and
 * edge-delimiter values, then DuckDB `read_csv` reads the file back. Every row round-trips except
 * the empty string, which DuckDB's default `nullstr` reads as NULL (the writer writes both empty
 * strings and NULLs as empty fields, so the distinction is lost on DuckDB's side). NULLs, empty
 * strings and the text `NULL` were covered by 1157; delimiters, quotes, newlines and non-ASCII by
 * 1088; reader-side quoting by 983.
 */
final class TestCsvWriterQuotingDuckDb1193
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    Class.forName("org.duckdb.DuckDBDriver")

  private def write(data: Dataset[Row], delimiter: Char): (java.nio.file.Path, String) =
    val dir = Files.createTempDirectory("csv1193")
    val file = dir.resolve("data.csv")
    CsvWriter.write(data, file, delimiter, includeHeader = true)
    val raw = new String(Files.readAllBytes(file), StandardCharsets.UTF_8)
    (file, raw)

  private def duckRead(
      file: java.nio.file.Path,
      columns: String,
      delimiter: String = ",",
  ): List[Vector[Cell]] =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      val rs = statement.executeQuery(
        s"select * from read_csv('${file.toString}', header = true, columns = $columns, delim = '$delimiter') order by 2",
      )
      def loop(): List[Vector[Cell]] =
        if rs.next() then
          val first = rs.getObject(1)
          val row =
            if first == null then Vector(Cell.Null, Cell.Int32(rs.getInt(2)))
            else Vector(Cell.Utf8(rs.getString(1)), Cell.Int32(rs.getInt(2)))
          row :: loop()
        else List.empty
      try loop()
      finally rs.close()
    finally connection.close()

  private val quotingStrings = Vector(
    "a,b",
    "say \"hi\"",
    "line\nbreak",
    "cr\rbreak",
    "crlf\r\nbreak",
    " leading",
    "trailing ",
    " both ",
    "",
    "placeholder",
    "\"",
    "\"\"",
    "tab\there",
    "éclair",
    "multi\nline\nlines",
    ",leading",
    "trailing,",
    "\"quoted\"",
    "  ",
    "a\"b\"c",
    "x\ty",
  )

  private val quotingData: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableStrings(
        "s",
        quotingStrings.toArray,
        Array.tabulate(quotingStrings.size)(index => index != 9),
      ),
      WideInput.ints("i", Array.tabulate(quotingStrings.size)(index => index + 1)),
    ),
    1,
  )

  "the quoting fixture" should "round trip through DuckDB except the empty string, which reads as null" in {
    val (file, _) = write(quotingData, ',')
    try
      val expected = quotingStrings.zipWithIndex.map { case (text, index) =>
        val cell =
          if index == 8 then Cell.Null // empty string: DuckDB's default nullstr reads it as NULL
          else if index == 9 then Cell.Null
          else Cell.Utf8(text)
        Vector(cell, Cell.Int32(index + 1))
      }
      duckRead(file, "{'s':'VARCHAR','i':'INTEGER'}") shouldBe expected
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(file.getParent)
  }

  "the writer" should "quote only fields with a delimiter, quote, CR or LF" in {
    val data = DatasetPlans.ofColumns(
      Vector(
        WideInput.strings("s", Array("a,b", "say \"hi\"", "line\nbreak", " padded ")),
        WideInput.ints("i", Array(1, 2, 3, 4)),
      ),
      1,
    )
    val (file, raw) = write(data, ',')
    try
      raw shouldBe
        "s,i\n\"a,b\",1\n\"say \"\"hi\"\"\",2\n\"line\nbreak\",3\n padded ,4\n"
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(file.getParent)
  }

  "a semicolon-delimited file" should "quote only on the semicolon" in {
    val data = DatasetPlans.ofColumns(
      Vector(
        WideInput.strings("s", Array("a,b", "a;b", "say \"hi\"")),
        WideInput.ints("i", Array(1, 2, 3)),
      ),
      1,
    )
    val (file, _) = write(data, ';')
    try
      duckRead(file, "{'s':'VARCHAR','i':'INTEGER'}", ";") shouldBe List(
        Vector(Cell.Utf8("a,b"), Cell.Int32(1)),
        Vector(Cell.Utf8("a;b"), Cell.Int32(2)),
        Vector(Cell.Utf8("say \"hi\""), Cell.Int32(3)),
      )
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(file.getParent)
  }

  "a typed file" should "round trip ints, decimals, doubles, bools and dates" in {
    val data = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("i", Array(-2147483648, 2147483647, 42)),
        WideInput.decimals("dec", 9, 2, Array(-9999999L, 9999999L, 0L)),
        WideInput.doubles("d", Array(1.5, -0.0, 2.5e300)),
        WideInput.bools("b", Array(true, false, true)),
        WideInput.dates("dt", Array(-719162, 0, 19737)),
      ),
      1,
    )
    val dir = Files.createTempDirectory("csv1193-typed")
    val file = dir.resolve("typed.csv")
    try
      CsvWriter.write(data, file, ',', includeHeader = true)
      val connection = DriverManager.getConnection("jdbc:duckdb:")
      try
        val statement = connection.createStatement()
        val rs = statement.executeQuery(
          s"select i, dec, d, b, dt from read_csv('${file.toString}', header = true, " +
            "columns={'i':'INTEGER','dec':'DECIMAL(9,2)','d':'DOUBLE','b':'BOOLEAN','dt':'DATE'}) " +
            "order by i",
        )
        def loop(): List[Vector[Cell]] =
          if rs.next() then
            Vector(
              Cell.Int32(rs.getInt(1)),
              Cell.Decimal(9, 2, rs.getBigDecimal(2).unscaledValue().longValueExact()),
              Cell.Float64(rs.getDouble(3)),
              Cell.Bool(rs.getBoolean(4)),
              Cell.Date(rs.getDate(5).toLocalDate.toEpochDay.toInt),
            ) :: loop()
          else List.empty
        try
          loop() shouldBe List(
            Vector(
              Cell.Int32(-2147483648),
              Cell.Decimal(9, 2, -9999999L),
              Cell.Float64(1.5),
              Cell.Bool(true),
              Cell.Date(-719162),
            ),
            Vector(
              Cell.Int32(42),
              Cell.Decimal(9, 2, 0L),
              Cell.Float64(2.5e300),
              Cell.Bool(true),
              Cell.Date(19737),
            ),
            Vector(
              Cell.Int32(2147483647),
              Cell.Decimal(9, 2, 9999999L),
              Cell.Float64(-0.0),
              Cell.Bool(false),
              Cell.Date(0),
            ),
          )
        finally rs.close()
      finally connection.close()
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)
  }
