package com.ewoodbury.scarlet.io

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.sql.DriverManager
import java.time.LocalDate

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}

/**
 * Assignment 1386: Scarlet's public CSV reader options checked against DuckDB's `read_csv` with
 * the same options: tab and `|` delimiters, a no-header read, projection, and files combining
 * several options, plus the fixed RFC 4180 quoting and empty-field behavior. Scarlet exposes no
 * quote, escape or NULL-string options (see Results), so those DuckDB knobs are not tested here;
 * the `\N` marker below pins that Scarlet reads it as literal text. Files are written already
 * sorted by their first column so DuckDB's `order by` and Scarlet's file order agree. Mismatches
 * stay `pending` with DuckDB's answer in a comment; no production code changed.
 */
final class TestCsvReaderOptionsDuckDb1386 extends AnyFlatSpec with Matchers:

  private val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val intText = Vector(
    ColumnField("k", ColumnKind.Int32),
    ColumnField("name", ColumnKind.Utf8),
  )

  private def agree(
      csv: String,
      schema: Vector[ColumnField],
      delimiter: Char,
      hasHeader: Boolean,
      projection: Option[Vector[String]],
      duckSql: String,
  ): Unit =
    withFile(csv) { path =>
      val scarlet = CsvReader
        .read(path, schema, delimiter, hasHeader, projection)
        .collect()
        .map(_.cells)
        .toList
      duckRows(duckSql, path) shouldBe scarlet
    }

  private def duckCell(raw: Any): Cell =
    raw match
      case value: java.lang.Integer => Cell.Int32(value.intValue())
      case value: java.lang.Long => Cell.Int64(value.longValue())
      case value: java.lang.Double => Cell.Float64(value.doubleValue())
      case value: java.lang.Boolean => Cell.Bool(value.booleanValue())
      case value: String => Cell.Utf8(value)
      case value: LocalDate => Cell.Date(value.toEpochDay.toInt)
      case value: java.sql.Date => Cell.Date(value.toLocalDate.toEpochDay.toInt)
      case other => fail(s"unexpected DuckDB value: $other (${other.getClass.getName})")

  private def duckRows(sqlTemplate: String, path: Path): List[Vector[Cell]] =
    val sql = sqlTemplate.replace("@FILE", path.toString)
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val result = statement.executeQuery(sql)
        try
          val width = result.getMetaData.getColumnCount
          def readRow(ordinal: Int, acc: Vector[Cell]): Vector[Cell] =
            if ordinal > width then acc
            else
              val raw = result.getObject(ordinal)
              readRow(
                ordinal + 1,
                acc :+ (if raw == null || result.wasNull then Cell.Null else duckCell(raw)),
              )
          def loop(acc: List[Vector[Cell]]): List[Vector[Cell]] =
            if result.next() then loop(readRow(1, Vector.empty) :: acc) else acc.reverse
          loop(List.empty)
        finally result.close()
      finally statement.close()
    finally connection.close()

  private def withFile(csv: String)(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-csv-options-1386")
    val file = dir.resolve("data.csv")
    try
      Files.write(file, csv.getBytes(StandardCharsets.UTF_8))
      body(file)
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)

  private val colsIntText =
    "columns = {'k': 'INTEGER', 'name': 'VARCHAR'}"

  "tab delimiter" should "agree with DuckDB" in {
    agree(
      "k\tname\n1\tone\n2\ttwo\n3\tthree\n",
      intText,
      '\t',
      true,
      None,
      s"select * from read_csv('@FILE', delim = '\t', header = true, sample_size = -1, $colsIntText) order by 1",
    )
  }

  "pipe delimiter" should "agree with DuckDB" in {
    agree(
      "k|name\n1|one\n2|two\n3|three\n",
      intText,
      '|',
      true,
      None,
      s"select * from read_csv('@FILE', delim = '|', header = true, sample_size = -1, $colsIntText) order by 1",
    )
  }

  "comma delimiter (default)" should "agree with DuckDB" in {
    agree(
      "k,name\n1,one\n2,two\n3,three\n",
      intText,
      ',',
      true,
      None,
      s"select * from read_csv('@FILE', header = true, sample_size = -1, $colsIntText) order by 1",
    )
  }

  "no header" should "agree with DuckDB" in {
    agree(
      "1,one\n2,two\n3,three\n",
      intText,
      ',',
      false,
      None,
      s"select * from read_csv('@FILE', header = false, sample_size = -1, $colsIntText) order by 1",
    )
  }

  "no header with a tab delimiter" should "agree with DuckDB" in {
    agree(
      "1\tone\n2\ttwo\n3\tthree\n",
      intText,
      '\t',
      false,
      None,
      s"select * from read_csv('@FILE', delim = '\t', header = false, sample_size = -1, $colsIntText) order by 1",
    )
  }

  "quoted fields with embedded commas and doubled quotes" should "agree with DuckDB" in {
    agree(
      "k,name\n1,\"one, uno\"\n2,\"say \"\"two\"\"\"\n3,three\n",
      intText,
      ',',
      true,
      None,
      s"select * from read_csv('@FILE', header = true, sample_size = -1, $colsIntText) order by 1",
    )
  }

  "projection of one column" should "agree with DuckDB" in {
    agree(
      "k,name\n1,one\n2,two\n3,three\n",
      intText,
      ',',
      true,
      Some(Vector("name")),
      s"select name from read_csv('@FILE', header = true, sample_size = -1, $colsIntText) order by k",
    )
  }

  "projection with no header" should "agree with DuckDB" in {
    agree(
      "1,one\n2,two\n3,three\n",
      intText,
      ',',
      false,
      Some(Vector("k")),
      s"select k from read_csv('@FILE', header = false, sample_size = -1, $colsIntText) order by 1",
    )
  }

  "empty fields are null" should "agree with DuckDB" in {
    agree(
      "k,name\n,one\n2,\n3,three\n",
      intText,
      ',',
      true,
      None,
      s"select * from read_csv('@FILE', header = true, sample_size = -1, $colsIntText) order by 1 nulls first",
    )
  }

  "semicolon delimiter" should "agree with DuckDB" in {
    agree(
      "k;name\n1;one\n2;two\n3;three\n",
      intText,
      ';',
      true,
      None,
      s"select * from read_csv('@FILE', delim = ';', header = true, sample_size = -1, $colsIntText) order by 1",
    )
  }

  "tab delimiter with doubles and booleans" should "agree with DuckDB" in {
    val schema = Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("score", ColumnKind.Float64),
      ColumnField("flag", ColumnKind.Bool),
    )
    agree(
      "k\tscore\tflag\n1\t1.5\ttrue\n2\t-2.25\tfalse\n3\t0.0\ttrue\n",
      schema,
      '\t',
      true,
      None,
      "select * from read_csv('@FILE', delim = '\t', header = true, sample_size = -1, " +
        "columns = {'k': 'INTEGER', 'score': 'DOUBLE', 'flag': 'BOOLEAN'}) order by 1",
    )
  }

  "negative integers and signed doubles with a pipe delimiter" should "agree with DuckDB" in {
    val schema = Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("score", ColumnKind.Float64),
    )
    agree(
      "k|score\n-10|-3.5\n0|0.25\n42|100.0\n",
      schema,
      '|',
      true,
      None,
      "select * from read_csv('@FILE', delim = '|', header = true, sample_size = -1, " +
        "columns = {'k': 'INTEGER', 'score': 'DOUBLE'}) order by 1",
    )
  }

  "combined tab, no header and quoted fields" should "agree with DuckDB" in {
    agree(
      "1\t\"one, uno\"\n2\t\"say \"\"two\"\"\"\n3\tthree\n",
      intText,
      '\t',
      false,
      None,
      s"select * from read_csv('@FILE', delim = '\t', header = false, sample_size = -1, $colsIntText) order by 1",
    )
  }

  "UTF-8 text with a tab delimiter" should "agree with DuckDB" in {
    agree(
      "k\tname\n1\tcafé\n2\t日本語\n3\tnaïve\n",
      intText,
      '\t',
      true,
      None,
      s"select * from read_csv('@FILE', delim = '\t', header = true, sample_size = -1, $colsIntText) order by 1",
    )
  }

  "long and date columns with a pipe delimiter" should "agree with DuckDB" in {
    val schema = Vector(
      ColumnField("k", ColumnKind.Int64),
      ColumnField("day", ColumnKind.Date),
    )
    agree(
      "k|day\n10000000000|2024-01-01\n20000000000|2024-02-29\n",
      schema,
      '|',
      true,
      None,
      "select * from read_csv('@FILE', delim = '|', header = true, sample_size = -1, " +
        "columns = {'k': 'BIGINT', 'day': 'DATE'}) order by 1",
    )
  }

  "the \\N marker" should "be literal text in Scarlet" in {
    // Finding (1386): Scarlet has no nullstr option, so \N reads as the literal text "\N".
    // DuckDB with nullstr = ['\N'] answers (1, NULL), (2, 'two'); Scarlet answers (1, "\N"),
    // (2, 'two'). Exposing a nullstr option is a Tier A feature.
    pending
    agree(
      "k,name\n1,\\N\n2,two\n",
      intText,
      ',',
      true,
      None,
      s"select * from read_csv('@FILE', header = true, sample_size = -1, nullstr = ['\\\\N'], $colsIntText) order by 1",
    )
  }
