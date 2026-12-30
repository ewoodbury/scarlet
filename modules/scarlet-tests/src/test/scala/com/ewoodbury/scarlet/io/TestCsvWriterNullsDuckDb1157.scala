package com.ewoodbury.scarlet.io

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1157: CSV written by Scarlet from data mixing NULLs, empty strings, whitespace-only
 * strings and the text `NULL`, read back by DuckDB `read_csv`. `CsvWriter` writes a null as the
 * empty field, so an empty string writes the same empty field and reads back as NULL in DuckDB:
 * the two stay distinct only in the source, not in the file. The text `NULL` is written as-is and
 * reads back as text under the default `nullstr`, and quoting round-trips delimiters and quotes.
 *
 * Fixture rows (s, i, d): ('hello', 42, 2024-02-29), (NULL, NULL, NULL), ('', 0, 1970-01-01), ('
 * ', -7, 1969-12-31), ('NULL', 5, 2024-01-15), ('a,b', 100, 2024-01-15), ('say "hi"', 3,
 * 2024-01-15).
 */
final class TestCsvWriterNullsDuckDb1157 extends AnyFlatSpec with Matchers:

  private val data: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableStrings(
        "s",
        Array("hello", "x", "", " ", "NULL", "a,b", "say \"hi\""),
        Array(true, false, true, true, true, true, true),
      ),
      WideInput.nullableInts(
        "i",
        Array(42, 0, 0, -7, 5, 100, 3),
        Array(true, false, true, true, true, true, true),
      ),
      WideInput.nullableDates(
        "d",
        Array(19782, 0, 0, -1, 19737, 19737, 19737),
        Array(true, false, true, true, true, true, true),
      ),
    ),
    1,
  )

  private def withWritten(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-csv-writer-nulls")
    val file = dir.resolve("data.csv")
    try
      CsvWriter.write(data, file)
      body(file)
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)

  private def withQuery(sql: String)(body: Vector[Vector[Option[String]]] => Unit): Unit =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val result = statement.executeQuery(sql)
        try
          val columns = result.getMetaData.getColumnCount
          def readRow: Vector[Option[String]] =
            Vector.tabulate(columns)(index => Option(result.getString(index + 1)))
          def loop(acc: Vector[Vector[Option[String]]]): Vector[Vector[Option[String]]] =
            if result.next() then loop(acc :+ readRow) else acc
          body(loop(Vector.empty))
        finally result.close()
      finally statement.close()
    finally connection.close()

  private def typed(file: Path): String =
    s"select * from read_csv('$file', header=true, " +
      "columns={'s':'VARCHAR','i':'INTEGER','d':'DATE'})"

  "the written file" should "encode nulls and empty strings as empty fields" in {
    withWritten { file =>
      new String(Files.readAllBytes(file), StandardCharsets.UTF_8) shouldBe
        "s,i,d\nhello,42,2024-02-29\n,,\n,0,1970-01-01\n ,-7,1969-12-31\n" +
        "NULL,5,2024-01-15\n\"a,b\",100,2024-01-15\n\"say \"\"hi\"\"\",3,2024-01-15\n"
    }
  }

  "DuckDB reading the file" should "read nulls as null and the text NULL as text" in {
    withWritten { file =>
      withQuery(typed(file)) { rows =>
        rows shouldBe Vector(
          Vector(Some("hello"), Some("42"), Some("2024-02-29")),
          Vector(None, None, None),
          Vector(None, Some("0"), Some("1970-01-01")),
          Vector(Some(" "), Some("-7"), Some("1969-12-31")),
          Vector(Some("NULL"), Some("5"), Some("2024-01-15")),
          Vector(Some("a,b"), Some("100"), Some("2024-01-15")),
          Vector(Some("say \"hi\""), Some("3"), Some("2024-01-15")),
        )
      }
    }
  }

  "DuckDB counting the file" should "count two null strings, one null number and one null date" in {
    withWritten { file =>
      withQuery(
        "select count(*), count(i), count(d), sum(i), count(*) filter (where s is null), " +
          "count(*) filter (where s = 'NULL'), count(*) filter (where s = ' ') from read_csv" +
          s"('$file', header=true, columns={'s':'VARCHAR','i':'INTEGER','d':'DATE'})",
      ) { rows =>
        rows shouldBe Vector(
          Vector(Some("7"), Some("6"), Some("6"), Some("143"), Some("2"), Some("1"), Some("1")),
        )
      }
    }
  }
