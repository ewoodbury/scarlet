package com.ewoodbury.scarlet.io

import java.nio.file.{Files, Path}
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
 * Assignment 1088: Scarlet's CSV writer round trip of every supported type, read back typed by
 * DuckDB and by Scarlet. The fixture holds integer limits, `-0.0`, very small and very large
 * doubles, strings with delimiters, quotes, a newline, padding and non-ASCII, dates before 1970,
 * timestamps with microsecond fractions, decimals at their limits, booleans and one `NULL` per
 * column. DuckDB reads the file with an explicit column list, so types are checked, not inferred;
 * Scarlet reads the same file back cell for cell.
 */
final class TestCsvWriterDuckDbRoundTripTypes1088
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("big", ColumnKind.Int64),
    ColumnField("d", ColumnKind.Float64),
    ColumnField("f", ColumnKind.Float32),
    ColumnField("s", ColumnKind.Utf8),
    ColumnField("b", ColumnKind.Bool),
    ColumnField("day", ColumnKind.Date),
    ColumnField("ts", ColumnKind.Timestamp),
    ColumnField("dec", ColumnKind.Decimal(9, 2)),
  )

  private val present = (index: Int) => Array.fill(8)(true).updated(index, false)

  private def fixture: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts(
        "id",
        Array(Int.MinValue, Int.MaxValue, 0, -1, 1, 42, -42, 7),
        present(7),
      ),
      WideInput.nullableLongs(
        "big",
        Array(
          Long.MinValue,
          Long.MaxValue,
          0L,
          9007199254740993L,
          -9007199254740993L,
          123456789012345678L,
          -1L,
          2L,
        ),
        present(6),
      ),
      WideInput.nullableDoubles(
        "d",
        Array(-0.0, 0.0, 1e-300, 1.5e300, 2.5, -3.25, 1e15, 9.9),
        present(7),
      ),
      WideInput.nullableFloats(
        "f",
        Array(1.5f, -0.0f, Float.MaxValue, 1e-45f, 0.1f, -2.5f, 0.0f, 1.0f),
        present(3),
      ),
      WideInput.nullableStrings(
        "s",
        Array(
          "a,b",
          "say \"hi\"",
          "line1\nline2",
          "solo",
          "plain",
          "éclair",
          "trailing space ",
          "last",
        ),
        present(7),
      ),
      WideInput.nullableBools(
        "b",
        Array(true, false, true, false, true, false, true, false),
        present(4),
      ),
      WideInput.nullableDates(
        "day",
        Array(19789, -25442, 0, -1, 20000, 365, -365, 12345),
        present(5),
      ),
      WideInput.nullableTimestamps(
        "ts",
        Array(1709807400000000L, -1000000L, 0L, 1L, 1234567890123456L, 999999999999999L,
          -999999999999999L, 42L),
        present(4),
      ),
      WideInput.nullableDecimals(
        "dec",
        9,
        2,
        Array(150L, -250L, 0L, 999999999L, -999999999L, 5L, 100L, -5L),
        present(6),
      ),
    ),
    2,
  )

  private def expectedCells: Vector[Vector[Cell]] =
    Vector(
      Vector(
        Cell.Int32(Int.MinValue),
        Cell.Int64(Long.MinValue),
        Cell.Float64(-0.0),
        Cell.Float32(1.5f),
        Cell.Utf8("a,b"),
        Cell.Bool(true),
        Cell.Date(19789),
        Cell.Timestamp(1709807400000000L),
        Cell.Decimal(9, 2, 150L),
      ),
      Vector(
        Cell.Int32(Int.MaxValue),
        Cell.Int64(Long.MaxValue),
        Cell.Float64(0.0),
        Cell.Float32(-0.0f),
        Cell.Utf8("say \"hi\""),
        Cell.Bool(false),
        Cell.Date(-25442),
        Cell.Timestamp(-1000000L),
        Cell.Decimal(9, 2, -250L),
      ),
      Vector(
        Cell.Int32(0),
        Cell.Int64(0L),
        Cell.Float64(1e-300),
        Cell.Float32(Float.MaxValue),
        Cell.Utf8("line1\nline2"),
        Cell.Bool(true),
        Cell.Date(0),
        Cell.Timestamp(0L),
        Cell.Decimal(9, 2, 0L),
      ),
      Vector(
        Cell.Int32(-1),
        Cell.Int64(9007199254740993L),
        Cell.Float64(1.5e300),
        Cell.Null,
        Cell.Utf8("solo"),
        Cell.Bool(false),
        Cell.Date(-1),
        Cell.Timestamp(1L),
        Cell.Decimal(9, 2, 999999999L),
      ),
      Vector(
        Cell.Int32(1),
        Cell.Int64(-9007199254740993L),
        Cell.Float64(2.5),
        Cell.Float32(0.1f),
        Cell.Utf8("plain"),
        Cell.Null,
        Cell.Date(20000),
        Cell.Null,
        Cell.Decimal(9, 2, -999999999L),
      ),
      Vector(
        Cell.Int32(42),
        Cell.Int64(123456789012345678L),
        Cell.Float64(-3.25),
        Cell.Float32(-2.5f),
        Cell.Utf8("éclair"),
        Cell.Bool(false),
        Cell.Null,
        Cell.Timestamp(999999999999999L),
        Cell.Decimal(9, 2, 5L),
      ),
      Vector(
        Cell.Int32(-42),
        Cell.Null,
        Cell.Float64(1e15),
        Cell.Float32(0.0f),
        Cell.Utf8("trailing space "),
        Cell.Bool(true),
        Cell.Date(-365),
        Cell.Timestamp(-999999999999999L),
        Cell.Null,
      ),
      Vector(
        Cell.Null,
        Cell.Int64(2L),
        Cell.Null,
        Cell.Float32(1.0f),
        Cell.Null,
        Cell.Bool(false),
        Cell.Date(12345),
        Cell.Timestamp(42L),
        Cell.Decimal(9, 2, -5L),
      ),
    )

  "the written file" should "read back cell for cell in Scarlet" in {
    withFile { path =>
      CsvWriter.write(fixture, path)
      CsvReader.read(path, schema).collect().map(_.cells).toVector shouldBe expectedCells
    }
  }

  it should "read back typed in DuckDB" in {
    withFile { path =>
      CsvWriter.write(fixture, path)
      duck(
        s"""SELECT count(*)::BIGINT, sum(id)::BIGINT, min(big)::BIGINT, max(big)::BIGINT,
           |       count(*) FILTER (WHERE d = 0.0)::BIGINT,
           |       count(*) FILTER (WHERE f = 0.0)::BIGINT,
           |       count(s)::BIGINT, count(*) FILTER (WHERE b)::BIGINT,
           |       min(day)::DATE, max(day)::DATE,
           |       sum(dec)::DECIMAL(9,2),
           |       count(*) FILTER (WHERE ts < TIMESTAMP '1970-01-01')::BIGINT,
           |       count(*) FILTER (WHERE ts = TIMESTAMP '2024-03-07 10:30:00')::BIGINT
           |FROM read_csv('$path', header = true, sample_size = -1,
           |  columns = {'id': 'INTEGER', 'big': 'BIGINT', 'd': 'DOUBLE', 'f': 'FLOAT',
           |             's': 'VARCHAR', 'b': 'BOOLEAN', 'day': 'DATE', 'ts': 'TIMESTAMP',
           |             'dec': 'DECIMAL(9, 2)'})""".stripMargin,
      ) shouldBe Vector(
        Vector(
          Some("8"),
          Some("-1"),
          Some(Long.MinValue.toString),
          Some(Long.MaxValue.toString),
          Some("2"),
          Some("2"),
          Some("7"),
          Some("3"),
          Some("1900-05-06"),
          Some("2024-10-04"),
          Some("-1.00"),
          Some("2"),
          Some("1"),
        ),
      )
    }
  }

  it should "keep the quoted strings and nulls in DuckDB" in {
    withFile { path =>
      CsvWriter.write(fixture, path)
      duck(
        s"""SELECT id, s FROM read_csv('$path', header = true, sample_size = -1,
           |  columns = {'id': 'INTEGER', 'big': 'BIGINT', 'd': 'DOUBLE', 'f': 'FLOAT',
           |             's': 'VARCHAR', 'b': 'BOOLEAN', 'day': 'DATE', 'ts': 'TIMESTAMP',
           |             'dec': 'DECIMAL(9, 2)'})
           |ORDER BY id NULLS LAST""".stripMargin,
      ) shouldBe Vector(
        Vector(Some("-2147483648"), Some("a,b")),
        Vector(Some("-42"), Some("trailing space ")),
        Vector(Some("-1"), Some("solo")),
        Vector(Some("0"), Some("line1\nline2")),
        Vector(Some("1"), Some("plain")),
        Vector(Some("42"), Some("éclair")),
        Vector(Some("2147483647"), Some("say \"hi\"")),
        Vector(None, None),
      )
    }
  }

  it should "round trip the small and large doubles in DuckDB" in {
    withFile { path =>
      CsvWriter.write(fixture, path)
      duck(
        s"""SELECT count(*) FILTER (WHERE d > 1e299)::BIGINT,
           |       count(*) FILTER (WHERE d > 0 AND d < 1e-299)::BIGINT,
           |       count(*) FILTER (WHERE d = 2.5)::BIGINT,
           |       count(*) FILTER (WHERE d = -3.25)::BIGINT,
           |       count(*) FILTER (WHERE d = 0.0)::BIGINT,
           |       count(*) FILTER (WHERE d = 1e15)::BIGINT
           |FROM read_csv('$path', header = true, sample_size = -1,
           |  columns = {'id': 'INTEGER', 'big': 'BIGINT', 'd': 'DOUBLE', 'f': 'FLOAT',
           |             's': 'VARCHAR', 'b': 'BOOLEAN', 'day': 'DATE', 'ts': 'TIMESTAMP',
           |             'dec': 'DECIMAL(9, 2)'})""".stripMargin,
      ) shouldBe Vector(Vector(Some("1"), Some("1"), Some("1"), Some("1"), Some("2"), Some("1")))
    }
  }

  // ----- helpers -----

  private def withFile(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-csv-1088")
    val file = dir.resolve("data.csv")
    try body(file)
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)

  private def duck(sql: String): Vector[Vector[Option[String]]] =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      val result = statement.executeQuery(sql)
      val rows =
        try
          val columns = result.getMetaData.getColumnCount
          def readRow: Vector[Option[String]] =
            Vector.tabulate(columns)(index => Option(result.getString(index + 1)))
          def loop(acc: Vector[Vector[Option[String]]]): Vector[Vector[Option[String]]] =
            if result.next() then loop(acc :+ readRow) else acc
          loop(Vector.empty)
        finally result.close()
      statement.close()
      rows
    finally connection.close()
