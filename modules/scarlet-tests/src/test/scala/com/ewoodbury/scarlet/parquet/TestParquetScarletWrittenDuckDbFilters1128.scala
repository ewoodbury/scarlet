package com.ewoodbury.scarlet.parquet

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
 * Assignment 1128: Parquet written by Scarlet (every supported kind, `NULL`s in several columns,
 * three row groups) queried from DuckDB with projections, range filters and grouped aggregates.
 * DuckDB's answers are compared against hand-computed expectations for the same source rows, and
 * the file reads back cell for cell through `ParquetReader`.
 */
final class TestParquetScarletWrittenDuckDbFilters1128
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("k", ColumnKind.Int32),
    ColumnField("l", ColumnKind.Int64),
    ColumnField("score", ColumnKind.Float64),
    ColumnField("ratio", ColumnKind.Float32),
    ColumnField("ok", ColumnKind.Bool),
    ColumnField("txt", ColumnKind.Utf8),
    ColumnField("d9", ColumnKind.Decimal(9, 2)),
    ColumnField("day", ColumnKind.Date),
    ColumnField("moment", ColumnKind.Timestamp),
  )

  private val table: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6)),
      WideInput.nullableInts(
        "k",
        Array(10, 20, 30, 999, 50, 60),
        Array(true, true, true, false, true, true),
      ),
      WideInput.longs("l", Array(1000L, 2000L, 3000L, 4000L, 5000L, 6000L)),
      WideInput.nullableDoubles(
        "score",
        Array(1.5, 2.5, 3.5, 0.0, 5.5, 6.5),
        Array(true, true, true, false, true, true),
      ),
      WideInput.floats("ratio", Array(0.5f, 1.5f, 2.5f, 3.5f, 4.5f, 5.5f)),
      WideInput.nullableBools(
        "ok",
        Array(true, false, true, true, false, true),
        Array(true, true, true, true, false, true),
      ),
      WideInput.nullableStrings(
        "txt",
        Array("alpha", "beta", "unused", "delta", "epsilon", "zeta"),
        Array(true, true, false, true, true, true),
      ),
      WideInput.decimals("d9", 9, 2, Array(100L, 200L, 300L, 400L, 500L, 600L)),
      WideInput.dates("day", Array(0, 1, 2, 3, 4, 5)),
      WideInput.timestamps(
        "moment",
        Array(0L, 86400000000L, 172800000000L, 259200000000L, 345600000000L, 432000000000L),
      ),
    ),
    1,
  )

  private val expected: Vector[Vector[Cell]] = Vector(
    Vector(
      Cell.Int32(1),
      Cell.Int32(10),
      Cell.Int64(1000L),
      Cell.Float64(1.5),
      Cell.Float32(0.5f),
      Cell.Bool(true),
      Cell.Utf8("alpha"),
      Cell.Decimal(9, 2, 100L),
      Cell.Date(0),
      Cell.Timestamp(0L),
    ),
    Vector(
      Cell.Int32(2),
      Cell.Int32(20),
      Cell.Int64(2000L),
      Cell.Float64(2.5),
      Cell.Float32(1.5f),
      Cell.Bool(false),
      Cell.Utf8("beta"),
      Cell.Decimal(9, 2, 200L),
      Cell.Date(1),
      Cell.Timestamp(86400000000L),
    ),
    Vector(
      Cell.Int32(3),
      Cell.Int32(30),
      Cell.Int64(3000L),
      Cell.Float64(3.5),
      Cell.Float32(2.5f),
      Cell.Bool(true),
      Cell.Null,
      Cell.Decimal(9, 2, 300L),
      Cell.Date(2),
      Cell.Timestamp(172800000000L),
    ),
    Vector(
      Cell.Int32(4),
      Cell.Null,
      Cell.Int64(4000L),
      Cell.Null,
      Cell.Float32(3.5f),
      Cell.Bool(true),
      Cell.Utf8("delta"),
      Cell.Decimal(9, 2, 400L),
      Cell.Date(3),
      Cell.Timestamp(259200000000L),
    ),
    Vector(
      Cell.Int32(5),
      Cell.Int32(50),
      Cell.Int64(5000L),
      Cell.Float64(5.5),
      Cell.Float32(4.5f),
      Cell.Null,
      Cell.Utf8("epsilon"),
      Cell.Decimal(9, 2, 500L),
      Cell.Date(4),
      Cell.Timestamp(345600000000L),
    ),
    Vector(
      Cell.Int32(6),
      Cell.Int32(60),
      Cell.Int64(6000L),
      Cell.Float64(6.5),
      Cell.Float32(5.5f),
      Cell.Bool(true),
      Cell.Utf8("zeta"),
      Cell.Decimal(9, 2, 600L),
      Cell.Date(5),
      Cell.Timestamp(432000000000L),
    ),
  )

  private def withFile(f: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-1128")
    val file = dir.resolve("data.parquet")
    try
      ParquetWriter.write(table, file, rowGroupRows = 2)
      f(file)
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)

  private def cellsOf(collection: Dataset[Row]): Vector[Vector[Cell]] =
    collection.collect().map(_.cells).toVector

  private def duckQuery(sql: String): Vector[Vector[Option[String]]] =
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
          loop(Vector.empty)
        finally result.close()
      finally statement.close()
    finally connection.close()

  private def strings(rows: String*): Vector[Vector[Option[String]]] =
    rows.toVector.map(row => Vector(Some(row)))

  "a Scarlet-written file" should "read back cell for cell" in {
    withFile { path =>
      cellsOf(ParquetReader.read(path, schema)) shouldBe expected
    }
  }

  it should "split into three row groups in batches" in {
    withFile { path =>
      val iterator = ParquetReader.batches(path, schema)
      try
        val batches = iterator.toList
        batches.size shouldBe 3
        batches.flatMap(batch => cellsOf(Dataset.fromColumns(batch))) shouldBe expected
      finally iterator.close()
    }
  }

  it should "answer a DuckDB projection with a range filter" in {
    withFile { path =>
      duckQuery(
        s"SELECT id, k FROM read_parquet('$path') WHERE k >= 20 ORDER BY id",
      ) shouldBe Vector(
        Vector(Some("2"), Some("20")),
        Vector(Some("3"), Some("30")),
        Vector(Some("5"), Some("50")),
        Vector(Some("6"), Some("60")),
      )
    }
  }

  it should "answer a DuckDB IS NULL filter on two columns" in {
    withFile { path =>
      duckQuery(
        s"SELECT id FROM read_parquet('$path') WHERE score IS NULL OR ok IS NULL ORDER BY id",
      ) shouldBe strings("4", "5")
    }
  }

  it should "answer a DuckDB grouped count over a nullable key" in {
    withFile { path =>
      duckQuery(
        s"SELECT k, count(*) FROM read_parquet('$path') GROUP BY k ORDER BY k NULLS LAST",
      ) shouldBe Vector(
        Vector(Some("10"), Some("1")),
        Vector(Some("20"), Some("1")),
        Vector(Some("30"), Some("1")),
        Vector(Some("50"), Some("1")),
        Vector(Some("60"), Some("1")),
        Vector(None, Some("1")),
      )
    }
  }

  it should "answer a DuckDB decimal and date filter" in {
    withFile { path =>
      duckQuery(
        s"SELECT id, d9, day FROM read_parquet('$path') WHERE d9 >= 3.00 ORDER BY id",
      ) shouldBe Vector(
        Vector(Some("3"), Some("3.00"), Some("1970-01-03")),
        Vector(Some("4"), Some("4.00"), Some("1970-01-04")),
        Vector(Some("5"), Some("5.00"), Some("1970-01-05")),
        Vector(Some("6"), Some("6.00"), Some("1970-01-06")),
      )
    }
  }

  it should "answer a DuckDB aggregate over a string pattern" in {
    withFile { path =>
      duckQuery(s"SELECT sum(l) FROM read_parquet('$path') WHERE txt LIKE 'a%'") shouldBe strings(
        "1000",
      )
    }
  }

  it should "answer a DuckDB float filter" in {
    withFile { path =>
      duckQuery(
        s"SELECT id FROM read_parquet('$path') WHERE score > 3.0 ORDER BY id",
      ) shouldBe strings(
        "3",
        "5",
        "6",
      )
    }
  }
