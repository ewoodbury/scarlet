package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.sql.DriverManager
import java.time.{LocalDate, LocalDateTime, ZoneOffset}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * 710: Parquet fixtures written by DuckDB, read by Scarlet's `ParquetReader` and by DuckDB's
 * `read_parquet`, compared cell for cell. Edge layouts: compression codecs, dictionary and PLAIN
 * pages in different row groups, single-distinct-value and all-null row groups, every mapped
 * physical type, decimals on INT32/INT64/FIXED_LEN_BYTE_ARRAY, row-group filters, projections,
 * LIMIT and aggregates, and refusals for nested schemas and TIMESTAMP(NANOS).
 */
class TestParquetEdgeDifferential_710 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val kinds = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("name", ColumnKind.Utf8),
    ColumnField("score", ColumnKind.Float64),
    ColumnField("active", ColumnKind.Bool),
  )

  private def fixture(path: String, codec: String): String =
    s"""COPY (
       |  SELECT CAST(i AS INT) AS id, ('n' || CAST(i AS VARCHAR)) AS name,
       |         CAST(i AS DOUBLE) * 1.5 AS score, i % 2 = 0 AS active
       |  FROM generate_series(1, 5) t(i)
       |) TO '$path' (FORMAT PARQUET, COMPRESSION '$codec')""".stripMargin

  private def expectedKinds: Vector[Vector[Cell]] =
    (1 to 5).map { i =>
      Vector(Cell.Int32(i), Cell.Utf8(s"n$i"), Cell.Float64(i * 1.5), Cell.Bool(i % 2 == 0))
    }.toVector

  "compression" should "read identically under snappy, zstd, and uncompressed" in {
    List("snappy", "zstd", "uncompressed").foreach { codec =>
      withDuckDb { path =>
        duckExecute(fixture(path.toString, codec))
        cellsOf(ParquetReader.read(path, kinds)) shouldBe expectedKinds
        // DuckDB agrees on the same file, in the same order.
        withQuery(s"SELECT id, name, score, active FROM read_parquet('${path.toString}')") {
          rows =>
            rows shouldBe (1 to 5).map { i =>
              Vector(
                Some(i.toString),
                Some(s"n$i"),
                Some((i * 1.5).toString),
                Some((i % 2 == 0).toString),
              )
            }.toVector
        }
      }
    }
  }

  "row groups" should "mix dictionary and PLAIN pages and still read cell for cell" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (
           |  SELECT CAST(i AS INT) AS id,
           |         CASE WHEN i % 5 = 0 THEN NULL
           |              WHEN i < 2000 THEN 'cat' || CAST(i % 3 AS VARCHAR)
           |              ELSE 'cat' || CAST(i AS VARCHAR) END AS k
           |  FROM range(4000) t(i)
           |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed', ROW_GROUP_SIZE 2000)""".stripMargin,
      )
      withQuery(
        s"""SELECT DISTINCT encodings FROM parquet_metadata('${path.toString}')
           |WHERE path_in_schema = 'k' ORDER BY 1""".stripMargin,
      ) { rows =>
        rows.map(_.headOption.flatten).toSet shouldBe Set(Some("PLAIN"), Some("PLAIN_DICTIONARY"))
      }
      val schema = Vector(ColumnField("id", ColumnKind.Int32), ColumnField("k", ColumnKind.Utf8))
      cellsOf(ParquetReader.read(path, schema)) shouldBe (0 until 4000).map { i =>
        Vector(
          Cell.Int32(i),
          if i % 5 == 0 then Cell.Null
          else if i < 2000 then Cell.Utf8(s"cat${i % 3}")
          else Cell.Utf8(s"cat$i"),
        )
      }.toVector
    }
  }

  "row groups" should "read a single-distinct-value group" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (SELECT CAST(7 AS INT) AS k, CAST(i AS INT) AS id FROM range(200) t(i))
           |TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'snappy', ROW_GROUP_SIZE 100)""".stripMargin,
      )
      val schema = Vector(ColumnField("k", ColumnKind.Int32), ColumnField("id", ColumnKind.Int32))
      cellsOf(ParquetReader.read(path, schema)) shouldBe (0 until 200).map { i =>
        Vector(Cell.Int32(7), Cell.Int32(i))
      }.toVector
    }
  }

  "nulls" should "read an all-null column and an all-null row group" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (
           |  SELECT CAST(i AS INT) AS id,
           |         CAST(CASE WHEN i <= 100 THEN i ELSE NULL END AS INT) AS v
           |  FROM range(1, 201) t(i)
           |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed', ROW_GROUP_SIZE 100)""".stripMargin,
      )
      val schema = Vector(ColumnField("id", ColumnKind.Int32), ColumnField("v", ColumnKind.Int32))
      cellsOf(ParquetReader.read(path, schema)) shouldBe (1 to 200).map { i =>
        Vector(Cell.Int32(i), if i <= 100 then Cell.Int32(i) else Cell.Null)
      }.toVector
    }
  }

  "nulls" should "read a zero-row file as empty" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (SELECT CAST(i AS INT) AS id FROM range(0) t(i))
           |TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'snappy')""".stripMargin,
      )
      cellsOf(ParquetReader.read(path, Vector(ColumnField("id", ColumnKind.Int32)))) shouldBe
        Vector.empty[Vector[Cell]]
    }
  }

  "physical types" should "read int32, int64, float, double, bool, utf8, date, and timestamp" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (SELECT * FROM (VALUES
           |  (1, CAST(100000000000 AS BIGINT), 1.5::FLOAT, 2.5::DOUBLE, true, 'héllo→', DATE '1969-12-31', TIMESTAMP '1969-12-31 23:59:59'),
           |  (2, CAST(-100000000000 AS BIGINT), -0.25::FLOAT, -1.25::DOUBLE, false, '', DATE '1970-01-01', TIMESTAMP '1970-01-01 00:00:00.000001')
           |) t(a, b, c, d, e, f, g, h)) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed')""".stripMargin,
      )
      val schema = Vector(
        ColumnField("a", ColumnKind.Int32),
        ColumnField("b", ColumnKind.Int64),
        ColumnField("c", ColumnKind.Float32),
        ColumnField("d", ColumnKind.Float64),
        ColumnField("e", ColumnKind.Bool),
        ColumnField("f", ColumnKind.Utf8),
        ColumnField("g", ColumnKind.Date),
        ColumnField("h", ColumnKind.Timestamp),
      )
      val day = LocalDate.of(1969, 12, 31).toEpochDay.toInt
      val micros = LocalDateTime
        .of(1969, 12, 31, 23, 59, 59)
        .toInstant(ZoneOffset.UTC)
        .getEpochSecond * 1_000_000L
      cellsOf(ParquetReader.read(path, schema)) shouldBe Vector(
        Vector(
          Cell.Int32(1),
          Cell.Int64(100000000000L),
          Cell.Float32(1.5f),
          Cell.Float64(2.5),
          Cell.Bool(true),
          Cell.Utf8("héllo→"),
          Cell.Date(day),
          Cell.Timestamp(micros),
        ),
        Vector(
          Cell.Int32(2),
          Cell.Int64(-100000000000L),
          Cell.Float32(-0.25f),
          Cell.Float64(-1.25),
          Cell.Bool(false),
          Cell.Utf8(""),
          Cell.Date(0),
          Cell.Timestamp(1L),
        ),
      )
    }
  }

  "decimals" should "read INT32 and INT64 physical types" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (
           |  SELECT (CAST(i % 10 AS DOUBLE) * 0.25)::DECIMAL(9,2) AS d32,
           |         (CAST(i % 10 AS DOUBLE) * 1000000.1111)::DECIMAL(18,4) AS d64
           |  FROM range(10) t(i)
           |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed')""".stripMargin,
      )
      withQuery(
        s"""SELECT d32, d64 FROM read_parquet('${path.toString}') ORDER BY d32, d64""".stripMargin,
      ) { rows =>
        // DuckDB's text rendering preserves the decimal scale; compare numerically.
        rows.map(_.map(_.map(BigDecimal(_)))) shouldBe (0 until 10).map { i =>
          Vector(
            Some(BigDecimal(i) * BigDecimal("0.25")),
            Some(BigDecimal(i) * BigDecimal("1000000.1111")),
          )
        }.toVector
      }
      val schema = Vector(
        ColumnField("d32", ColumnKind.Decimal(9, 2)),
        ColumnField("d64", ColumnKind.Decimal(18, 4)),
      )
      cellsOf(ParquetReader.read(path, schema)) shouldBe (0 until 10).map { i =>
        Vector(
          Cell.Decimal(9, 2, (i.toLong * 25L)),
          Cell.Decimal(18, 4, i.toLong * 10000001111L),
        )
      }.toVector
    }
  }

  "decimals" should "read a 38-digit decimal and refuse a schema that disagrees on precision" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (SELECT (CAST(i AS DOUBLE) * 0.0000000001)::DECIMAL(38,10) AS d128
           |FROM range(3) t(i))
           |TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed')""".stripMargin,
      )
      ParquetReader
        .read(path, Vector(ColumnField("d128", ColumnKind.Decimal(38, 10))))
        .collect()
        .toList
        .map(_.cells) shouldBe List(
        Vector(Cell.Decimal(38, 10, 0L)),
        Vector(Cell.Decimal(38, 10, 1L)),
        Vector(Cell.Decimal(38, 10, 2L)),
      )
      val failure = intercept[IllegalArgumentException](
        ParquetReader.read(path, Vector(ColumnField("d128", ColumnKind.Decimal(18, 10)))),
      )
      failure.getMessage should include("d128")
    }
  }

  "filters and aggregates" should "agree with DuckDB over a multi-row-group file" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (SELECT CAST(i AS INT) AS id, CAST(i % 10 AS INT) AS bucket FROM generate_series(1, 1000) t(i))
           |TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'snappy', ROW_GROUP_SIZE 100)""".stripMargin,
      )
      val schema =
        Vector(ColumnField("id", ColumnKind.Int32), ColumnField("bucket", ColumnKind.Int32))
      // A range above every group's max is skipped by statistics and reads empty.
      cellsOf(
        ParquetReader.read(path, schema, filter = Some(RowGroupFilter.IntRange("id", 1001, 2000))),
      ) shouldBe Vector.empty[Vector[Cell]]
      val tables = Map("t" -> ParquetReader.read(path, schema))
      scarletRows(
        "SELECT count(*) AS n, min(id) AS lo, max(id) AS hi, sum(id) AS total FROM t",
        tables,
      ) shouldBe
        List(Vector(Cell.Int64(1000L), Cell.Int32(1), Cell.Int32(1000), Cell.Int64(500500L)))
      scarletRows(
        "SELECT bucket, count(*) AS n FROM t WHERE id > 990 GROUP BY bucket ORDER BY bucket",
        tables,
      ) shouldBe
        (0 to 9).map(b => Vector(Cell.Int32(b), Cell.Int64(1L))).toList
      scarletRows("SELECT id FROM t WHERE id > 998 ORDER BY id", tables) shouldBe
        List(Vector(Cell.Int32(999)), Vector(Cell.Int32(1000)))
      withQuery(
        s"""SELECT count(*)::BIGINT, min(id)::INT, max(id)::INT, sum(id)::BIGINT
           |FROM read_parquet('${path.toString}')""".stripMargin,
      ) { rows =>
        rows shouldBe Vector(Vector(Some("1000"), Some("1"), Some("1000"), Some("500500")))
      }
    }
  }

  "refusals" should "name the reason for a nested schema" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (SELECT {'x': i} AS s FROM range(3) t(i))
           |TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed')""".stripMargin,
      )
      val failure =
        intercept[IllegalArgumentException](
          ParquetReader.read(path, Vector(ColumnField("s", ColumnKind.Int32))),
        )
      failure.getMessage should include("s")
    }
  }

  "refusals" should "name the reason for TIMESTAMP(NANOS)" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (SELECT CAST('2024-01-01 00:00:00.000000001' AS TIMESTAMP_NS) AS t)
           |TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed')""".stripMargin,
      )
      val failure =
        intercept[IllegalArgumentException](
          ParquetReader.read(path, Vector(ColumnField("t", ColumnKind.Timestamp))),
        )
      failure.getMessage should include("TIMESTAMP")
    }
  }

  private def scarletRows(sql: String, tables: Map[String, Dataset[Row]]): List[Vector[Cell]] =
    Sql.run(sql, tables) match
      case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
      case QueryResult.Value(Some(value), _) => List(Vector(Cell.Int64(value)))
      case QueryResult.Value(None, _) => List(Vector(Cell.Null))
      case other => fail(s"expected rows, got $other")

  private def cellsOf(collection: Dataset[Row]): Vector[Vector[Cell]] =
    collection.collect().map(_.cells).toVector

  private def withDuckDb(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-edge-710")
    val file = dir.resolve("data.parquet")
    try body(file)
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)

  private def duckExecute(sql: String): Unit =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try statement.execute(sql)
      finally statement.close()
    finally connection.close()

  private def withQuery(sql: String)(body: Vector[Vector[Option[String]]] => Unit): Unit =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      val result = statement.executeQuery(sql)
      try
        val columns = result.getMetaData.getColumnCount
        def readRow: Vector[Option[String]] =
          Vector.tabulate(columns)(index => Option(result.getString(index + 1)))
        def loop(acc: Vector[Vector[Option[String]]]): Vector[Vector[Option[String]]] =
          if result.next() then loop(acc :+ readRow) else acc
        body(loop(Vector.empty))
      finally result.close()
      statement.close()
    finally connection.close()

end TestParquetEdgeDifferential_710
