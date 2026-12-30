package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.sql.DriverManager
import java.time.{LocalDate, LocalDateTime, ZoneOffset}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * The interop surface, both directions, against DuckDB's own Parquet writer and reader: a DuckDB
 * `COPY ... TO` fixture reads back cell for cell through every mapped kind and decimal precision,
 * DuckDB-written DATE and TIMESTAMP columns read back as days and micros, and Scarlet-written ones
 * read through `read_parquet` with their nulls intact; an unsupported compressed DuckDB fixture is
 * refused by codec name; and the row-group filter works on DuckDB-written statistics.
 */
class TestParquetInterop extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  "a DuckDB-written file" should "read back cell for cell through every mapped kind" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (
           |  SELECT CAST(i AS INT) AS id,
           |         ('n' || CAST(i AS VARCHAR)) AS name,
           |         CAST(i AS DOUBLE) * 1.5 AS score,
           |         i % 2 = 0 AS active
           |  FROM generate_series(1, 5) t(i)
           |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed')""".stripMargin,
      )
      val schema = Vector(
        ColumnField("id", ColumnKind.Int32),
        ColumnField("name", ColumnKind.Utf8),
        ColumnField("score", ColumnKind.Float64),
        ColumnField("active", ColumnKind.Bool),
      )
      cellsOf(ParquetReader.read(path, schema)) shouldBe (1 to 5).map { i =>
        Vector(
          Cell.Int32(i),
          Cell.Utf8(s"n$i"),
          Cell.Float64(i * 1.5),
          Cell.Bool(i % 2 == 0),
        )
      }.toVector
    }
  }

  it should "round-trip nulls, big integers, and both decimal precisions" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (
           |  SELECT CAST(i AS INT) AS id,
           |         CASE WHEN i % 2 = 0 THEN NULL ELSE ('n' || CAST(i AS VARCHAR)) END AS name,
           |         CAST(i AS BIGINT) * CAST(1000000000 AS BIGINT) AS big,
           |         (CAST(i AS DOUBLE) * 1.11)::DECIMAL(9,2) AS small,
           |         (CAST(i AS DOUBLE) * 1000000.1111)::DECIMAL(18,4) AS large
           |  FROM generate_series(1, 4) t(i)
           |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed')""".stripMargin,
      )
      val schema = Vector(
        ColumnField("id", ColumnKind.Int32),
        ColumnField("name", ColumnKind.Utf8),
        ColumnField("big", ColumnKind.Int64),
        ColumnField("small", ColumnKind.Decimal(9, 2)),
        ColumnField("large", ColumnKind.Decimal(18, 4)),
      )
      cellsOf(ParquetReader.read(path, schema)) shouldBe (1 to 4).map { i =>
        Vector(
          Cell.Int32(i),
          if i % 2 == 0 then Cell.Null else Cell.Utf8(s"n$i"),
          Cell.Int64(i.toLong * 1000000000L),
          // 1.11 and 1000000.1111 scaled by their decimal places: exact integers.
          Cell.Decimal(9, 2, (i * 111).toLong),
          Cell.Decimal(18, 4, i.toLong * 10000001111L),
        )
      }.toVector
    }
  }

  it should "read a DuckDB-written DATE column, nulls and pre-1970 included" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (
           |  SELECT * FROM (VALUES
           |    (CAST(NULL AS DATE)), (DATE '1900-05-07'), (DATE '1900-05-08'),
           |    (CAST(NULL AS DATE)), (DATE '1900-05-10'), (DATE '1900-05-11')
           |  ) t(day)
           |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed')""".stripMargin,
      )
      val base = LocalDate.of(1900, 5, 6).toEpochDay.toInt
      cellsOf(ParquetReader.read(path, Vector(ColumnField("day", ColumnKind.Date)))) shouldBe
        (0 to 5).map { i =>
          Vector(if i % 3 == 0 then Cell.Null else Cell.Date(base + i))
        }.toVector
    }
  }

  it should "read a DuckDB-written TIMESTAMP column, nulls and a fraction included" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (
           |  SELECT CASE WHEN i % 3 = 0 THEN NULL
           |              WHEN i = 1 THEN TIMESTAMP '2024-03-07 10:30:01.123456'
           |              ELSE TIMESTAMP '2024-03-07 10:30:00' + (i * INTERVAL '1 SECOND')
           |  END AS moment
           |  FROM range(6) t(i)
           |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed')""".stripMargin,
      )
      val base = LocalDateTime.of(2024, 3, 7, 10, 30).toInstant(ZoneOffset.UTC).getEpochSecond
      cellsOf(
        ParquetReader.read(path, Vector(ColumnField("moment", ColumnKind.Timestamp))),
      ) shouldBe
        (0 to 5).map { i =>
          val micros =
            if i == 1 then (base + 1) * 1_000_000L + 123456L else (base + i) * 1_000_000L
          Vector(if i % 3 == 0 then Cell.Null else Cell.Timestamp(micros))
        }.toVector
    }
  }

  it should "write DATE and TIMESTAMP columns DuckDB reads back" in {
    val data = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableDates("day", Array(19789, 0, 0), Array(true, false, true)),
        WideInput.nullableTimestamps(
          "moment",
          Array(1709807400_000000L, -1_000_000L, 0L),
          Array(true, true, false),
        ),
      ),
      1,
    )
    withDuckDb { path =>
      ParquetWriter.write(data, path)
      withQuery(
        s"""SELECT day, moment FROM read_parquet('${path.toString}')""".stripMargin,
      ) { rows =>
        // DuckDB renders the microsecond-precision timestamps it reads back with a `.0` tail.
        rows shouldBe Vector(
          Vector(Some("2024-03-07"), Some("2024-03-07 10:30:00.0")),
          Vector(None, Some("1969-12-31 23:59:59.0")),
          Vector(Some("1970-01-01"), None),
        )
      }
    }
  }

  it should "read a GZIP-compressed file" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (SELECT 1 AS id) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'gzip')""".stripMargin,
      )
      cellsOf(
        ParquetReader.read(path, Vector(ColumnField("id", ColumnKind.Int32))),
      ) shouldBe Vector(Vector(Cell.Int32(1)))
    }
  }

  it should "refuse an LZ4-compressed file by codec name" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (SELECT 1 AS id) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'lz4')""".stripMargin,
      )
      val failure = intercept[IllegalArgumentException](
        ParquetReader.read(path, Vector(ColumnField("id", ColumnKind.Int32))),
      )
      failure.getMessage should include("compression codec")
      failure.getMessage should include("LZ4")
      failure.getMessage should include("not supported")
    }
  }

  it should "answer a row-group filter from its statistics" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (SELECT CAST(i AS INT) AS id FROM generate_series(1, 50) t(i))
           |TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed')""".stripMargin,
      )
      val schema = Vector(ColumnField("id", ColumnKind.Int32))
      // DuckDB writes one row group for a small fixture; a range inside it keeps the group.
      cellsOf(
        ParquetReader.read(path, schema, filter = Some(RowGroupFilter.IntRange("id", 10, 20))),
      ) shouldBe
        (1 to 50).map(i => Vector(Cell.Int32(i))).toVector
      // A range entirely above the group's max skips it, and the read is empty.
      cellsOf(
        ParquetReader.read(path, schema, filter = Some(RowGroupFilter.IntRange("id", 51, 60))),
      ) shouldBe
        Vector.empty[Vector[Cell]]
    }
  }

  "a Scarlet-written file" should "read through DuckDB with nulls intact" in {
    val data = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("id", Array(1, 2, 3, 4), Array(true, false, true, true)),
        WideInput.nullableStrings(
          "name",
          Array("ada", "bob", "ca\"ry", ""),
          Array(true, true, false, true),
        ),
        WideInput
          .nullableDoubles("score", Array(1.5, 2.5, 3.5, 4.5), Array(true, true, true, false)),
        WideInput
          .nullableBools("active", Array(true, false, true, false), Array(true, true, true, true)),
        WideInput.nullableDecimals(
          "small",
          9,
          2,
          Array(150L, -250L, 300L, -450L),
          Array(true, true, true, true),
        ),
        WideInput.nullableDecimals(
          "large",
          18,
          4,
          Array(1500000L, -2500000L, 3000000L, -4500000L),
          Array(true, true, true, true),
        ),
      ),
      1,
    )
    withDuckDb { path =>
      ParquetWriter.write(data, path)
      withQuery(
        s"""SELECT id, name, score, active, small, large FROM read_parquet('${path.toString}')
           |ORDER BY id""".stripMargin,
      ) { rows =>
        // ORDER BY id puts the null id (fixture row 2) last; row 4's score is null in the fixture.
        rows shouldBe Vector(
          Vector(
            Some("1"),
            Some("ada"),
            Some("1.5"),
            Some("true"),
            Some("1.50"),
            Some("150.0000"),
          ),
          Vector(Some("3"), None, Some("3.5"), Some("true"), Some("3.00"), Some("300.0000")),
          Vector(Some("4"), Some(""), None, Some("false"), Some("-4.50"), Some("-450.0000")),
          Vector(None, Some("bob"), Some("2.5"), Some("false"), Some("-2.50"), Some("-250.0000")),
        )
      }
    }
  }

  it should "write files DuckDB counts and aggregates correctly across row groups" in {
    val ids = (1 to 250).toArray
    val data = DatasetPlans.ofColumns(Vector(WideInput.ints("id", ids)), 1)
    withDuckDb { path =>
      ParquetWriter.write(data, path, rowGroupRows = 100)
      withQuery(
        s"""SELECT count(*)::BIGINT AS n, min(id)::INT AS lo, max(id)::INT AS hi,
           |      sum(id)::BIGINT AS total
           |FROM read_parquet('${path.toString}')""".stripMargin,
      ) { rows =>
        rows shouldBe Vector(Vector(Some("250"), Some("1"), Some("250"), Some("31375")))
      }
    }
  }

  it should "read DuckDB dictionary-encoded pages, including nulls and negative values" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (
           |  SELECT (i % 7)::INTEGER AS k,
           |         CASE WHEN i % 5 = 0 THEN NULL ELSE ('cat' || CAST(i % 3 AS VARCHAR)) END AS s,
           |         CASE WHEN i < 10000 THEN -1000 - (i % 7) ELSE 5000 + (i % 7) END::BIGINT AS b,
           |         CASE WHEN i % 9 = 0 THEN NULL
           |              ELSE (CAST(i % 4 AS DOUBLE))::DECIMAL(18,4) END AS d
           |  FROM range(20000) t(i)
           |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed')""".stripMargin,
      )
      withQuery(
        s"""SELECT DISTINCT encodings FROM parquet_metadata('${path.toString}')
           |WHERE path_in_schema IN ('k', 's', 'b', 'd')""".stripMargin,
      )(rows => rows shouldBe Vector(Vector(Some("PLAIN_DICTIONARY"))))
      val schema = Vector(
        ColumnField("k", ColumnKind.Int32),
        ColumnField("s", ColumnKind.Utf8),
        ColumnField("b", ColumnKind.Int64),
        ColumnField("d", ColumnKind.Decimal(18, 4)),
      )
      val cells = cellsOf(ParquetReader.read(path, schema))
      cells.length shouldBe 20000
      cells.zipWithIndex.foreach { (row, i) =>
        val b = if i < 10000 then -1000 - (i % 7) else 5000 + (i % 7)
        row shouldBe Vector(
          Cell.Int32(i % 7),
          if i % 5 == 0 then Cell.Null else Cell.Utf8(s"cat${i % 3}"),
          Cell.Int64(b.toLong),
          if i % 9 == 0 then Cell.Null else Cell.Decimal(18, 4, (i % 4).toLong * 10000L),
        )
      }
    }
  }

  it should "read a DuckDB-written dictionary decimal with nulls and a negative value" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (
           |  SELECT CASE WHEN i % 5 = 0 THEN NULL
           |              ELSE ((-100 + i % 7)::DOUBLE)::DECIMAL(9,2) END AS d
           |  FROM range(500) t(i)
           |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed')""".stripMargin,
      )
      withQuery(
        s"""SELECT DISTINCT encodings FROM parquet_metadata('${path.toString}')
           |WHERE path_in_schema IN ('d')""".stripMargin,
      )(rows => rows shouldBe Vector(Vector(Some("PLAIN_DICTIONARY"))))
      val cells =
        cellsOf(ParquetReader.read(path, Vector(ColumnField("d", ColumnKind.Decimal(9, 2)))))
      cells.length shouldBe 500
      cells.zipWithIndex.foreach { (row, i) =>
        row shouldBe Vector(
          if i % 5 == 0 then Cell.Null
          else Cell.Decimal(9, 2, (-100 + i % 7).toLong * 100L),
        )
      }
    }
  }

  // ----- helpers -----

  private def cellsOf(collection: Dataset[Row]): Vector[Vector[Cell]] =
    collection.collect().map(_.cells).toVector

  private def withDuckDb(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-interop")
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

end TestParquetInterop
