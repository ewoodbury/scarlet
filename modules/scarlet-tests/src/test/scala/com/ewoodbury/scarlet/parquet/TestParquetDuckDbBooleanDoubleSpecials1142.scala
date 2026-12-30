package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Assignment 1142: DuckDB-written Parquet BOOLEAN columns (all true, all false, mixed, NULLs) and
 * DOUBLE/FLOAT columns holding NaN, +/-Infinity, -0.0 and subnormals, across several row groups.
 * Every file is written by DuckDB's own `COPY ... TO` and read back cell for cell through
 * [[ParquetReader.read]]; the multi-row-group file is also checked through
 * [[ParquetReader.batches]].
 */
class TestParquetDuckDbBooleanDoubleSpecials1142
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val boolSchema: Vector[ColumnField] = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("flag", ColumnKind.Bool),
  )

  "a DuckDB-written all-true BOOLEAN column" should "read back cell for cell" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (
           |  SELECT CAST(i AS INT) AS id, CAST(true AS BOOLEAN) AS flag
           |  FROM generate_series(1, 4) t(i)
           |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed')""".stripMargin,
      )
      cellsOf(ParquetReader.read(path, boolSchema)) shouldBe (1 to 4)
        .map(i => Vector(Cell.Int32(i), Cell.Bool(true)))
        .toVector
    }
  }

  "a DuckDB-written all-false BOOLEAN column" should "read back cell for cell" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (
           |  SELECT CAST(i AS INT) AS id, CAST(false AS BOOLEAN) AS flag
           |  FROM generate_series(1, 4) t(i)
           |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed')""".stripMargin,
      )
      cellsOf(ParquetReader.read(path, boolSchema)) shouldBe (1 to 4)
        .map(i => Vector(Cell.Int32(i), Cell.Bool(false)))
        .toVector
    }
  }

  "a DuckDB-written mixed BOOLEAN column with NULLs" should "read back cell for cell" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (
           |  SELECT CAST(i AS INT) AS id,
           |         CASE WHEN i = 2 THEN NULL WHEN i % 2 = 0 THEN false ELSE true END AS flag
           |  FROM generate_series(1, 5) t(i)
           |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed')""".stripMargin,
      )
      cellsOf(ParquetReader.read(path, boolSchema)) shouldBe Vector(
        Vector(Cell.Int32(1), Cell.Bool(true)),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Bool(true)),
        Vector(Cell.Int32(4), Cell.Bool(false)),
        Vector(Cell.Int32(5), Cell.Bool(true)),
      )
    }
  }

  "a DuckDB-written DOUBLE column" should "read NaN, infinities, -0.0 and subnormals" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (
           |  SELECT * FROM (VALUES
           |    (1, CAST('NaN' AS DOUBLE)), (2, CAST('Infinity' AS DOUBLE)),
           |    (3, CAST('-Infinity' AS DOUBLE)), (4, CAST('-0.0' AS DOUBLE)),
           |    (5, CAST('0.0' AS DOUBLE)), (6, CAST('5e-324' AS DOUBLE)),
           |    (7, CAST('1.5' AS DOUBLE)), (8, CAST(NULL AS DOUBLE))
           |  ) t(id, score)
           |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed')""".stripMargin,
      )
      val schema = Vector(
        ColumnField("id", ColumnKind.Int32),
        ColumnField("score", ColumnKind.Float64),
      )
      checkCells(
        cellsOf(ParquetReader.read(path, schema)),
        Vector(
          Vector(Cell.Int32(1), Cell.Float64(Double.NaN)),
          Vector(Cell.Int32(2), Cell.Float64(Double.PositiveInfinity)),
          Vector(Cell.Int32(3), Cell.Float64(Double.NegativeInfinity)),
          Vector(Cell.Int32(4), Cell.Float64(-0.0)),
          Vector(Cell.Int32(5), Cell.Float64(0.0)),
          Vector(Cell.Int32(6), Cell.Float64(5e-324)),
          Vector(Cell.Int32(7), Cell.Float64(1.5)),
          Vector(Cell.Int32(8), Cell.Null),
        ),
      )
    }
  }

  "a DuckDB-written FLOAT column" should "read NaN, infinities, -0.0 and the smallest subnormal" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (
           |  SELECT * FROM (VALUES
           |    (1, CAST('NaN' AS FLOAT)), (2, CAST('Infinity' AS FLOAT)),
           |    (3, CAST('-Infinity' AS FLOAT)), (4, CAST('-0.0' AS FLOAT)),
           |    (5, CAST('1.4e-45' AS FLOAT)), (6, CAST('0.1' AS FLOAT)),
           |    (7, CAST(NULL AS FLOAT))
           |  ) t(id, score)
           |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed')""".stripMargin,
      )
      val schema = Vector(
        ColumnField("id", ColumnKind.Int32),
        ColumnField("score", ColumnKind.Float32),
      )
      checkCells(
        cellsOf(ParquetReader.read(path, schema)),
        Vector(
          Vector(Cell.Int32(1), Cell.Float32(Float.NaN)),
          Vector(Cell.Int32(2), Cell.Float32(Float.PositiveInfinity)),
          Vector(Cell.Int32(3), Cell.Float32(Float.NegativeInfinity)),
          Vector(Cell.Int32(4), Cell.Float32(-0.0f)),
          Vector(Cell.Int32(5), Cell.Float32(1.4e-45f)),
          Vector(Cell.Int32(6), Cell.Float32(0.1f)),
          Vector(Cell.Int32(7), Cell.Null),
        ),
      )
    }
  }

  "a DuckDB-written multi-row-group file" should "read BOOLEAN and DOUBLE specials per group" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (
           |  SELECT CAST(i AS INT) AS id,
           |         i % 2 = 0 AS flag,
           |         CASE WHEN i = 0 THEN CAST('NaN' AS DOUBLE)
           |              WHEN i = 1 THEN CAST('Infinity' AS DOUBLE)
           |              WHEN i = 2 THEN CAST('-Infinity' AS DOUBLE)
           |              WHEN i = 3 THEN CAST('-0.0' AS DOUBLE)
           |              ELSE CAST(i AS DOUBLE) * 0.25 END AS score
           |  FROM range(6000) t(i)
           |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed', ROW_GROUP_SIZE 2048)""".stripMargin,
      )
      val schema = Vector(
        ColumnField("id", ColumnKind.Int32),
        ColumnField("flag", ColumnKind.Bool),
        ColumnField("score", ColumnKind.Float64),
      )
      val rows = cellsOf(ParquetReader.read(path, schema))
      rows.size shouldBe 6000
      checkCells(
        rows.take(4),
        Vector(
          Vector(Cell.Int32(0), Cell.Bool(true), Cell.Float64(Double.NaN)),
          Vector(Cell.Int32(1), Cell.Bool(false), Cell.Float64(Double.PositiveInfinity)),
          Vector(Cell.Int32(2), Cell.Bool(true), Cell.Float64(Double.NegativeInfinity)),
          Vector(Cell.Int32(3), Cell.Bool(false), Cell.Float64(-0.0)),
        ),
      )
      rows.drop(rows.size - 1) shouldBe Vector(
        Vector(Cell.Int32(5999), Cell.Bool(false), Cell.Float64(5999 * 0.25)),
      )
      val batches = ParquetReader.batches(path, schema)
      try batches.size shouldBe 3
      finally batches.close()
    }
  }

  // ----- helpers (copied from TestParquetInterop; its helpers are private) -----

  private def cellsOf(collection: Dataset[Row]): Vector[Vector[Cell]] =
    collection.collect().map(_.cells).toVector

  /** Cell comparison by raw bits for floats, so NaN matches NaN and -0.0 differs from 0.0. */
  private def checkCells(actual: Vector[Vector[Cell]], expected: Vector[Vector[Cell]]): Unit =
    def same(left: Cell, right: Cell): Boolean = (left, right) match
      case (Cell.Float64(a), Cell.Float64(b)) =>
        java.lang.Double.doubleToRawLongBits(a) == java.lang.Double.doubleToRawLongBits(b)
      case (Cell.Float32(a), Cell.Float32(b)) =>
        java.lang.Float.floatToRawIntBits(a) == java.lang.Float.floatToRawIntBits(b)
      case _ => left == right
    actual.length shouldBe expected.length
    actual
      .zip(expected)
      .forall((left, right) =>
        left.length == right.length && left.zip(right).forall((a, b) => same(a, b)),
      ) shouldBe true

  private def withDuckDb(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-bool-double")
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
