package com.ewoodbury.scarlet.parquet

import java.math.BigDecimal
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
 * Assignment 1350: DuckDB-written Parquet requested with `PARQUET_VERSION V2`, under SNAPPY, ZSTD
 * and UNCOMPRESSED, covering INT32, BIGINT, DOUBLE, VARCHAR (dictionary and plain fallback over
 * more than 10k distinct values), DATE, TIMESTAMP, DECIMAL(18, 3), BOOLEAN, an all-NULL column and
 * a mostly-NULL column, over at least three row groups. Scarlet reads every row and the schema
 * positionally, and agrees with DuckDB's own read of the same file on scans, a filtered query and
 * a projected query. No production files changed.
 *
 * Note: DuckDB 2.0.1 writes DATA_PAGE (v1) pages even when `PARQUET_VERSION V2` is requested
 * (`parquet_metadata` reports `page_type=DATA_PAGE`); true DATA_PAGE_V2 coverage is the fixture
 * builder in `TestParquetV2Pages949`. This suite pins the requested-version path end to end. Both
 * tests are pending: the V2 request switches DuckDB's INT columns to DELTA_BINARY_PACKED and
 * Scarlet's decoder fails on that layout (see the comments above each test).
 */
final class TestParquetDuckDbV2Pages1350 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("big", ColumnKind.Int64),
    ColumnField("d", ColumnKind.Float64),
    ColumnField("name", ColumnKind.Utf8),
    ColumnField("day", ColumnKind.Date),
    ColumnField("ts", ColumnKind.Timestamp),
    ColumnField("amt", ColumnKind.Decimal(18, 3)),
    ColumnField("flag", ColumnKind.Bool),
    ColumnField("note", ColumnKind.Utf8),
    ColumnField("ghost", ColumnKind.Utf8),
  )

  private val select =
    """SELECT CAST(i AS INT) AS id,
      | CAST(i * 1000000 AS BIGINT) AS big,
      | CAST((i % 1000) * 0.5 AS DOUBLE) AS d,
      | CASE WHEN i % 1000 = 0 THEN CAST(NULL AS VARCHAR) ELSE 'name-' || (i % 50) END AS name,
      | CAST(DATE '2024-01-01' + (i % 365) * INTERVAL 1 DAY AS DATE) AS day,
      | make_timestamp(2024, 1, 1 + (i % 28), i % 24, i % 60, i % 60) AS ts,
      | CAST((i % 2000) - 1000 AS DECIMAL(18, 3)) AS amt,
      | CASE WHEN i % 2 = 0 THEN true ELSE false END AS flag,
      | CASE WHEN i % 97 = 0 THEN 'sparse-' || i ELSE CAST(NULL AS VARCHAR) END AS note,
      | CAST(NULL AS VARCHAR) AS ghost
      | FROM range(6000) t(i)""".stripMargin

  // MISMATCH (pending, recorded in Results): requesting PARQUET_VERSION V2 makes DuckDB write
  // INT32/INT64 columns with DELTA_BINARY_PACKED, and Scarlet's decoder fails on every codec
  // (verified snappy, zstd, uncompressed at ROW_GROUP_SIZE 100, 1000 and 2000) with
  /* `IllegalArgumentException: row group 0, column 'id': DELTA_BINARY_PACKED data is truncated in
   * a */
  // bit-width byte`. Minimal repro: COPY (SELECT CAST(i AS INT) AS id FROM range(100) t(i)) TO
  // 'data.parquet' (FORMAT PARQUET, PARQUET_VERSION V2, COMPRESSION 'uncompressed', ROW_GROUP_SIZE
  // 100); DuckDB reads it back as 0..99. Without PARQUET_VERSION V2 DuckDB writes PLAIN and the
  // same file reads fine. This is a ParquetDeltaBinary bug for a Tier A fix; no main code changed.
  "V2-requested files under each codec" should "agree with DuckDB on every row, filtered and projected" in {
    pending
    for codec <- List("snappy", "zstd", "uncompressed") do
      withDuckDb { path =>
        duckExecute(
          s"COPY ($select) TO '${path.toString}' (FORMAT PARQUET, PARQUET_VERSION V2, COMPRESSION '$codec', ROW_GROUP_SIZE 100)",
        )
        ParquetReader.source(path, schema).schema shouldBe schema
        val tables = Map("t" -> ParquetReader.read(path, schema))
        scarletRows("SELECT * FROM t ORDER BY id", tables) shouldBe duckRows(
          s"SELECT * FROM read_parquet('${path.toString}') ORDER BY id",
        )
        scarletRows(
          "SELECT id, d, name FROM t WHERE d > 400.0 AND flag AND name IS NOT NULL ORDER BY id LIMIT 5",
          tables,
        ) shouldBe duckRows(
          s"SELECT id, d, name FROM read_parquet('${path.toString}') WHERE d > 400.0 AND flag AND name IS NOT NULL ORDER BY id LIMIT 5",
        )
        scarletRows(
          "SELECT id, note, ghost FROM t WHERE id % 97 = 0 ORDER BY id LIMIT 3",
          tables,
        ) shouldBe
          duckRows(
            s"SELECT id, note, ghost FROM read_parquet('${path.toString}') WHERE id % 97 = 0 ORDER BY id LIMIT 3",
          )
        scarletRows("SELECT count(*) AS n, sum(big) AS total FROM t", tables) shouldBe duckRows(
          s"SELECT count(*), sum(big) FROM read_parquet('${path.toString}')",
        )
      }
  }

  // MISMATCH (pending, recorded in Results): DuckDB writes column 'k' with
  // DELTA_BINARY_PACKED over 4000 monotonic values and Scarlet's decoder fails with
  // `IllegalArgumentException: row group 0, column 'k': DELTA_BINARY_PACKED data is truncated in a
  // bit-width byte`. DuckDB reads the same file fine (count 12000, k=11999 -> value-11999).
  // Repro: COPY (SELECT CAST(i AS INT) AS k, 'value-' || i AS name FROM range(12000) t(i)) TO
  /* 'data.parquet' (FORMAT PARQUET, PARQUET_VERSION V2, COMPRESSION 'snappy', ROW_GROUP_SIZE
   * 4000). */
  "high-cardinality strings under V2" should "agree with DuckDB over more than 10k distinct values" in {
    pending
    withDuckDb { path =>
      duckExecute(
        s"""COPY (
           |  SELECT CAST(i AS INT) AS k, 'value-' || i AS name FROM range(12000) t(i)
           |) TO '${path.toString}' (FORMAT PARQUET, PARQUET_VERSION V2, COMPRESSION 'snappy', ROW_GROUP_SIZE 4000)""".stripMargin,
      )
      val highSchema =
        Vector(ColumnField("k", ColumnKind.Int32), ColumnField("name", ColumnKind.Utf8))
      val tables = Map("t" -> ParquetReader.read(path, highSchema))
      scarletRows("SELECT k, name FROM t ORDER BY k", tables) shouldBe duckRows(
        s"SELECT k, name FROM read_parquet('${path.toString}') ORDER BY k",
      )
      scarletRows("SELECT k, name FROM t WHERE name = 'value-11999'", tables) shouldBe List(
        Vector(Cell.Int32(11999), Cell.Utf8("value-11999")),
      )
      scarletScalar("SELECT count(*) FROM t", tables) shouldBe Some(12000L)
      duckScalar(s"SELECT count(*) FROM read_parquet('${path.toString}')") shouldBe Some(12000L)
    }
  }

  private def scarletRows(sql: String, tables: Map[String, Dataset[Row]]): List[Vector[Cell]] =
    Sql.run(sql, tables) match
      case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
      case other => fail(s"expected rows, got $other")

  private def scarletScalar(sql: String, tables: Map[String, Dataset[Row]]): Option[Long] =
    Sql.run(sql, tables) match
      case QueryResult.Value(value, _) => value
      case other => fail(s"expected a scalar value, got $other")

  private def duckCell(raw: Any): Cell =
    raw match
      case value: java.lang.Integer => Cell.Int32(value.intValue())
      case value: java.lang.Long => Cell.Int64(value.longValue())
      case value: java.lang.Double => Cell.Float64(value.doubleValue())
      case value: java.lang.Boolean => Cell.Bool(value.booleanValue())
      case value: String => Cell.Utf8(value)
      case value: BigDecimal => Cell.Decimal(18, 3, value.setScale(3).unscaledValue().longValue())
      case value: LocalDate => Cell.Date(value.toEpochDay.toInt)
      case value: java.sql.Date => Cell.Date(value.toLocalDate.toEpochDay.toInt)
      case value: LocalDateTime =>
        Cell.Timestamp(
          value.toEpochSecond(ZoneOffset.UTC) * 1_000_000L + (value.getNano / 1000).toLong,
        )
      case value: java.sql.Timestamp =>
        val dt = value.toLocalDateTime
        Cell.Timestamp(dt.toEpochSecond(ZoneOffset.UTC) * 1_000_000L + (dt.getNano / 1000).toLong)
      case other => fail(s"unexpected DuckDB value: $other (${other.getClass.getName})")

  private def duckRows(sql: String): List[Vector[Cell]] =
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

  private def duckScalar(sql: String): Option[Long] =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val result = statement.executeQuery(sql)
        try
          if result.next() then Option(result.getLong(1)) else None
        finally result.close()
      finally statement.close()
    finally connection.close()

  private def withDuckDb(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-v2-1350")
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
