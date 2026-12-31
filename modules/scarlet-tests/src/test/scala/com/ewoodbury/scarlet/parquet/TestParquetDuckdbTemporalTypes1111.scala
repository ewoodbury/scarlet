package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.sql.DriverManager
import java.time.{LocalDate, ZoneOffset}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1111: DuckDB-written Parquet with DATE, TIME and TIMESTAMP columns. `DATE`,
 * `TIMESTAMP_MS`, `TIMESTAMP_US` and `TIMESTAMPTZ` files read back exactly, including pre-1970 and
 * far-future values, NULLs and duplicates; filtered aggregates run through `ParquetReader.source`
 * are compared against DuckDB reading the same file with `read_parquet`. `TIME` and `TIMESTAMP_NS`
 * are refused by name. `TIMESTAMP_NS` refusal is also pinned by `TestParquetEdgeDifferential_710`;
 * here it is pinned through the `source` path with a pre-1970 value and a NULL.
 */
final class TestParquetDuckdbTemporalTypes1111
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private def day(text: String): Int = LocalDate.parse(text).toEpochDay.toInt

  private def duckExecute(sql: String): Unit =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try statement.execute(sql)
      finally statement.close()
    finally connection.close()

  private def writeFile(copySql: String)(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-temporal-1111")
    val file = dir.resolve("data.parquet")
    try
      duckExecute(
        s" COPY ($copySql) TO '${file.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed')",
      )
      body(file)
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)

  private def duckCell(raw: Any): Cell =
    raw match
      case value: java.time.LocalDate => Cell.Date(value.toEpochDay.toInt)
      case value: java.sql.Date => Cell.Date(value.toLocalDate.toEpochDay.toInt)
      case value: java.time.LocalDateTime =>
        Cell.Timestamp(
          value.toEpochSecond(ZoneOffset.UTC) * 1_000_000L + (value.getNano / 1000).toLong,
        )
      case value: java.sql.Timestamp =>
        val dt = value.toLocalDateTime
        Cell.Timestamp(dt.toEpochSecond(ZoneOffset.UTC) * 1_000_000L + (dt.getNano / 1000).toLong)
      case value: java.time.OffsetDateTime =>
        Cell.Timestamp(value.toEpochSecond * 1_000_000L + (value.getNano / 1000).toLong)
      case value: java.lang.Long => Cell.Int64(value.longValue())
      case value: java.lang.Integer => Cell.Int32(value.intValue())
      case other => Cell.Utf8(s"OTHER:${other.getClass.getSimpleName}:$other")

  private def duckRows(sql: String): List[Vector[Cell]] =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val result = statement.executeQuery(sql)
        try
          val meta = result.getMetaData
          val width = meta.getColumnCount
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

  private def scarletRows(
      sql: String,
      path: Path,
      schema: Vector[ColumnField],
  ): List[Vector[Cell]] =
    val source: Dataset[Row] = Dataset.fromSource(ParquetReader.source(path, schema))
    Sql.run(sql, Map("t" -> source)) match
      case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
      case QueryResult.Value(Some(value), _) => List(Vector(Cell.Int64(value)))
      case QueryResult.Value(None, _) => List(Vector(Cell.Null))
      case other => fail(s"expected rows, got $other")

  private def agreeOnFile(
      sql: String,
      schema: Vector[ColumnField],
      copySql: String,
  ): Unit =
    writeFile(copySql) { file =>
      val duckSql = sql.replace(" from t", s" from read_parquet('${file.toString}')")
      scarletRows(sql, file, schema) shouldBe duckRows(duckSql)
    }

  "a DATE file" should "read pre-1970, far-future, NULL and duplicate values" in {
    writeFile(
      "SELECT CAST(d AS DATE) AS d FROM (VALUES ('1969-12-31'), ('1970-01-01'), " +
        "('2024-02-29'), ('2100-01-01'), (NULL), ('2024-02-29')) v(d)",
    ) { file =>
      ParquetReader
        .read(file, Vector(ColumnField("d", ColumnKind.Date)))
        .collect()
        .map(_.cells)
        .toList shouldBe List(
        Vector(Cell.Date(day("1969-12-31"))),
        Vector(Cell.Date(day("1970-01-01"))),
        Vector(Cell.Date(day("2024-02-29"))),
        Vector(Cell.Date(day("2100-01-01"))),
        Vector(Cell.Null),
        Vector(Cell.Date(day("2024-02-29"))),
      )
    }
  }

  "a DATE file" should "filter and aggregate through the source path" in {
    agreeOnFile(
      "select count(*), min(d), max(d) from t where d >= date '1970-01-01'",
      Vector(ColumnField("d", ColumnKind.Date)),
      "SELECT CAST(d AS DATE) AS d FROM (VALUES ('1969-12-31'), ('1970-01-01'), " +
        "('2024-02-29'), ('2100-01-01'), (NULL), ('2024-02-29')) v(d)",
    )
    agreeOnFile(
      "select d, count(*) from t group by d order by d",
      Vector(ColumnField("d", ColumnKind.Date)),
      "SELECT CAST(d AS DATE) AS d FROM (VALUES ('1969-12-31'), ('1970-01-01'), " +
        "('2024-02-29'), ('2100-01-01'), (NULL), ('2024-02-29')) v(d)",
    )
  }

  "a TIMESTAMP_MS file" should "read microsecond values exactly" in {
    agreeOnFile(
      "select t from t order by t",
      Vector(ColumnField("t", ColumnKind.Timestamp)),
      "SELECT CAST(t AS TIMESTAMP_MS) AS t FROM (VALUES ('1969-12-31 23:59:59.999'), " +
        "('1970-01-01 00:00:00'), ('2024-02-29 12:30:45.123'), ('2100-01-01 00:00:00'), (NULL)) v(t)",
    )
    agreeOnFile(
      "select count(*), min(t), max(t) from t where t >= timestamp '1970-01-01 00:00:00'",
      Vector(ColumnField("t", ColumnKind.Timestamp)),
      "SELECT CAST(t AS TIMESTAMP_MS) AS t FROM (VALUES ('1969-12-31 23:59:59.999'), " +
        "('1970-01-01 00:00:00'), ('2024-02-29 12:30:45.123'), ('2100-01-01 00:00:00'), (NULL)) v(t)",
    )
  }

  "a TIMESTAMP_US file" should "read pre-1970 and far-future values exactly" in {
    agreeOnFile(
      "select t from t order by t",
      Vector(ColumnField("t", ColumnKind.Timestamp)),
      "SELECT CAST(t AS TIMESTAMP_US) AS t FROM (VALUES ('1969-12-31 23:59:59.999999'), " +
        "('2024-02-29 12:30:45.123456'), ('2100-01-01 00:00:00.000001'), (NULL)) v(t)",
    )
    agreeOnFile(
      "select count(*), min(t), max(t) from t where t < timestamp '2000-01-01 00:00:00'",
      Vector(ColumnField("t", ColumnKind.Timestamp)),
      "SELECT CAST(t AS TIMESTAMP_US) AS t FROM (VALUES ('1969-12-31 23:59:59.999999'), " +
        "('2024-02-29 12:30:45.123456'), ('2100-01-01 00:00:00.000001'), (NULL)) v(t)",
    )
  }

  "a TIMESTAMPTZ file" should "normalize offsets to UTC microseconds" in {
    agreeOnFile(
      "select t from t order by t",
      Vector(ColumnField("t", ColumnKind.Timestamp)),
      "SELECT CAST(t AS TIMESTAMPTZ) AS t FROM (VALUES ('1969-12-31 23:59:59+00'), " +
        "('2024-02-29 12:30:45+00'), ('2024-02-29 12:30:45-05'), ('2100-01-01 00:00:00+00'), (NULL)) v(t)",
    )
    agreeOnFile(
      "select count(*) from t where t >= timestamp '2024-01-01 00:00:00'",
      Vector(ColumnField("t", ColumnKind.Timestamp)),
      "SELECT CAST(t AS TIMESTAMPTZ) AS t FROM (VALUES ('1969-12-31 23:59:59+00'), " +
        "('2024-02-29 12:30:45+00'), ('2024-02-29 12:30:45-05'), ('2100-01-01 00:00:00+00'), (NULL)) v(t)",
    )
  }

  "a mixed DATE and TIMESTAMP_US file" should "filter on both through the source path" in {
    agreeOnFile(
      "select id, d, ts from t where ts >= timestamp '2024-01-01 00:00:00' and d >= date '2024-01-01' order by id",
      Vector(
        ColumnField("id", ColumnKind.Int32),
        ColumnField("d", ColumnKind.Date),
        ColumnField("ts", ColumnKind.Timestamp),
      ),
      "SELECT CAST(i AS INT) AS id, CAST(d AS DATE) AS d, CAST(ts AS TIMESTAMP_US) AS ts FROM " +
        "(VALUES (1, '1969-12-31', '1969-12-31 12:00:00.000001'), " +
        "(2, '2024-02-29', '2024-02-29 12:30:45.123456'), (3, '2024-01-01', '2024-01-01 00:00:00.000001'), " +
        "(4, '2024-02-29', '2024-02-29 00:00:00.000000')) v(i, d, ts)",
    )
  }

  "a TIME file" should "read micros since midnight, nulls and duplicates" in {
    val micros = (h: Int, m: Int, s: Int, us: Int) =>
      ((h * 3600L + m * 60L + s) * 1_000_000L) + us
    writeFile(
      "SELECT CAST(t AS TIME) AS t FROM (VALUES ('00:00:00'), ('23:59:59'), ('12:30:45.123456'), (NULL), ('00:00:00')) v(t)",
    ) { file =>
      ParquetReader
        .read(file, Vector(ColumnField("t", ColumnKind.Time)))
        .collect()
        .map(_.cells)
        .toList shouldBe List(
        Vector(Cell.Time(micros(0, 0, 0, 0))),
        Vector(Cell.Time(micros(23, 59, 59, 0))),
        Vector(Cell.Time(micros(12, 30, 45, 123456))),
        Vector(Cell.Null),
        Vector(Cell.Time(micros(0, 0, 0, 0))),
      )
    }
  }

  "a TIME file" should "filter and aggregate through the source path" in {
    writeFile(
      "SELECT CAST(t AS TIME) AS t FROM (VALUES ('00:00:00'), ('23:59:59'), ('12:30:45.123456'), (NULL), ('00:00:00')) v(t)",
    ) { file =>
      val source: Dataset[Row] =
        Dataset.fromSource(ParquetReader.source(file, Vector(ColumnField("t", ColumnKind.Time))))
      Sql.run(
        "select count(*), count(t), min(t), max(t) from t where t >= time '12:00:00'",
        Map("t" -> source),
      ) match
        case QueryResult.Rows(rows) =>
          rows.collect().toList.flatMap(_.cells) shouldBe List(
            Cell.Int64(2L),
            Cell.Int64(2L),
            Cell.Time(45_045_123_456L),
            Cell.Time(86_399_000_000L),
          )
        case other => fail(s"expected rows, got $other")
    }
  }

  "Scarlet-written TIME" should "be read by DuckDB and by Scarlet" in {
    val micros = (h: Int, m: Int, s: Int, us: Int) =>
      ((h * 3600L + m * 60L + s) * 1_000_000L) + us
    val first = micros(0, 0, 0, 0)
    val second = micros(1, 2, 3, 500000)
    val third = micros(23, 59, 59, 999999)
    val values = Vector(first, second, third)
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3)),
        WideInput.nullableTimes("t", Array(first, second, third), Array(true, true, true)),
      ),
      1,
    )
    val dir = Files.createTempDirectory("scarlet-parquet-time-write")
    val file = dir.resolve("data.parquet")
    try
      ParquetWriter.write(table, file)
      ParquetReader
        .read(file, Vector(ColumnField("id", ColumnKind.Int32), ColumnField("t", ColumnKind.Time)))
        .collect()
        .map(_.cells)
        .toList shouldBe List(
        Vector(Cell.Int32(1), Cell.Time(first)),
        Vector(Cell.Int32(2), Cell.Time(second)),
        Vector(Cell.Int32(3), Cell.Time(third)),
      )
      duckRows(
        s"SELECT epoch_us(t) AS t FROM read_parquet('${file.toString}') ORDER BY id",
      ) shouldBe values.map(value => Vector(Cell.Int64(value))).toList
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)
  }

  "a TIMESTAMP_NS file" should "be refused by name through the source path" in {
    writeFile(
      "SELECT CAST(t AS TIMESTAMP_NS) AS t FROM (VALUES ('2024-01-01 00:00:00.000000001'), " +
        "('1969-12-31 23:59:59.999999999'), (NULL)) v(t)",
    ) { file =>
      val thrown = intercept[IllegalArgumentException] {
        val source: Dataset[Row] = Dataset.fromSource(
          ParquetReader.source(file, Vector(ColumnField("t", ColumnKind.Timestamp))),
        )
        Sql.run("select t from t", Map("t" -> source)) match
          case QueryResult.Rows(rows) => val _ = rows.collect()
          case other => fail(s"expected rows, got $other")
      }
      thrown.getMessage should include("TIMESTAMP")
    }
  }
