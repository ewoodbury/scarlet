package com.ewoodbury.scarlet.execution

import java.sql.Types
import java.time.{LocalDate, LocalDateTime}

import externaluser.JdbcTestSupport
import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.io.Jdbc
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1058: JDBC column type mapping for booleans, small ints, dates and timestamps. Every
 * query runs through SQL over a JDBC `ResultSet` stub (BOOLEAN, SMALLINT, INTEGER, BIGINT, DOUBLE,
 * VARCHAR, DATE, TIMESTAMP with NULLs), on the optimize-on, optimize-off, and row paths — each
 * with a fresh stub, since a JDBC source is scanned once — against the DuckDB oracle over a
 * WideInput twin of the same rows. Unmapped SQL types are refused by name when the source is
 * built. Filtering directly on a boolean column is refused by name, as in the other suites; those
 * pins record DuckDB's expected rows.
 */
final class TestJdbcReaderTypeMapping1058 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def col(name: String, sqlType: Int, typeName: String): JdbcTestSupport.Column =
    new JdbcTestSupport.Column(name, sqlType, typeName)

  private val columns: Array[JdbcTestSupport.Column] = Array(
    col("flag", Types.BOOLEAN, "BOOLEAN"),
    col("small", Types.SMALLINT, "SMALLINT"),
    col("i", Types.INTEGER, "INTEGER"),
    col("big", Types.BIGINT, "BIGINT"),
    col("dbl", Types.DOUBLE, "DOUBLE"),
    col("name", Types.VARCHAR, "VARCHAR"),
    col("day", Types.DATE, "DATE"),
    col("ts", Types.TIMESTAMP, "TIMESTAMP"),
  )

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private val rows: Array[Array[AnyRef]] = Array(
    Array[AnyRef](
      Boolean.box(true),
      Integer.valueOf(10),
      Integer.valueOf(100),
      java.lang.Long.valueOf(10_000L),
      java.lang.Double.valueOf(1.5d),
      "alpha",
      LocalDate.of(2024, 2, 29),
      java.sql.Timestamp.valueOf(LocalDateTime.of(2024, 2, 29, 12, 0, 0)),
    ),
    Array[AnyRef](
      Boolean.box(false),
      Integer.valueOf(20),
      Integer.valueOf(200),
      java.lang.Long.valueOf(20_000L),
      java.lang.Double.valueOf(2.5d),
      "beta",
      LocalDate.of(2023, 1, 15),
      java.sql.Timestamp.valueOf(LocalDateTime.of(2023, 1, 15, 8, 30, 0)),
    ),
    Array[AnyRef](
      null,
      Integer.valueOf(30),
      null,
      java.lang.Long.valueOf(30_000L),
      java.lang.Double.valueOf(3.5d),
      "gamma",
      LocalDate.of(2024, 1, 1),
      java.sql.Timestamp.valueOf(LocalDateTime.of(2024, 1, 1, 0, 0, 0)),
    ),
    Array[AnyRef](
      Boolean.box(true),
      null,
      Integer.valueOf(400),
      null,
      null,
      null,
      null,
      null,
    ),
  )

  private def jdbcTables(rsRows: Array[Array[AnyRef]]): Map[String, Dataset[Row]] =
    Map(
      "t" -> Dataset.fromSource(Jdbc.source(new JdbcTestSupport.Stub(columns, rsRows).resultSet())),
    )

  private def duckTables(rsRows: Array[Array[AnyRef]]): Map[String, Dataset[Row]] =
    if rsRows.isEmpty then
      Map(
        "t" -> DatasetPlans.ofColumns(
          Vector(
            WideInput.nullableBools("flag", Array.emptyBooleanArray, Array.emptyBooleanArray),
            WideInput.nullableInts("small", Array.emptyIntArray, Array.emptyBooleanArray),
            WideInput.nullableInts("i", Array.emptyIntArray, Array.emptyBooleanArray),
            WideInput.nullableLongs("big", Array.emptyLongArray, Array.emptyBooleanArray),
            WideInput.nullableDoubles("dbl", Array.emptyDoubleArray, Array.emptyBooleanArray),
            WideInput.nullableStrings("name", Array.empty[String], Array.emptyBooleanArray),
            WideInput.nullableDates("day", Array.emptyIntArray, Array.emptyBooleanArray),
            WideInput.nullableTimestamps("ts", Array.emptyLongArray, Array.emptyBooleanArray),
          ),
          2,
        ),
      )
    else
      Map(
        "t" -> DatasetPlans.ofColumns(
          Vector(
            WideInput.nullableBools(
              "flag",
              Array(true, false, true, true),
              Array(true, true, false, true),
            ),
            WideInput.nullableInts("small", Array(10, 20, 30, 0), Array(true, true, true, false)),
            WideInput.nullableInts("i", Array(100, 200, 0, 400), Array(true, true, false, true)),
            WideInput.nullableLongs(
              "big",
              Array(10_000L, 20_000L, 30_000L, 0L),
              Array(true, true, true, false),
            ),
            WideInput
              .nullableDoubles("dbl", Array(1.5, 2.5, 3.5, 0.0), Array(true, true, true, false)),
            WideInput.nullableStrings(
              "name",
              Array("alpha", "beta", "gamma", ""),
              Array(true, true, true, false),
            ),
            WideInput
              .nullableDates("day", Array(19782, 19372, 19723, 0), Array(true, true, true, false)),
            WideInput.nullableTimestamps(
              "ts",
              Array(1709208000000000L, 1673771400000000L, 1704067200000000L, 0L),
              Array(true, true, true, false),
            ),
          ),
          2,
        ),
      )

  private def runJdbc(
      sql: String,
      rsRows: Array[Array[AnyRef]],
      optimize: Boolean,
      columnar: Boolean,
  ): List[Vector[Cell]] =
    val saved = EngineConfig.get
    EngineConfig.set(EngineConfig.get.copy(optimize = optimize, columnarExecution = columnar))
    try
      Sql.run(sql, jdbcTables(rsRows)) match
        case QueryResult.Rows(result) => result.collect().toList.map(_.cells)
        case QueryResult.Value(_, _) => fail("expected rows")
    finally EngineConfig.set(saved)

  private def agreeJdbc(sql: String, expected: List[Vector[Cell]]): Unit =
    agreeJdbc(sql, expected, rows)

  private def agreeJdbc(
      sql: String,
      expected: List[Vector[Cell]],
      rsRows: Array[Array[AnyRef]],
  ): Unit =
    runJdbc(sql, rsRows, optimize = true, columnar = true) shouldBe expected
    runJdbc(sql, rsRows, optimize = false, columnar = true) shouldBe expected
    runJdbc(sql, rsRows, optimize = true, columnar = false) shouldBe expected
    val duckExpected = expected.map(_.map {
      case Cell.Date(days) => Cell.Int32(days)
      case other => other
    })
    sameRows(
      duckExpected,
      DuckConformance.query(sql, duckTables(rsRows), Set("day")),
    ) shouldBe true

  private def runJdbcValue(
      sql: String,
      optimize: Boolean,
      columnar: Boolean,
  ): Option[Long] =
    val saved = EngineConfig.get
    EngineConfig.set(EngineConfig.get.copy(optimize = optimize, columnarExecution = columnar))
    try
      Sql.run(sql, jdbcTables(rows)) match
        case QueryResult.Value(result, _) => result
        case QueryResult.Rows(_) => fail("expected a scalar value")
    finally EngineConfig.set(saved)

  private def agreeJdbcScalar(sql: String, expected: Long): Unit =
    runJdbcValue(sql, optimize = true, columnar = true) shouldBe Some(expected)
    runJdbcValue(sql, optimize = false, columnar = true) shouldBe Some(expected)
    runJdbcValue(sql, optimize = true, columnar = false) shouldBe Some(expected)
    sameRows(
      List(Vector(Cell.Int64(expected))),
      DuckConformance.query(sql, duckTables(rows), Set("day")),
    ) shouldBe true

  "select * over a JDBC table" should "map every type, including a leap-day date" in {
    agreeJdbc(
      "select * from t order by i",
      List(
        Vector(
          Cell.Bool(true),
          Cell.Int32(10),
          Cell.Int32(100),
          Cell.Int64(10_000),
          Cell.Float64(1.5),
          Cell.Utf8("alpha"),
          Cell.Date(19782),
          Cell.Timestamp(1709208000000000L),
        ),
        Vector(
          Cell.Bool(false),
          Cell.Int32(20),
          Cell.Int32(200),
          Cell.Int64(20_000),
          Cell.Float64(2.5),
          Cell.Utf8("beta"),
          Cell.Date(19372),
          Cell.Timestamp(1673771400000000L),
        ),
        Vector(
          Cell.Bool(true),
          Cell.Null,
          Cell.Int32(400),
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
        ),
        Vector(
          Cell.Null,
          Cell.Int32(30),
          Cell.Null,
          Cell.Int64(30_000),
          Cell.Float64(3.5),
          Cell.Utf8("gamma"),
          Cell.Date(19723),
          Cell.Timestamp(1704067200000000L),
        ),
      ),
    )
  }

  "SMALLINT" should "sum to a Long" in {
    agreeJdbcScalar("select sum(small) from t", 60)
  }

  "SMALLINT" should "group by key, keeping the NULL group" in {
    agreeJdbc(
      "select small, count(*) from t group by small order by small",
      List(
        Vector(Cell.Int32(10), Cell.Int64(1)),
        Vector(Cell.Int32(20), Cell.Int64(1)),
        Vector(Cell.Int32(30), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
    )
  }

  "SMALLINT" should "filter by value" in {
    agreeJdbc(
      "select small from t where small >= 20 order by small",
      List(Vector(Cell.Int32(20)), Vector(Cell.Int32(30))),
    )
  }

  "SMALLINT" should "average" in {
    agreeJdbc("select avg(small) from t", List(Vector(Cell.Float64(20.0))))
  }

  "INTEGER" should "sum to a Long" in {
    agreeJdbcScalar("select sum(i) from t", 700)
  }

  "BIGINT" should "sum to a Long" in {
    agreeJdbcScalar("select sum(big) from t", 60_000)
  }

  "BIGINT" should "count only present values" in {
    agreeJdbcScalar("select count(big) from t", 3)
  }

  "DOUBLE" should "average" in {
    agreeJdbc("select avg(dbl) from t", List(Vector(Cell.Float64(2.5))))
  }

  "DOUBLE" should "order with the NULL row last" in {
    agreeJdbc(
      "select name, dbl from t order by dbl",
      List(
        Vector(Cell.Utf8("alpha"), Cell.Float64(1.5)),
        Vector(Cell.Utf8("beta"), Cell.Float64(2.5)),
        Vector(Cell.Utf8("gamma"), Cell.Float64(3.5)),
        Vector(Cell.Null, Cell.Null),
      ),
    )
  }

  "DATE" should "filter by a date literal" in {
    agreeJdbc(
      "select i from t where day >= date '2024-01-01' order by i",
      List(Vector(Cell.Int32(100)), Vector(Cell.Null)),
    )
  }

  "DATE" should "match a leap day" in {
    agreeJdbc(
      "select i from t where day = date '2024-02-29' order by i",
      List(Vector(Cell.Int32(100))),
    )
  }

  "DATE" should "find its min and max" in {
    agreeJdbc(
      "select min(day), max(day) from t",
      List(Vector(Cell.Date(19372), Cell.Date(19782))),
    )
  }

  "TIMESTAMP" should "filter by a timestamp literal" in {
    agreeJdbc(
      "select i from t where ts >= timestamp '2024-01-01 00:00:00' order by i",
      List(Vector(Cell.Int32(100)), Vector(Cell.Null)),
    )
  }

  "VARCHAR" should "filter with LIKE" in {
    agreeJdbc(
      "select i, name from t where name like 'a%' order by i",
      List(Vector(Cell.Int32(100), Cell.Utf8("alpha"))),
    )
  }

  "a boolean column" should "report its NULL rows" in {
    agreeJdbc("select i from t where flag is null order by i", List(Vector(Cell.Null)))
  }

  "an empty JDBC table" should "publish nothing" in {
    agreeJdbc("select i from t order by i", List.empty, Array.empty)
  }

  "a filter on a boolean column" should "keep the rows that are true" in {
    // DuckDB: (10, 100), (Null, 400) for the kept rows.
    agreeJdbc(
      "select small, i from t where flag order by i",
      List(Vector(Cell.Int32(10), Cell.Int32(100)), Vector(Cell.Null, Cell.Int32(400))),
    )
  }

  "an equality filter on a boolean column" should "be refused by name" in {
    // DuckDB: (20).
    refused(
      "select small from t where flag = false order by small",
      "that SQL syntax is not supported",
      jdbcTables(rows),
    )
  }

  "an ARRAY column" should "be refused by name" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      Dataset
        .fromSource(
          Jdbc.source(
            new JdbcTestSupport.Stub(
              Array(new JdbcTestSupport.Column("vals", Types.ARRAY, "ARRAY")),
              Array.empty,
            ).resultSet(),
          ),
        )
        .collect()
    }
    thrown.getMessage should include("column vals has unsupported SQL type ARRAY")
  }

  "a DECIMAL with precision above 18" should "be refused by name" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      Dataset
        .fromSource(
          Jdbc.source(
            new JdbcTestSupport.Stub(
              Array(new JdbcTestSupport.Column("amt", Types.DECIMAL, "DECIMAL", 19, 2)),
              Array.empty,
            ).resultSet(),
          ),
        )
        .collect()
    }
    thrown.getMessage should include("precision 19 and scale 2")
  }
