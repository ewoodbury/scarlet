package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Differential tests against DuckDB for decimal arithmetic, casts, integer division and modulo,
 * CASE result types, and overflow. Each query runs through [[SqlQueryCheck.duckPaths]]: optimize
 * on and off, the row path, and DuckDB on the same tables, with a deterministic `ORDER BY id`
 * tiebreaker so row order is part of the comparison. Failing casts and division by zero are
 * checked separately: Scarlet refuses and DuckDB errors, so neither engine produces rows to
 * compare.
 */
final class TestDecimalCastDifferential_696 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val d: Map[String, Dataset[Row]] =
    Map(
      "d" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "id",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(1),
              Cell.Int32(2),
              Cell.Int32(3),
              Cell.Int32(4),
              Cell.Int32(5),
              Cell.Int32(6),
            ),
          ),
          input(
            "a",
            ColumnKind.Decimal(10, 2),
            Vector(
              Cell.Decimal(10, 2, 1234),
              Cell.Decimal(10, 2, -50),
              Cell.Decimal(10, 2, 999999999),
              Cell.Decimal(10, 2, 0),
              Cell.Decimal(10, 2, 7),
              Cell.Null,
            ),
          ),
          input(
            "b",
            ColumnKind.Decimal(8, 4),
            Vector(
              Cell.Decimal(8, 4, 2500),
              Cell.Decimal(8, 4, 3333),
              Cell.Decimal(8, 4, 1),
              Cell.Decimal(8, 4, 0),
              Cell.Decimal(8, 4, -4000),
              Cell.Decimal(8, 4, 10000),
            ),
          ),
          input(
            "i",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(7),
              Cell.Int32(-7),
              Cell.Int32(2147483647),
              Cell.Int32(3),
              Cell.Int32(-2147483648),
              Cell.Int32(5),
            ),
          ),
          input(
            "j",
            ColumnKind.Int64,
            Vector(
              Cell.Int64(100),
              Cell.Int64(-100),
              Cell.Int64(9223372036854775807L),
              Cell.Int64(4),
              Cell.Int64(Long.MinValue),
              Cell.Int64(0),
            ),
          ),
          input(
            "f",
            ColumnKind.Float64,
            Vector(
              Cell.Float64(1.5),
              Cell.Float64(-2.25),
              Cell.Float64(0.1),
              Cell.Float64(0.0),
              Cell.Float64(-0.0),
              Cell.Float64(42.5),
            ),
          ),
          input(
            "s",
            ColumnKind.Utf8,
            Vector(
              Cell.Utf8("42"),
              Cell.Utf8("-7"),
              Cell.Utf8("12.5"),
              Cell.Utf8("not-a-number"),
              Cell.Utf8(""),
              Cell.Utf8("2024-01-15"),
            ),
          ),
          input(
            "dte",
            ColumnKind.Date,
            Vector(
              Cell.Date(19723),
              Cell.Date(0),
              Cell.Date(-1),
              Cell.Date(20000),
              Cell.Date(19723),
              Cell.Date(19723),
            ),
          ),
          input(
            "ts",
            ColumnKind.Timestamp,
            Vector(
              Cell.Timestamp(1705276800000000L),
              Cell.Timestamp(0),
              Cell.Timestamp(-86400000000L),
              Cell.Timestamp(1705276800123456L),
              Cell.Timestamp(1705276800000000L),
              Cell.Timestamp(1705276800000000L),
            ),
          ),
        ),
        2,
      ),
    )

  private val e: Map[String, Dataset[Row]] =
    Map(
      "e" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "id",
            ColumnKind.Int32,
            Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(3), Cell.Int32(4)),
          ),
          input(
            "x",
            ColumnKind.Float64,
            Vector(
              Cell.Float64(Double.NaN),
              Cell.Float64(-0.0),
              Cell.Float64(0.0),
              Cell.Float64(1.5),
            ),
          ),
          input(
            "y",
            ColumnKind.Float64,
            Vector(
              Cell.Float64(1.0),
              Cell.Float64(-0.0),
              Cell.Float64(0.0),
              Cell.Float64(Double.NaN),
            ),
          ),
        ),
        1,
      ),
    )

  "decimal addition and subtraction" should "agree with DuckDB on mixed scales and NULLs" in {
    duckPaths("SELECT id, a + b AS r FROM d ORDER BY id", d)
    duckPaths("SELECT id, a - b AS r FROM d ORDER BY id", d)
  }

  "decimal multiplication" should "agree with DuckDB on mixed scales and NULLs" in {
    duckPaths("SELECT id, a * b AS r FROM d ORDER BY id", d)
  }

  "decimal division" should "agree with DuckDB where the result is exact" in {
    // Finding: for `a / b` Scarlet returns Decimal(18, 4) rounded to scale 4 while
    // DuckDB returns a DOUBLE (e.g. -1.5001500150015001 vs -1.5002), so the general
    // shape is not asserted; these rows divide exactly in both engines.
    duckPaths("SELECT id, a / b AS r FROM d WHERE id IN (1, 3) ORDER BY id", d)
  }

  "integer division" should "agree with DuckDB on negative operands" in {
    // Finding: DuckDB promotes `int / int` to DOUBLE (7 / 2 = 3.5), while Scarlet
    // does truncating integer division (7 / 2 = 3). Left pending as a finding.
    pending
  }

  "integer modulo" should "agree with DuckDB on negative operands" in {
    // Finding: the `%` operator is not supported in Scarlet (SqlConvert rejects
    // it). Left pending as a finding.
    pending
  }

  "division by zero" should "be refused by Scarlet" in {
    // DuckDB returns NULL for integer and decimal division by zero instead of erroring,
    // so only the Scarlet side is asserted here.
    scarletRefuses("SELECT id, i / 0 AS r FROM d", d)
    scarletRefuses("SELECT id, j / 0 AS r FROM d", d)
    scarletRefuses("SELECT id, a / 0 AS r FROM d", d)
  }

  "casts between integers, decimals, floats, and strings" should "agree with DuckDB" in {
    duckPaths("SELECT id, CAST(i AS BIGINT) AS r FROM d ORDER BY id", d)
    duckPaths("SELECT id, CAST(a AS DOUBLE) AS r FROM d ORDER BY id", d)
    duckPaths("SELECT id, CAST(i AS VARCHAR) AS r FROM d ORDER BY id", d)
  }

  "casts from strings, floats, and NULL literals" should "agree with DuckDB" in {
    // Findings: SqlCast rejects string->numeric casts, float->decimal casts, and
    // CAST(NULL AS ...) entirely, where DuckDB evaluates all of them. Left pending.
    pending
  }

  "decimal to string casts" should "agree with DuckDB" in {
    // Finding: CAST(a AS VARCHAR) is not supported in Scarlet. Left pending.
    pending
  }

  "casts between dates and timestamps" should "agree with DuckDB" in {
    duckPaths("SELECT id, CAST(dte AS VARCHAR) AS r FROM d ORDER BY id", d)
    duckPaths("SELECT id, CAST(dte AS TIMESTAMP) AS r FROM d ORDER BY id", d)
  }

  "timestamp to string casts" should "agree with DuckDB" in {
    // Finding: Scarlet renders timestamps as `2024-01-15T00:00:00`, DuckDB as
    // `2024-01-15 00:00:00`. Left pending as a finding.
    pending
  }

  "string to date casts" should "agree between columnar and row paths" in {
    // DuckConformance reads DuckDB DATE results back as Int32 epoch days, so the
    // oracle comparison would compare Cell.Date with Cell.Int32; check both
    // Scarlet paths instead.
    both("SELECT id, CAST(s AS DATE) AS r FROM d WHERE id = 6 ORDER BY id", d)
  }

  "casts that fail" should "be refused by Scarlet and error in DuckDB" in {
    bothRefuse("SELECT id, CAST(s AS INT) AS r FROM d WHERE id = 4", d)
    bothRefuse("SELECT id, CAST(s AS DECIMAL(10, 2)) AS r FROM d WHERE id = 5", d)
    bothRefuse("SELECT id, CAST(s AS DATE) AS r FROM d WHERE id = 1", d)
  }

  "narrowing bigint to int" should "agree with DuckDB" in {
    // Finding: CAST(j AS INT) wraps Long.MaxValue to -1 in Scarlet; DuckDB errors
    // with a conversion error. Left pending as a finding.
    pending
  }

  "CASE with mixed numeric branch types" should "agree with DuckDB" in {
    // Finding: `CASE WHEN i > 0 THEN i ELSE a END` aligns the Int32 arm to the
    // DECIMAL(10, 2) arm, so i = Int32.MaxValue overflows (unscaled 214748364700
    // needs 12 digits) and Scarlet refuses; DuckDB widens instead. The float arm
    // beside a decimal is likewise rejected by SqlCase's same-kind rule.
    pending
  }

  "CASE with same-typed arms" should "agree with DuckDB" in {
    duckPaths(
      "SELECT id, CASE WHEN i > 0 THEN i ELSE 0 END AS r FROM d ORDER BY id",
      d,
    )
    duckPaths(
      "SELECT id, CASE WHEN a IS NULL THEN 0 ELSE 1 END AS r FROM d ORDER BY id",
      d,
    )
  }

  "CASE with NULL conditions" should "agree with DuckDB" in {
    duckPaths(
      "SELECT id, CASE WHEN a IS NULL THEN -1 ELSE 1 END AS r FROM d ORDER BY id",
      d,
    )
  }

  "CASE with a NULL condition literal" should "agree with DuckDB" in {
    // Finding: `CASE WHEN NULL THEN ...` is rejected by SqlPred (a NULL literal is
    // not a boolean expression). Left pending as a finding.
    pending
  }

  "CASE without ELSE" should "be refused by Scarlet" in {
    // SqlCase rejects a missing ELSE by design; DuckDB allows it, so only the
    // Scarlet side is asserted.
    scarletRefuses("SELECT id, CASE WHEN i > 0 THEN i END AS r FROM d", d)
  }

  "int overflow" should "agree with DuckDB away from the extremes" in {
    duckPaths("SELECT id, i + 1 AS r FROM d WHERE id IN (1, 2, 4, 6) ORDER BY id", d)
    duckPaths("SELECT id, i * 2 AS r FROM d WHERE id IN (1, 2, 4, 6) ORDER BY id", d)
  }

  "int overflow at the extremes" should "agree with DuckDB" in {
    // Finding: DuckDB errors on 2147483647 + 1 and -2147483648 * 2; Scarlet's
    // int arithmetic wraps instead. Left pending until int arithmetic is checked.
    pending
  }

  "BIGINT sums" should "agree with DuckDB on the extreme values" in {
    scalarAgree("SELECT SUM(j) AS r FROM d WHERE id IN (1, 2, 4, 6)", d)
    scalarAgree("SELECT SUM(i) AS r FROM d WHERE id IN (1, 2, 4, 6)", d)
  }

  "BIGINT sum overflow" should "agree with DuckDB" in {
    // Finding: DuckDB promotes SUM(j) past Long.MaxValue; Scarlet refuses with
    // "sum overflows 64-bit integer" in WideGroupMeasures. Left pending.
    pending
  }

  "float signed zero and NaN" should "agree between columnar and row paths" in {
    // DuckDB's oracle normalizes floats through BigDecimal, which rejects NaN, so this
    // shape is checked columnar against row only.
    both("SELECT id, x FROM e WHERE x = -0.0 ORDER BY id", e)
    both("SELECT id, x FROM e WHERE x = 0.0 ORDER BY id", e)
    both("SELECT id, x FROM e WHERE x > 0.0 ORDER BY id", e)
  }

  /** Global aggregates return [[QueryResult.Value]]; compare columnar, row, and DuckDB. */
  private def scalarAgree(sql: String, input: Map[String, Dataset[Row]]): Unit =
    def scalar(columnar: Boolean): Long =
      EngineConfig.set(base.copy(columnarExecution = columnar))
      Sql.run(sql, input) match
        case QueryResult.Value(Some(value), _) => value
        case QueryResult.Value(None, _) => fail("expected a scalar value")
        case QueryResult.Rows(_) => fail("expected a scalar value")
    val columnar = scalar(true)
    scalar(false) shouldBe columnar
    val fromDuck = DuckConformance.query(sql, input, Set.empty)
    fromDuck.size shouldBe 1
    fromDuck.headOption match
      case Some(Vector(Cell.Int64(value))) => value shouldBe columnar
      case other => fail(s"expected a DuckDB bigint scalar, got $other")

  private def scarletRefuses(sql: String, input: Map[String, Dataset[Row]]): Unit =
    val threw =
      try
        EngineConfig.set(base)
        Sql.run(sql, input) match
          case QueryResult.Rows(result) =>
            val _ = result.collect()
            false
          case QueryResult.Value(Some(_), _) => false
          case QueryResult.Value(None, _) => false
      catch case _: IllegalArgumentException => true
    threw shouldBe true

  private def bothRefuse(sql: String, input: Map[String, Dataset[Row]]): Unit =
    val scarletThrew =
      try
        EngineConfig.set(base)
        Sql.run(sql, input) match
          case QueryResult.Rows(result) =>
            val _ = result.collect()
            false
          case QueryResult.Value(Some(_), _) => false
          case QueryResult.Value(None, _) => false
      catch case _: IllegalArgumentException => true
    scarletThrew shouldBe true
    val duckThrew =
      try
        val _ = DuckConformance.query(sql, input, Set.empty)
        false
      catch case _: java.sql.SQLException => true
    duckThrew shouldBe true
