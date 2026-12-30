package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1140: `SUM` and `AVG` over int and long columns near their limits, and double columns
 * at very large and very small magnitudes, grouped and ungrouped, with NULLs, empty inputs and
 * duplicates. Agreeing queries run through [[SqlQueryCheck.duckPaths]]; ungrouped aggregates
 * return [[QueryResult.Value]] (or one collected row), so those go through [[scalarCellAgree]]
 * instead. Existing overflow refusals are assignments 620 and 923; this suite adds the near-limit
 * `AVG` cases, int widening, double extremes, and the long-overflow refusal on this fixture.
 *
 * Pinned as refusals, with DuckDB's expected rows recorded in the assignment's `## Results`: long
 * `SUM` overflow (DuckDB widens to HUGEINT) and ungrouped `SUM` of a Float64 column (DuckDB
 * computes it; grouped `SUM` of a Float64 column is supported). Double sums and averages that
 * overflow to Infinity agree between Scarlet's paths but cannot be compared with the DuckDB
 * oracle, whose reader cannot parse `Infinity`; those run through [[SqlQueryCheck.samePaths]]
 * only.
 */
final class TestSumAvgLargeValues1140 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        input(
          "k",
          ColumnKind.Int32,
          Vector(1, 1, 1, 2, 2, 2, 3, 3, 3, 4, 4, 4, 5, 5, 5, 6, 6, 6).map(Cell.Int32.apply),
        ),
        input(
          "i",
          ColumnKind.Int32,
          Vector(
            Cell.Int32(Int.MaxValue),
            Cell.Int32(Int.MaxValue - 1),
            Cell.Null,
            Cell.Int32(Int.MinValue),
            Cell.Int32(Int.MinValue + 1),
            Cell.Null,
            Cell.Int32(0),
            Cell.Int32(-1),
            Cell.Int32(1),
            Cell.Int32(Int.MaxValue),
            Cell.Int32(-1),
            Cell.Null,
            Cell.Int32(Int.MinValue),
            Cell.Int32(1),
            Cell.Null,
            Cell.Int32(2147483646),
            Cell.Int32(2147483646),
            Cell.Int32(2147483646),
          ),
        ),
        input(
          "l",
          ColumnKind.Int64,
          Vector(
            Cell.Int64(Long.MaxValue),
            Cell.Int64(Long.MaxValue - 1),
            Cell.Null,
            Cell.Int64(Long.MinValue),
            Cell.Int64(Long.MinValue + 1),
            Cell.Null,
            Cell.Int64(0L),
            Cell.Int64(-1L),
            Cell.Int64(1L),
            Cell.Int64(Long.MaxValue),
            Cell.Int64(-1L),
            Cell.Null,
            Cell.Int64(Long.MinValue),
            Cell.Int64(1L),
            Cell.Null,
            Cell.Int64(9223372036854775806L),
            Cell.Int64(9223372036854775806L),
            Cell.Int64(9223372036854775806L),
          ),
        ),
      ),
      1,
    ),
    "u" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector(1, 1, 2, 2, 3, 3).map(Cell.Int32.apply)),
        input(
          "l",
          ColumnKind.Int64,
          Vector(
            Cell.Int64(Long.MaxValue),
            Cell.Int64(-1L),
            Cell.Int64(Long.MinValue),
            Cell.Int64(1L),
            Cell.Int64(9223372036854775806L),
            Cell.Int64(-9223372036854775806L),
          ),
        ),
      ),
      1,
    ),
    "ov" -> DatasetPlans.ofColumns(
      Vector(
        input("l", ColumnKind.Int64, Vector(Cell.Int64(Long.MaxValue), Cell.Int64(Long.MaxValue))),
      ),
      1,
    ),
    "d" -> DatasetPlans.ofColumns(
      Vector(
        input(
          "k",
          ColumnKind.Int32,
          Vector(1, 1, 1, 2, 2, 2, 3, 3, 3, 4, 4, 4).map(Cell.Int32.apply),
        ),
        input(
          "f",
          ColumnKind.Float64,
          Vector(
            Cell.Float64(1e308),
            Cell.Float64(-1e308),
            Cell.Float64(1e-308),
            Cell.Float64(8e307),
            Cell.Float64(8e307),
            Cell.Float64(-8e307),
            Cell.Float64(5e-324),
            Cell.Float64(5e-324),
            Cell.Float64(5e-324),
            Cell.Float64(Double.MaxValue),
            Cell.Float64(-Double.MaxValue),
            Cell.Float64(1e-308),
          ),
        ),
      ),
      1,
    ),
    "davg" -> DatasetPlans.ofColumns(
      Vector(
        input(
          "f",
          ColumnKind.Float64,
          Vector(
            Cell.Float64(1e308),
            Cell.Float64(-1e308),
            Cell.Float64(1e-308),
            Cell.Float64(5e-324),
            Cell.Float64(5e-324),
            Cell.Float64(5e-324),
            Cell.Float64(Double.MaxValue),
            Cell.Float64(-Double.MaxValue),
            Cell.Float64(1e-308),
          ),
        ),
      ),
      1,
    ),
    "inf" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector(1, 1, 2, 2, 2).map(Cell.Int32.apply)),
        input(
          "f",
          ColumnKind.Float64,
          Vector(
            Cell.Float64(1e308),
            Cell.Float64(1e308),
            Cell.Float64(9.9e307),
            Cell.Float64(9.9e307),
            Cell.Float64(9.9e307),
          ),
        ),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector.empty),
        input("i", ColumnKind.Int32, Vector.empty),
        input("l", ColumnKind.Int64, Vector.empty),
        input("f", ColumnKind.Float64, Vector.empty),
      ),
      1,
    ),
    "nulls" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector(1, 1, 2, 2).map(Cell.Int32.apply)),
        input("i", ColumnKind.Int32, Vector(Cell.Null, Cell.Null, Cell.Null, Cell.Null)),
        input("l", ColumnKind.Int64, Vector(Cell.Null, Cell.Null, Cell.Null, Cell.Null)),
        input("f", ColumnKind.Float64, Vector(Cell.Null, Cell.Null, Cell.Null, Cell.Null)),
      ),
      1,
    ),
  )

  /**
   * Ungrouped aggregates return [[QueryResult.Value]] (or one collected row for `AVG`); compare
   * the columnar and row paths against DuckDB, with NULL on both sides counting as agreement.
   */
  private def scalarCellAgree(sql: String): Unit =
    def cell(columnar: Boolean): Cell =
      EngineConfig.set(EngineConfig.get.copy(columnarExecution = columnar))
      Sql.run(sql, tables) match
        case QueryResult.Value(Some(value), _) => Cell.Int64(value)
        case QueryResult.Value(None, _) => Cell.Null
        case QueryResult.Rows(rows) =>
          rows.collect().toList.map(_.cells) match
            case List(Vector(single)) => single
            case List() => Cell.Null
            case other => fail(s"expected one scalar row for $sql, got $other")
    val columnar = cell(true)
    cell(false) shouldBe columnar
    val duck = DuckConformance.query(sql, tables)
    duck.size shouldBe 1
    sameRows(List(Vector(columnar)), duck) shouldBe true

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "grouped SUM and AVG over int columns near the limits" should "match DuckDB" in {
    agree("select k, sum(i) from t group by k order by k")
    agree("select k, avg(i) from t group by k order by k")
    agree("select k, sum(i), avg(i) from t group by k order by k")
  }

  "grouped AVG over long columns near the limits" should "match DuckDB" in {
    agree("select k, avg(l) from t group by k order by k")
    agree("select k, avg(l) from u group by k order by k")
  }

  "grouped SUM over long columns that fit" should "match DuckDB" in {
    agree("select k, sum(l) from u group by k order by k")
    agree("select k, sum(l), avg(l) from u group by k order by k")
  }

  "grouped SUM over long columns that overflow" should "be refused by name" in {
    // DuckDB widens: k=1 sums to HUGEINT 18446744073709551613, k=2 to -18446744073709551615.
    refusedAtCollect(
      "select k, sum(l) from t group by k order by k",
      "sum overflows 64-bit integer",
      tables,
    )
  }

  "ungrouped SUM and AVG over int columns near the limits" should "match DuckDB" in {
    scalarCellAgree("select sum(i) from t")
    scalarCellAgree("select avg(i) from t")
  }

  "ungrouped AVG over long columns near the limits" should "match DuckDB" in {
    scalarCellAgree("select avg(l) from t")
    scalarCellAgree("select avg(l) from u")
  }

  "ungrouped SUM over long columns that fit" should "match DuckDB" in {
    scalarCellAgree("select sum(l) from u")
  }

  "ungrouped SUM over long columns that overflow" should "be refused by name" in {
    // DuckDB widens to HUGEINT 18446744073709551614.
    refused("select sum(l) from ov", "sum overflows 64-bit integer", tables)
  }

  "grouped SUM and AVG over double columns at extreme magnitudes" should "match DuckDB" in {
    agree("select k, sum(f) from d group by k order by k")
    agree("select k, avg(f) from d group by k order by k")
    agree("select k, sum(f), avg(f) from d group by k order by k")
  }

  "grouped SUM and AVG over double columns overflowing to Infinity" should "agree between paths" in {
    // DuckDB returns Infinity for both (1e308 + 1e308, 9.9e307 * 3); the oracle reader cannot
    // parse Infinity, so compare Scarlet's paths only. Scarlet also returns Infinity.
    val (sum, _) = samePaths("select k, sum(f) from inf group by k order by k", tables)
    val _ = sum
    val (avg, _) = samePaths("select k, avg(f) from inf group by k order by k", tables)
    val _ = avg
  }

  "ungrouped AVG over double columns at extreme magnitudes" should "match DuckDB" in {
    scalarCellAgree("select avg(f) from davg")
  }

  "ungrouped SUM over a double column" should "be refused by name" in {
    refused("select sum(f) from d", "sum of Float64 is not supported", tables)
    refused("select sum(f) from empty", "sum of Float64 is not supported", tables)
    refused("select sum(f) from nulls", "sum of Float64 is not supported", tables)
  }

  "aggregates over an empty input" should "return NULL" in {
    scalarCellAgree("select sum(i) from empty")
    scalarCellAgree("select avg(i) from empty")
    scalarCellAgree("select sum(l) from empty")
    scalarCellAgree("select avg(l) from empty")
    scalarCellAgree("select avg(f) from empty")
    agree("select k, sum(i) from empty group by k order by k")
    agree("select k, avg(f) from empty group by k order by k")
  }

  "aggregates over all-NULL columns" should "return NULL" in {
    agree("select k, sum(i), avg(i), sum(l), avg(l), avg(f) from nulls group by k order by k")
    scalarCellAgree("select sum(i) from nulls")
    scalarCellAgree("select avg(i) from nulls")
    scalarCellAgree("select sum(l) from nulls")
    scalarCellAgree("select avg(l) from nulls")
    scalarCellAgree("select avg(f) from nulls")
  }
