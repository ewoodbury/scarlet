package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Overflow must raise, not wrap, for int and long `+`, `-`, `*`, `/` by `-1` at the minimum, and
 * `CAST(... AS INT)` from a `BIGINT` outside the int range. Each in-range query runs through
 * [[SqlQueryCheck.duckPaths]] (optimize on and off, the row path, and DuckDB); each overflowing
 * query is refused by Scarlet and errors in DuckDB, so neither side produces rows to compare.
 */
final class TestIntegerOverflow_724 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val ov: Map[String, Dataset[Row]] =
    Map(
      "ov" -> DatasetPlans.ofColumns(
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
            "i",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(2147483647),
              Cell.Int32(-2147483648),
              Cell.Int32(5),
              Cell.Null,
              Cell.Int32(-5),
              Cell.Int32(2147483646),
            ),
          ),
          input(
            "j",
            ColumnKind.Int64,
            Vector(
              Cell.Int64(9223372036854775807L),
              Cell.Int64(-9223372036854775808L),
              Cell.Int64(5),
              Cell.Null,
              Cell.Int64(-5),
              Cell.Int64(9223372036854775806L),
            ),
          ),
        ),
        2,
      ),
    )

  "int and long arithmetic" should "agree with DuckDB just inside the limits" in {
    duckPaths("SELECT id, i + 1, i - 1 FROM ov WHERE id IN (3, 5, 6) ORDER BY id", ov)
    duckPaths("SELECT id, i * 2 FROM ov WHERE id IN (3, 5) ORDER BY id", ov)
    duckPaths("SELECT id, j + 1, j - 1 FROM ov WHERE id IN (3, 5, 6) ORDER BY id", ov)
    duckPaths("SELECT id, j * 2 FROM ov WHERE id IN (3, 5) ORDER BY id", ov)
    duckPaths("SELECT id, i + j FROM ov WHERE id IN (3, 5) ORDER BY id", ov)
  }

  it should "not raise on null operands" in {
    duckPaths("SELECT id, i + 1, j + 1 FROM ov WHERE id = 4 ORDER BY id", ov)
    duckPaths("SELECT id, CAST(j AS INT) FROM ov WHERE id = 4 ORDER BY id", ov)
  }

  it should "not raise for an overflowing row filtered out" in {
    // The filter runs before the arithmetic kernel, so the extremes never reach it.
    duckPaths("SELECT id, i + 1, j + 1 FROM ov WHERE id IN (3, 4, 5, 6) ORDER BY id", ov)
  }

  "int arithmetic at the extremes" should "be refused by Scarlet and error in DuckDB" in {
    bothRefuse("SELECT id, i + 1 FROM ov WHERE id = 1", ov)
    bothRefuse("SELECT id, i - 1 FROM ov WHERE id = 2", ov)
    bothRefuse("SELECT id, i * 2 FROM ov WHERE id = 1", ov)
    bothRefuse("SELECT id, i * 2 FROM ov WHERE id = 2", ov)
    // DuckDB promotes int / int to DOUBLE, so Min / -1 is a double there; only Scarlet refuses.
    refusedAtCollect("SELECT id, i / -1 FROM ov WHERE id = 2", "integer overflow", ov)
  }

  "long arithmetic at the extremes" should "be refused by Scarlet and error in DuckDB" in {
    bothRefuse("SELECT id, j + 1 FROM ov WHERE id = 1", ov)
    bothRefuse("SELECT id, j - 1 FROM ov WHERE id = 2", ov)
    bothRefuse("SELECT id, j * 2 FROM ov WHERE id = 1", ov)
    // DuckDB promotes bigint / bigint to DOUBLE as well; only Scarlet refuses.
    refusedAtCollect("SELECT id, j / -1 FROM ov WHERE id = 2", "integer overflow", ov)
  }

  "constant overflow" should "be refused by Scarlet and error in DuckDB" in {
    bothRefuse("SELECT 2147483647 + 1 AS r", Map.empty)
    bothRefuse("SELECT 2147483647 * 2 AS r", Map.empty)
  }

  "unary minus and sums of ints" should "raise on overflow, as in DuckDB" in {
    bothRefuse("SELECT id, -i FROM ov WHERE id = 2", ov)
    bothRefuse("SELECT sum(i * 2) FROM ov", ov)
    bothRefuse("SELECT sum(j * 2) FROM ov", ov)
  }

  "CAST from BIGINT to INT" should "agree with DuckDB in range" in {
    duckPaths("SELECT id, CAST(j AS INT) FROM ov WHERE id IN (3, 5) ORDER BY id", ov)
  }

  it should "be refused out of range" in {
    bothRefuse("SELECT id, CAST(j AS INT) FROM ov", ov)
    bothRefuse("SELECT CAST(9223372036854775807 AS INT) AS r", Map.empty)
  }

  private val largeCount = 131073

  private val countLast = largeCount - 1

  private def largeInput(name: String, values: Int => (Int, Long)): Map[String, Dataset[Row]] =
    Map(
      name -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array.tabulate(largeCount)(identity)),
          WideInput.ints("i", Array.tabulate(largeCount)(row => values(row)._1)),
          WideInput.longs("j", Array.tabulate(largeCount)(row => values(row)._2)),
        ),
        2,
      ),
    )

  private lazy val big: Map[String, Dataset[Row]] =
    largeInput("big", row => (row % 1000, (row % 1000).toLong))

  private lazy val bigIntOverflow: Map[String, Dataset[Row]] =
    largeInput("big", row => (if row == countLast then 2147483647 else row % 1000, 5L))

  private lazy val bigLongOverflow: Map[String, Dataset[Row]] =
    largeInput("bigLong", row => (1, if row == countLast then 9223372036854775807L else 5L))

  "arithmetic over a table larger than 131,072 rows" should "agree with DuckDB" in {
    val _ = samePaths("SELECT id, i + 1, j * 2 FROM big ORDER BY id", big, rowPath = false)
    duckPaths("SELECT i, sum(j * 2) FROM big GROUP BY i ORDER BY i", big, rowPath = false)
  }

  it should "not raise for an overflowing row filtered out" in {
    val _ = samePaths(
      "SELECT id, i + 1 FROM big WHERE id < 131072 ORDER BY id",
      bigIntOverflow,
      rowPath = false,
    )
  }

  it should "be refused by Scarlet and error in DuckDB" in {
    bothRefuse("SELECT id, i + 1 FROM big ORDER BY id", bigIntOverflow)
    bothRefuse("SELECT id, j * 2 FROM bigLong ORDER BY id", bigLongOverflow)
  }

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
