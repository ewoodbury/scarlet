package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Differential tests against DuckDB for `CAST(NULL AS t)` (assignment 728). `SqlCast` used to
 * reject a NULL operand for every target but unsized varchar; now a NULL operand is a typed null
 * of the target kind for every target `SqlCast.kindOf` recognizes. Sized varchar and boolean
 * targets are still refused: `kindOf` does not recognize them, so a NULL operand does not make an
 * unsupported target look supported.
 */
final class TestCastNullLiteral_728 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val t: Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ofCells(
            ColumnField("id", ColumnKind.Int32),
            Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(3)),
          ),
        ),
        2,
      ),
    )

  "CAST(NULL AS t) in a select list" should "agree with DuckDB for every recognized target" in {
    duckPaths(
      "SELECT id, CAST(NULL AS INT) AS a, CAST(NULL AS BIGINT) AS b, " +
        "CAST(NULL AS DOUBLE) AS c, CAST(NULL AS DECIMAL(10, 2)) AS d, " +
        "CAST(NULL AS VARCHAR) AS e, CAST(NULL AS DATE) AS f, " +
        "CAST(NULL AS TIMESTAMP) AS g, CAST(NULL AS TIME) AS h FROM t ORDER BY id",
      t,
    )
    duckPaths(
      "SELECT id, CAST(NULL AS FLOAT) AS a, CAST(NULL AS REAL) AS b, " +
        "CAST(NULL AS TEXT) AS c, CAST(NULL AS BINARY) AS d, CAST(NULL AS UUID) AS e " +
        "FROM t ORDER BY id",
      t,
    )
  }

  "CAST(NULL AS t) in COALESCE" should "agree with DuckDB" in {
    duckPaths("SELECT id, COALESCE(CAST(NULL AS INT), 42) AS r FROM t ORDER BY id", t)
    duckPaths(
      "SELECT id, COALESCE(CAST(NULL AS DECIMAL(10, 2)), CAST(15 AS DECIMAL(10, 2))) AS r " +
        "FROM t ORDER BY id",
      t,
    )
    duckPaths(
      "SELECT id, COALESCE(CAST(NULL AS VARCHAR), CAST('fallback' AS VARCHAR)) AS r " +
        "FROM t ORDER BY id",
      t,
    )
  }

  "CAST(NULL AS t) in a WHERE comparison" should "agree with DuckDB" in {
    duckPaths("SELECT id FROM t WHERE CAST(NULL AS INT) IS NULL ORDER BY id", t)
    duckPaths("SELECT id FROM t WHERE CAST(NULL AS INT) = 1 ORDER BY id", t)
    duckPaths("SELECT id FROM t WHERE CAST(NULL AS DECIMAL(10, 2)) IS NULL ORDER BY id", t)
    duckPaths("SELECT id FROM t WHERE CAST(NULL AS TIMESTAMP) IS NULL ORDER BY id", t)
    duckPaths("SELECT id FROM t WHERE CAST(NULL AS DATE) IS NOT NULL ORDER BY id", t)
  }

  "CAST(NULL AS t) for an unrecognized target" should "still be refused by Scarlet" in {
    scarletRefuses("SELECT id, CAST(NULL AS VARCHAR(10)) AS r FROM t ORDER BY id", t)
    scarletRefuses("SELECT id, CAST(NULL AS BOOLEAN) AS r FROM t ORDER BY id", t)
    scarletRefuses("SELECT id, CAST(NULL AS INTERVAL) AS r FROM t ORDER BY id", t)
  }

  /** The Scarlet side only: DuckDB accepts these targets, Scarlet keeps refusing them. */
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
