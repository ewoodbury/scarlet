package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * `NULLS LAST` already matches Scarlet's null order, so the clause is accepted for plain queries,
 * `UNION` results, and window `ORDER BY` and returns exactly the rows the same query produces
 * without it. `NULLS FIRST` puts nulls first in either direction (assignment 1217).
 */
final class TestNullsLast_766 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val t: Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "x",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(2),
              Cell.Null,
              Cell.Int32(1),
              Cell.Int32(2),
              Cell.Null,
              Cell.Int32(3),
            ),
          ),
          input(
            "y",
            ColumnKind.Utf8,
            Vector(
              Cell.Utf8("b"),
              Cell.Utf8("a"),
              Cell.Utf8("b"),
              Cell.Utf8("a"),
              Cell.Utf8("b"),
              Cell.Utf8("a"),
            ),
          ),
          input(
            "v",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(10),
              Cell.Int32(20),
              Cell.Int32(30),
              Cell.Int32(40),
              Cell.Int32(50),
              Cell.Int32(60),
            ),
          ),
        ),
        2,
      ),
    )

  /** The `NULLS LAST` form agrees with DuckDB and with the same query without the clause. */
  private def lastLike(withClause: String, withoutClause: String): Unit =
    duckPaths(withClause, t)
    val (lasted, _) = rows(withClause, t, optimize = true)
    val (plain, _) = rows(withoutClause, t, optimize = true)
    lasted shouldBe plain

  "NULLS LAST" should "be accepted for an ascending key" in {
    lastLike(
      "select x, y, v from t order by x nulls last, y, v",
      "select x, y, v from t order by x, y, v",
    )
  }

  it should "be accepted for a descending key" in {
    lastLike(
      "select x, y, v from t order by x desc nulls last, y, v",
      "select x, y, v from t order by x desc, y, v",
    )
  }

  it should "be accepted for several keys" in {
    lastLike(
      "select x, y, v from t order by y nulls last, x desc nulls last, v",
      "select x, y, v from t order by y, x desc, v",
    )
  }

  it should "be accepted for a UNION result" in {
    lastLike(
      "select x, y, v from t union all select x, y, v from t order by x nulls last, y, v",
      "select x, y, v from t union all select x, y, v from t order by x, y, v",
    )
  }

  it should "be accepted in a window ORDER BY" in {
    duckPaths(
      "select x, y, v, rank() over (partition by y order by x nulls last) as rk from t " +
        "order by y, x, v",
      t,
    )
    val (lasted, _) =
      rows(
        "select x, y, v, rank() over (partition by y order by x nulls last) as rk from t " +
          "order by y, x, v",
        t,
        optimize = true,
      )
    val (plain, _) =
      rows(
        "select x, y, v, rank() over (partition by y order by x) as rk from t " +
          "order by y, x, v",
        t,
        optimize = true,
      )
    lasted shouldBe plain
  }

  "NULLS FIRST" should "put nulls first for a plain ORDER BY" in {
    val _ = duckPaths("select x, y, v from t order by x nulls first, y, v", t)
    val _ = duckPaths("select x, y, v from t order by x desc nulls first, y, v", t)
  }

  it should "put nulls first in a window ORDER BY" in {
    val _ = duckPaths(
      "select x, y, v, rank() over (partition by y order by x nulls first) as rk from t " +
        "order by y, x, v",
      t,
    )
  }
