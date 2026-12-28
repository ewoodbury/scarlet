package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * `NULLS LAST` on an expression, a select alias, and an ordinal matches DuckDB and the same query
 * without the clause, for both directions. `NULLS FIRST` on those forms stays refused, as it does
 * for a plain column.
 */
final class TestOrderNullsExpressions877 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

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

  "NULLS LAST" should "be accepted on an expression, ascending and descending" in {
    lastLike(
      "select x + 1 as e, y, v from t order by x + 1 nulls last, y, v",
      "select x + 1 as e, y, v from t order by x + 1, y, v",
    )
    lastLike(
      "select x + 1 as e, y, v from t order by x + 1 desc nulls last, y, v",
      "select x + 1 as e, y, v from t order by x + 1 desc, y, v",
    )
  }

  it should "be accepted on a select alias, ascending and descending" in {
    lastLike(
      "select x as e, y, v from t order by e nulls last, y, v",
      "select x as e, y, v from t order by e, y, v",
    )
    lastLike(
      "select x as e, y, v from t order by e desc nulls last, y, v",
      "select x as e, y, v from t order by e desc, y, v",
    )
  }

  it should "be accepted on an ordinal, ascending and descending" in {
    lastLike(
      "select x, y, v from t order by 1 nulls last, y, v",
      "select x, y, v from t order by 1, y, v",
    )
    lastLike(
      "select x, y, v from t order by 1 desc nulls last, y, v",
      "select x, y, v from t order by 1 desc, y, v",
    )
  }

  "NULLS FIRST" should "stay refused on an expression, alias, and ordinal" in {
    refused("select x + 1 as e, y, v from t order by x + 1 nulls first", "is not supported", t)
    refused("select x as e, y, v from t order by e nulls first", "is not supported", t)
    refused("select x, y, v from t order by 1 nulls first", "is not supported", t)
    refused("select x, y, v from t order by 1 desc nulls first", "is not supported", t)
  }
