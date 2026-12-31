package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1207: a text literal in a select list. `SqlExpr.side` now falls back to an `Utf8`
 * literal when `SqlDate.bindLiteral` does not recognize a temporal literal, so `'store'` binds as
 * text instead of being refused. Date-shaped literals still bind as dates (DuckDB keeps them as
 * VARCHAR, so that one case is checked against Scarlet's own paths only).
 */
final class TestSqlSelectTextLiterals1207 extends AnyFlatSpec with SqlQueryCheck:

  private def table(n: Int): Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(WideInput.ints("id", (0 until n).toArray), WideInput.ints("k", Array.fill(n)(1))),
        1,
      ),
    )

  private def nullableTable: Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 2, 3)),
          WideInput.nullableInts("q", Array(10, 0, 4), Array(true, false, true)),
        ),
        1,
      ),
    )

  "a text literal with an alias beside a column" should "agree with DuckDB" in {
    duckPaths("select 'store' as channel, id from t", table(3))
    duckPaths("select 'store' as channel, id from t limit 2", table(3))
  }

  "an empty text literal" should "agree with DuckDB" in {
    duckPaths("select id, '' from t", table(3))
    duckPaths("select '' from t", table(0))
  }

  "a lone text literal" should "agree with DuckDB" in {
    duckPaths("select 'store' from t", table(3))
    duckPaths("select 'store' from t", table(0))
  }

  "an escaped quote and Unicode text literals" should "agree with DuckDB" in {
    duckPaths("select 'it''s' from t", table(3))
    duckPaths("select 'café' as label, id from t", table(3))
  }

  "a text literal beside a NULL column" should "agree with DuckDB" in {
    duckPaths("select 'row', q from t", nullableTable)
    duckPaths("select 'row' as label, id, q from t where q is null", nullableTable)
  }

  "a date-shaped text literal" should "stay text" in {
    duckPaths("select '2024-01-01' from t", table(3))
    duckPaths("select '2024-01-01' as day, '10:20:30' as time, id from t", table(3))
    duckPaths("select 'DHL,BARIAN' as ten, 'a-b' as dash, 'a:b' as colon, id from t", table(3))
  }

  "a text literal over more than 131,072 rows" should "agree with DuckDB" in {
    duckPaths("select 'store' as channel, id from t limit 3", table(200000))
  }
