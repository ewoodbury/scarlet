package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1669: parentheses around a select do not change it. `ORDER BY` and `LIMIT` written
 * inside the parentheses apply to that select. `INTERSECT` binds tighter than `UNION` unless the
 * parentheses group the other way. A parenthesized subquery in `FROM` needs no alias. `COLLATE`
 * stays a named refusal. `ORDER BY` or `WITH` written on the parentheses, and a double-wrapped
 * `FROM` item, stay named refusals.
 */
final class TestParenthesizedQueries1669 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("i", Array(1, 2, 3)),
      WideInput.strings("s", Array("a", "B", "c")),
    ),
    1,
  )

  private val tables: Map[String, Dataset[Row]] = Map("t" -> t)

  "a parenthesized union" should "agree with DuckDB" in {
    duckPaths(
      "((select i from t where i < 3) union all (select i from t where i > 1) order by i)",
      tables,
    )
  }

  "nested parentheses" should "agree with DuckDB" in {
    duckPaths("(((((select i from t order by i)))))", tables)
  }

  "order and limit inside parentheses" should "apply to the inner select" in {
    duckPaths("((select i from t order by i desc limit 1))", tables)
  }

  "intersect" should "bind tighter than union unless parentheses group the union first" in {
    duckPaths(
      "select i from t where i = 1 union select i from t where i = 2 " +
        "intersect select i from t where i = 2 order by i",
      tables,
    )
    duckPaths(
      "(select i from t where i = 1 union select i from t where i = 2) " +
        "intersect select i from t where i = 2 order by i",
      tables,
    )
  }

  "a parenthesized subquery in from" should "agree with DuckDB without an alias" in {
    duckPaths("select i from (select i from t where i > 1) order by i", tables)
    duckPaths(
      "select i from (select i from t where i < 3 union all select i from t where i = 3) order by i",
      tables,
    )
  }

  "except inside parentheses" should "agree with DuckDB" in {
    duckPaths(
      "((select i from t where i < 3) except (select i from t where i = 1) order by i)",
      tables,
    )
  }

  "a with clause inside parentheses" should "bind the inner select" in {
    duckPaths("((with c as (select i from t where i = 2) select i from c))", tables)
  }

  "collate inside parentheses" should "stay refused by name" in {
    refused("((select s collate nocase from t))", "COLLATE", tables)
  }

  "a double-wrapped from item" should "stay refused by name" in {
    refused("select i from ((select i from t))", "that SQL syntax", tables)
    refused("select i from ((select i from t)) s", "that SQL syntax", tables)
  }

  "order by or with on the parentheses" should "stay refused by name" in {
    refused("(select i from t) order by i", "ORDER BY after a bracketed query", tables)
    refused(
      "with c as (select i from t where i = 2) (select i from c)",
      "WITH before a bracketed query",
      tables,
    )
  }
