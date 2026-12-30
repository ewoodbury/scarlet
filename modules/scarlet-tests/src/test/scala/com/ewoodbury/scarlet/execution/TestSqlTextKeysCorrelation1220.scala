package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1220: correlated subqueries on a text column. `EXISTS`/`NOT EXISTS` refuse in
 * `SqlFrom.requireJoinKey` (`a join key must be ... found Utf8 and Utf8`); scalar subqueries
 * refuse in `SqlCorrelate.sameKind` (`correlation needs the same int, long, or decimal`). Both
 * refusals are by name, and relaxing either binder check alone does not fix them: the wide join
 * execution has no text-key dispatch (`WideLowering.joinKey` excludes `Utf8`), so a correlated
 * text join fails lowering. The expected DuckDB rows are recorded in the assignment Results.
 */
final class TestSqlTextKeysCorrelation1220 extends AnyFlatSpec with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableStrings(
        "name",
        Array("a", "b", "c", ""),
        Array(true, true, true, false),
      ),
      WideInput.ints("v", Array(10, 20, 30, 40)),
    ),
    1,
  )
  private val u: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableStrings(
        "name",
        Array("a", "a", "d", ""),
        Array(true, true, true, false),
      ),
      WideInput.ints("w", Array(1, 2, 3, 4)),
    ),
    1,
  )
  private val big: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableStrings(
        "name",
        Array.tabulate(200000)(i => "n" + (i % 1000)),
        Array.tabulate(200000)(_ => true),
      ),
      WideInput.ints("v", Array.tabulate(200000)(i => i % 7)),
    ),
    1,
  )
  private val ubig: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableStrings(
        "name",
        Array.tabulate(200000)(i => "n" + (i % 1000)),
        Array.tabulate(200000)(_ => true),
      ),
      WideInput.ints("w", Array.tabulate(200000)(i => i % 5)),
    ),
    1,
  )
  private val input: Map[String, Dataset[Row]] =
    Map("t" -> t, "u" -> u, "big" -> big, "ubig" -> ubig)

  private val joinKey = "a join key must be an int, a long, a decimal, a date, a timestamp, " +
    "a time, a binary, or a uuid, found Utf8 and Utf8"
  private val correlation = "correlation needs the same int, long, or decimal"

  "EXISTS and NOT EXISTS on a text key" should "refuse by name" in {
    refused(
      "select name, v from t where exists (select 1 from u where u.name = t.name) order by v",
      joinKey,
      input,
    )
    refused(
      "select name, v from t where not exists (select 1 from u where u.name = t.name) order by v",
      joinKey,
      input,
    )
    refused(
      "select name, v from t where exists (select 1 from u where u.name = t.name and u.w > 1) order by v",
      joinKey,
      input,
    )
  }

  it should "refuse by name over 131,072 rows" in {
    refused(
      "select name, v from big where exists (select 1 from ubig where ubig.name = big.name) order by v limit 5",
      joinKey,
      input,
    )
  }

  "scalar subqueries on a text key" should "refuse by name" in {
    refused(
      "select name, (select max(w) from u where u.name = t.name) as m from t order by v",
      correlation,
      input,
    )
    refused(
      "select name, (select count(*) from u where u.name = t.name) as n from t order by v",
      correlation,
      input,
    )
    refused(
      "select name, (select max(w) from ubig where ubig.name = big.name) as m from big order by v limit 5",
      correlation,
      input,
    )
  }
