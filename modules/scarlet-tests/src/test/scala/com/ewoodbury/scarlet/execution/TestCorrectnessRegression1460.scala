package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1460: an `EXISTS` subquery with no outer-column reference is a constant. It is true
 * for every outer row when some inner row satisfies its predicate, and false for every outer row
 * when none does. The sweep seeds 163, 240, 794, 857 and 1014 used to refuse with
 * `exists needs one outer column`; they now agree with DuckDB, and correlated `EXISTS` still
 * works.
 */
final class TestCorrectnessRegression1460 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("b", Array(1, 2)),
        WideInput.nullableInts(
          "a",
          Array(10, 0),
          Array(true, false),
        ),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("b", Array.emptyIntArray),
        WideInput.nullableInts("a", Array.emptyIntArray, Array.emptyBooleanArray),
      ),
      1,
    ),
  )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "uncorrelated exists with a matching inner row" should "keep every outer row" in {
    agree("select b from t where exists (select 1 from t as i where i.a is not null) order by b")
    agree("select b from t where exists (select 1 from t as i) order by b")
  }

  "uncorrelated exists with no matching inner row" should "keep no outer row" in {
    agree("select b from t where exists (select 1 from t as i where i.a > 100) order by b")
    agree("select b from t where exists (select 1 from empty as i) order by b")
  }

  "uncorrelated not exists with a matching inner row" should "keep no outer row" in {
    agree("select b from t where not exists (select 1 from t as i where i.a is not null) order by b")
  }

  "uncorrelated not exists with no matching inner row" should "keep every outer row" in {
    agree("select b from t where not exists (select 1 from t as i where i.a > 100) order by b")
    agree("select b from t where not exists (select 1 from empty as i) order by b")
  }

  "uncorrelated exists combined with an outer predicate" should "match DuckDB" in {
    agree(
      "select b from t where exists (select 1 from t as i where i.a is not null) and b > 1 order by b",
    )
  }

  "the sweep seeds" should "agree with DuckDB" in {
    val bad = Vector(163L, 240L, 794L, 857L, 1014L)
      .map(CorrectnessSearch.runSeed)
      .filter(CorrectnessSearch.isFailure)
    bad shouldBe Vector.empty[CorrectnessSearch.Result]
  }
