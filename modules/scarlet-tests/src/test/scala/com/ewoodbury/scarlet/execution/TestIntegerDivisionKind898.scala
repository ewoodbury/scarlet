package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 898: `/` is a float for int, long and decimal, and `//` drops the fraction of whole
 * numbers. A zero divisor gives an infinity or a NaN for `/` and fails for `//`, as in DuckDB.
 */
final class TestIntegerDivisionKind898 extends AnyFlatSpec with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("i", Array(7, -7, 6, 0)),
      WideInput.nullableInts("j", Array(2, 2, 3, 4), Array(true, true, true, false)),
      WideInput.longs("l", Array(7L, -7L, 6L, 0L)),
      WideInput.decimals("d", 4, 1, Array(70L, -70L, 60L, 0L)),
    ),
    1,
  )

  private val input: Map[String, Dataset[Row]] = Map("t" -> t)

  "int / int and long / long" should "be double, like DuckDB" in {
    duckPaths("select i / 2 as a, i / j as b, l / 2 as c, 7 / 2 as d from t order by i", input)
    duckPaths("select i / l as a, l / i as b, i / 0 as c from t where i <> 0 order by i", input)
    duckPaths("select i from t where i / 2 > 3 order by i", input)
    duckPaths("select i from t where i = 7 / 2 or i > 13 / 2 order by i", input)
    duckPaths("select i from t where i in (12 / 2, 21 / 3) order by i", input)
  }

  "zero / zero" should "be NaN, like DuckDB" in {
    Sql.run("select i / 0 from t where i = 0", input) match
      case QueryResult.Rows(result) =>
        result.collect().toList.map(_.cells) match
          case List(Vector(Cell.Float64(value))) => value.isNaN shouldBe true
          case other => fail(s"expected one double, got $other")
      case other => fail(s"expected rows, got $other")
  }

  "decimal / decimal" should "match DuckDB" in {
    duckPaths("select d / 2 as a, 7.5 / 2.5 as b, d / 3 as c from t order by i", input)
    duckPaths("select sum(d) / 7.0 as a, sum(i) / 7 as b, sum(l) / sum(i) as c from t", input)
  }

  "//" should "drop the fraction, like DuckDB" in {
    duckPaths("select i // 2 as a, i // j as b, l // 2 as c, 7 // 2 as d from t order by i", input)
    duckPaths("select i // 2 * 3 as a, i * 3 // 2 as b, i % 4 as c from t order by i", input)
    duckPaths("select i // 4 as g, count(*) as n from t group by i // 4 order by g", input)
    duckPaths("select sum(i) // 4 as a from t", input)
  }

  "a zero divisor" should "fail for // and only where a CASE arm applies" in {
    refusedAtCollect("select 7 // i from t", "divide by zero", input)
    duckPaths("select case when i <> 0 then 7 // i end as a from t order by i", input)
  }

  "a CASE" should "become a double when one arm is a double" in {
    duckPaths("select case when i <> 0 then 7 / i else 0 end as a from t order by i", input)
    duckPaths(
      "select case when i > 0 then d when i < 0 then i / 2 end as a from t order by i",
      input,
    )
    duckPaths("select sum(case when i <> 0 then d / i else 0 end) as a from t", input)
  }

  "a fractional group key" should "be refused with a hint" in {
    refused(
      "select i / 2, count(*) from t group by i / 2",
      "Use // to divide whole numbers",
      input,
    )
  }
