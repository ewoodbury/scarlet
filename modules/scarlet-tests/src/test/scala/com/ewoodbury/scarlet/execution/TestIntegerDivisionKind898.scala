package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 898: result values and kinds of `/` and `//` over int, long, and decimal. DuckDB
 * returns DOUBLE for `int / int` and `long / long`; Scarlet still truncates, because promoting `/`
 * in `SqlExpr.side` breaks the existing tests that use `k / d` to emulate integer division in
 * `WHERE` and the `sum(id / 2)` pin (see the Results on the assignment). Those cases are pinned as
 * pending. Decimal division already matches DuckDB, `//` is refused because the parser cannot read
 * it, and division by zero stays refused.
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

  private def rows(sql: String): List[Vector[Cell]] =
    Sql.run(sql, input) match
      case QueryResult.Rows(result) => result.collect().toList.map(_.cells)
      case other => fail(s"expected rows, got $other")

  "int / int" should "be double, like DuckDB" in {
    // Pending: DuckDB returns Float64(3.5) for 7 / 2; Scarlet truncates to Int32(3).
    pending
  }

  "long / long" should "be double, like DuckDB" in {
    // Pending: DuckDB returns Float64(3.5) for cast(7 as bigint) / cast(2 as bigint).
    pending
  }

  "decimal / decimal" should "match DuckDB" in {
    duckPaths("select d / 2, 7.5 / 2.5 from t order by i", input)
  }

  "//" should "be refused: the parser cannot read it" in {
    val failure = intercept[IllegalArgumentException](
      rows("select 7 // 2 from t where i = 7"),
    )
    failure.getMessage should include("not supported")
  }

  "division by zero" should "stay refused" in {
    val failure = intercept[IllegalArgumentException](rows("select 7 / 0 from t where i = 7"))
    failure.getMessage should include("divide by zero")
  }
