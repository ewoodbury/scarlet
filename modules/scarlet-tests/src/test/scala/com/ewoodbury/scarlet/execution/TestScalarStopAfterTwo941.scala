package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * A scalar subquery takes at most two rows of its inner plan, so zero and one row give the same
 * answer as before, two or more rows fail the query, and a third row is never computed.
 */
class TestScalarStopAfterTwo941 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(Vector(WideInput.ints("id", Array(1, 2))), 1),
      "u" -> DatasetPlans.ofColumns(
        Vector(WideInput.ints("n", Array.tabulate(10000)(i => i + 1))),
        2,
      ),
    )

  "a scalar with zero rows" should "be null, as in DuckDB" in {
    duckPaths(
      "select id, (select n from u where n > 20000) as hit from t order by id",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(1), Cell.Null), Vector(Cell.Int32(2), Cell.Null))
  }

  "a scalar with one row" should "use that row, as in DuckDB" in {
    duckPaths(
      "select id, (select n from u where n = 3) as hit from t order by id",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(1), Cell.Int32(3)), Vector(Cell.Int32(2), Cell.Int32(3)))
    duckPaths(
      "select id from t where id = (select n from u where n = 2) order by id",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(2)))
  }

  "a scalar with two or more rows" should "fail the query" in {
    refused("select (select n from u) as n from t", "more than one row", tables)
    refused("select id from t where id = (select n from u)", "more than one row", tables)
  }

  "a scalar subquery" should "stop before computing a third row" in {
    // `n = 3` divides by zero, so a full collect would fail differently; the limit of two
    // rows keeps the third row out, and the query fails as a two-row scalar instead.
    refused(
      "select (select 10 / (n - 3) from u) as hit from t",
      "more than one row",
      tables,
    )
    refused(
      "select id from t where id = (select 10 / (n - 3) from u)",
      "more than one row",
      tables,
    )
  }
