package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * `QUALIFY` is refused, not ignored: filtering on a window result is not lowered yet, and
 * returning every row would differ from DuckDB. Without `QUALIFY`, window and plain selects still
 * match DuckDB.
 */
class TestQualifyRefused790 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7)),
          WideInput.ints("i", Array(-5, -1, 2, 1, -2, 3, 1)),
        ),
        1,
      ),
    )

  private val qualifyWindow =
    "select k, i from w qualify row_number() over (order by k) = 1"

  it should "refuse a QUALIFY on a window predicate" in {
    refused(qualifyWindow, "is not supported", tables)
  }

  it should "refuse a QUALIFY on a select-list alias" in {
    refused(
      "select k, row_number() over (order by k) as rn from w qualify rn = 2 order by k",
      "is not supported",
      tables,
    )
  }

  it should "refuse a QUALIFY on a running sum" in {
    refused(
      "select k, i, sum(i) over (order by k) as running from w qualify running > 0 order by k",
      "is not supported",
      tables,
    )
  }

  it should "refuse a QUALIFY on a scalar select" in {
    refused("select sum(i) from w qualify sum(i) > 0", "is not supported", tables)
  }

  it should "refuse a QUALIFY inside a derived table" in {
    refused(
      "select k, i from (select k, i from w qualify row_number() over (order by k) = 1) as s order by k",
      "is not supported",
      tables,
    )
  }

  it should "refuse a QUALIFY in a union arm" in {
    refused(
      "select k from w qualify row_number() over (order by k) = 1 union all select k from w",
      "is not supported",
      tables,
    )
  }

  it should "keep a plain select matching DuckDB without QUALIFY" in {
    agreePaths(
      "select k, i from w order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(-5)),
        Vector(Cell.Int32(2), Cell.Int32(-1)),
        Vector(Cell.Int32(3), Cell.Int32(2)),
        Vector(Cell.Int32(4), Cell.Int32(1)),
        Vector(Cell.Int32(5), Cell.Int32(-2)),
        Vector(Cell.Int32(6), Cell.Int32(3)),
        Vector(Cell.Int32(7), Cell.Int32(1)),
      ),
      tables,
    )
  }

  it should "keep window functions matching DuckDB without QUALIFY" in {
    val (columnar, _) =
      duckPaths(
        "select k, i, sum(i) over (order by k) as running from w order by k",
        tables,
      )
    columnar.map(_.headOption) shouldBe List(
      Some(Cell.Int32(1)),
      Some(Cell.Int32(2)),
      Some(Cell.Int32(3)),
      Some(Cell.Int32(4)),
      Some(Cell.Int32(5)),
      Some(Cell.Int32(6)),
      Some(Cell.Int32(7)),
    )
    columnar.lastOption shouldBe Some(Vector(Cell.Int32(7), Cell.Int32(1), Cell.Int64(-1)))
  }
