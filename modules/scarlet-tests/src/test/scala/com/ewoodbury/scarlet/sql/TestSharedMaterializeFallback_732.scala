package com.ewoodbury.scarlet.sql

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.{SqlBatch, SqlQueryCheck}
import com.ewoodbury.scarlet.sql.internal.SqlShared

/**
 * `SqlShared.materialize` on a bare column source takes the fallback rebuild (there is no
 * `RelOp` for `executeWideInputs` to lower). Strings, decimals, and nulls must survive the
 * rebuild, including across partitions and on empty input, and a shared CTE used twice must
 * agree on the optimize on/off, columnar, row, and DuckDB paths.
 */
final class TestSharedMaterializeFallback_732
    extends AnyFlatSpec
    with SqlBatch
    with SqlQueryCheck:

  private val inputs = Vector(
    WideInput.nullableStrings(
      "name",
      Array("pear", "apple", "fig", "banana", ""),
      Array(true, true, false, true, true),
    ),
    WideInput.ints("qty", Array(10, 30, 20, 40, 5)),
    WideInput.nullableDecimals(
      "price",
      10,
      2,
      Array(150L, 900L, 0L, 275L, 40L),
      Array(true, true, false, true, true),
    ),
  )

  private def cellsOf(rows: Dataset[Row]): List[Vector[Cell]] =
    rows.collect().toList.map(_.cells)

  "materialize on a bare source" should "rebuild strings, decimals, and nulls across partitions" in {
    val source = DatasetPlans.ofColumns(inputs, 2)
    cellsOf(SqlShared.materialize(source)).shouldBe(cellsOf(source))
  }

  it should "rebuild an empty result" in {
    val empty = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableStrings("name", Array.empty[String], Array.emptyBooleanArray),
        WideInput.ints("qty", Array.emptyIntArray),
        WideInput.nullableDecimals("price", 10, 2, Array.emptyLongArray, Array.emptyBooleanArray),
      ),
      2,
    )
    cellsOf(SqlShared.materialize(empty)).shouldBe(cellsOf(empty))
  }

  "a shared CTE" should "agree across paths" in {
    duckPaths(
      "with top as (select name, qty, price from t) select a.name, a.qty, a.price, b.price " +
        "as bprice from top a join top b on a.qty = b.qty order by a.qty desc",
      Map("t" -> DatasetPlans.ofColumns(inputs, 2)),
    )
  }
