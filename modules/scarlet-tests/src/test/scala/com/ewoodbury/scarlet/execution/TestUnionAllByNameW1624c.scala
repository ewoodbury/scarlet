package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment W1624c, from `setops/test_union_all_by_name.test` record 27.
 *
 * `UNION ALL BY NAME` does not parse: JSQLParser stops on `BY`. A positional union would move
 * values, so the statement stays a named refusal. Record 27 is `SELECT * FROM new_table` after
 * DuckDB stores that union. The sweep's last `0` is the harness packing nulls to the front of
 * column `z`. These rows are the DuckDB result, nulls in place.
 */
final class TestUnionAllByNameW1624c extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val sides: Map[String, Dataset[Row]] =
    Map(
      "t1" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("x", Array(3, 1)),
          WideInput.ints("y", Array(3, 1)),
        ),
      ),
      "t2" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("y", Array(2, 4)),
          WideInput.ints("z", Array(2, 4)),
        ),
      ),
    )

  private val stored: Map[String, Dataset[Row]] =
    Map(
      "new_table" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts("x", Array(3, 1, 0, 0), Array(true, true, false, false)),
          WideInput.ints("y", Array(3, 1, 2, 4)),
          WideInput.nullableInts("z", Array(0, 0, 2, 4), Array(false, false, true, true)),
        ),
      ),
    )

  "setops/test_union_all_by_name.test" should "refuse UNION ALL BY NAME by name" in {
    refused(
      "select x, y from t1 union all by name select y, z from t2",
      "BY",
      sides,
    )
  }

  it should "keep the stored nulls and the trailing values" in {
    val _ = duckPaths("select * from new_table", stored)
  }
