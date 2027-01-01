package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1518: a repeated explicit select alias keeps its written name, as DuckDB does.
 * Correctness-sweep seed 1769 (`CorrectnessSweep` 1703–1802): Scarlet renamed the second `v2` to
 * `v22`. The rows always agreed; only the column name differed.
 */
final class TestDuplicateAliasNames1518 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(WideInput.ints("b", Array(-1, 0)), WideInput.ints("v", Array(1, 2))),
      2,
    ),
    "u" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k2", Array(-1)),
        WideInput.ints("a2", Array(1)),
        WideInput.ints("v2", Array(9)),
      ),
      2,
    ),
  )

  "a repeated explicit alias" should "keep its name on every path" in {
    duckPaths(
      "select u.v2 as v2, t.v as v, t.v as v2 from t left join u on t.b = u.k2 and t.v = u.a2 where t.b between -1 and -1",
      tables,
    )
  }

  "a repeated explicit alias in a group" should "keep its name" in {
    duckPaths(
      "select t.b as k, t.b as k, count(*) as c from t group by t.b order by 1",
      tables,
    )
  }
