package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Int32 key / Int32 value joins against the DuckDB oracle through [[SqlQueryCheck.agreePaths]]
 * (optimize on and off, the row path, and the DuckDB oracle). These run through the columnar int
 * hash-join kernels, whose open build table (`Int32Build`) lives in `HashJoinInt32Build` after the
 * 1029 split, with no behavior change. NULL keys, NULL values, duplicate keys, and an empty build
 * side are included.
 */
final class TestHashJoinSplit1029 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "a" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array(1, 2, 0, 3, 1), Array(true, true, false, true, true)),
        WideInput.nullableInts("v", Array(10, 20, 30, 0, 50), Array(true, true, true, false, true)),
      ),
      2,
    ),
    "b" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array(1, 1, 0, 4), Array(true, true, false, true)),
        WideInput.nullableInts("w", Array(100, 200, 300, 400), Array(true, true, false, true)),
      ),
      2,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableInts("w", Array.emptyIntArray, Array.emptyBooleanArray),
      ),
      2,
    ),
  )

  "inner join" should "match only present keys" in {
    val _ = agreePaths(
      "select a.k, a.v, b.w from a join b on a.k = b.k order by a.k, a.v, b.w",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(100)),
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(200)),
        Vector(Cell.Int32(1), Cell.Int32(50), Cell.Int32(100)),
        Vector(Cell.Int32(1), Cell.Int32(50), Cell.Int32(200)),
      ),
      tables,
    )
  }

  "left join" should "keep null keys and null values apart from missing partners" in {
    val _ = agreePaths(
      "select a.k, a.v, b.w from a left join b on a.k = b.k order by a.k, a.v, b.w",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(100)),
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(200)),
        Vector(Cell.Int32(1), Cell.Int32(50), Cell.Int32(100)),
        Vector(Cell.Int32(1), Cell.Int32(50), Cell.Int32(200)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Null),
        Vector(Cell.Int32(3), Cell.Null, Cell.Null),
        Vector(Cell.Null, Cell.Int32(30), Cell.Null),
      ),
      tables,
    )
  }

  "left join" should "keep every probe row against an empty build side" in {
    val _ = agreePaths(
      "select a.k, a.v, e.w from a left join empty e on a.k = e.k order by a.k, a.v",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Null),
        Vector(Cell.Int32(1), Cell.Int32(50), Cell.Null),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Null),
        Vector(Cell.Int32(3), Cell.Null, Cell.Null),
        Vector(Cell.Null, Cell.Int32(30), Cell.Null),
      ),
      tables,
    )
  }
