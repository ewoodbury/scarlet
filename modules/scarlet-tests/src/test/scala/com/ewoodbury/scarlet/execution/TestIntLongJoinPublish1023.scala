package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Int32 key / Int64 value joins against the DuckDB oracle through [[SqlQueryCheck.agreePaths]]
 * (optimize on and off, the row path, and the DuckDB oracle). These run through the columnar
 * int-long join kernels, whose shared output build (`publish` and `valueColumn`) lives in
 * `IntLongPublish` after the 1023 consolidation, with no behavior change. NULL keys, NULL longs,
 * duplicate keys, and an empty build side are included. Right and full outer joins are refused by
 * name, as pinned in `TestOuterJoinNulls960`.
 */
final class TestIntLongJoinPublish1023 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "a" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array(1, 2, 0, 3, 1), Array(true, true, false, true, true)),
        WideInput.nullableLongs(
          "v",
          Array(10L, 20L, 30L, 0L, 50L),
          Array(true, true, true, false, true),
        ),
      ),
      2,
    ),
    "b" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array(1, 1, 0, 4), Array(true, true, false, true)),
        WideInput.nullableLongs(
          "p",
          Array(100L, 200L, 300L, 400L),
          Array(true, true, false, true),
        ),
      ),
      2,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableLongs("p", Array.emptyLongArray, Array.emptyBooleanArray),
      ),
      2,
    ),
  )

  "left join" should "keep null keys and null longs apart from missing partners" in {
    val _ = agreePaths(
      "select a.k, a.v, b.p from a left join b on a.k = b.k order by a.k, a.v, b.p",
      List(
        Vector(Cell.Int32(1), Cell.Int64(10L), Cell.Int64(100L)),
        Vector(Cell.Int32(1), Cell.Int64(10L), Cell.Int64(200L)),
        Vector(Cell.Int32(1), Cell.Int64(50L), Cell.Int64(100L)),
        Vector(Cell.Int32(1), Cell.Int64(50L), Cell.Int64(200L)),
        Vector(Cell.Int32(2), Cell.Int64(20L), Cell.Null),
        Vector(Cell.Int32(3), Cell.Null, Cell.Null),
        Vector(Cell.Null, Cell.Int64(30L), Cell.Null),
      ),
      tables,
    )
  }

  "inner join" should "match only present keys" in {
    val _ = agreePaths(
      "select a.k, a.v, b.p from a join b on a.k = b.k order by a.k, a.v, b.p",
      List(
        Vector(Cell.Int32(1), Cell.Int64(10L), Cell.Int64(100L)),
        Vector(Cell.Int32(1), Cell.Int64(10L), Cell.Int64(200L)),
        Vector(Cell.Int32(1), Cell.Int64(50L), Cell.Int64(100L)),
        Vector(Cell.Int32(1), Cell.Int64(50L), Cell.Int64(200L)),
      ),
      tables,
    )
  }

  "left join" should "keep every probe row against an empty build side" in {
    val _ = agreePaths(
      "select a.k, a.v, e.p from a left join empty e on a.k = e.k order by a.k, a.v",
      List(
        Vector(Cell.Int32(1), Cell.Int64(10L), Cell.Null),
        Vector(Cell.Int32(1), Cell.Int64(50L), Cell.Null),
        Vector(Cell.Int32(2), Cell.Int64(20L), Cell.Null),
        Vector(Cell.Int32(3), Cell.Null, Cell.Null),
        Vector(Cell.Null, Cell.Int64(30L), Cell.Null),
      ),
      tables,
    )
  }

  "right join" should "be refused by name" in {
    // DuckDB returns (1, 10, 100), (1, 10, 200), (1, 50, 100), (1, 50, 200),
    // (null, null, 400), (null, null, null).
    refused(
      "select a.k, a.v, b.p from a right join b on a.k = b.k order by a.k, a.v, b.p",
      "JOIN is not supported",
      tables,
    )
  }

  "full outer join" should "be refused by name" in {
    // DuckDB returns the left-join rows plus (null, null, 400) and (null, null, null).
    refused(
      "select a.k, a.v, b.p from a full outer join b on a.k = b.k order by a.k, a.v, b.p",
      "JOIN is not supported",
      tables,
    )
  }
