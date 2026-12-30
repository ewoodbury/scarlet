package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1043: `UNION`, `UNION ALL`, `INTERSECT`, `EXCEPT`, and their ALL forms, inside CTEs
 * and derived tables, followed by joins, GROUP BY, and fully determined ORDER BY, against the
 * DuckDB oracle through [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, and the
 * DuckDB oracle). NULL rows and duplicates are included: set operations treat NULLs as equal and
 * `UNION`/`INTERSECT`/`EXCEPT` deduplicate, while the ALL forms keep multiplicity.
 */
final class TestSetOpsCtes1043 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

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

  "UNION in a CTE" should "deduplicate, treating NULLs as equal" in {
    val _ = agreePaths(
      "with u as (select k from a union select k from b) select k from u order by k",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(4)),
        Vector(Cell.Null),
      ),
      tables,
    )
  }

  "UNION ALL in a CTE" should "keep duplicates" in {
    val _ = agreePaths(
      "with u as (select k from a union all select k from b) select k from u order by k",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(4)),
        Vector(Cell.Null),
        Vector(Cell.Null),
      ),
      tables,
    )
  }

  "INTERSECT in a CTE" should "keep only common keys, including NULL" in {
    val _ = agreePaths(
      "with u as (select k from a intersect select k from b) select k from u order by k",
      List(Vector(Cell.Int32(1)), Vector(Cell.Null)),
      tables,
    )
  }

  "EXCEPT in a CTE" should "drop keys present on the right" in {
    val _ = agreePaths(
      "with u as (select k from a except select k from b) select k from u order by k",
      List(Vector(Cell.Int32(2)), Vector(Cell.Int32(3))),
      tables,
    )
  }

  "UNION in a CTE" should "group by the deduplicated keys" in {
    val _ = agreePaths(
      "with u as (select k from a union select k from b) select k, count(*) from u group by k order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1)),
        Vector(Cell.Int32(2), Cell.Int64(1)),
        Vector(Cell.Int32(3), Cell.Int64(1)),
        Vector(Cell.Int32(4), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
      tables,
    )
  }

  "UNION ALL in a CTE" should "count multiplicity by key" in {
    val _ = agreePaths(
      "with u as (select k from a union all select k from b) select k, count(*) from u group by k order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(4)),
        Vector(Cell.Int32(2), Cell.Int64(1)),
        Vector(Cell.Int32(3), Cell.Int64(1)),
        Vector(Cell.Int32(4), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(2)),
      ),
      tables,
    )
  }

  "UNION in a CTE" should "join on the deduplicated keys" in {
    val _ = agreePaths(
      "with u as (select k from a union select k from b) select u.k, b.w from u join b on u.k = b.k order by u.k, b.w",
      List(
        Vector(Cell.Int32(1), Cell.Int32(100)),
        Vector(Cell.Int32(1), Cell.Int32(200)),
        Vector(Cell.Int32(4), Cell.Int32(400)),
      ),
      tables,
    )
  }

  "UNION in a derived table" should "deduplicate" in {
    val _ = agreePaths(
      "select q.k from (select k from a union select k from b) q order by q.k",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(4)),
        Vector(Cell.Null),
      ),
      tables,
    )
  }

  "INTERSECT ALL" should "keep the smaller multiplicity" in {
    val _ = agreePaths(
      "with u as (select k from a intersect all select k from b) select k from u order by k",
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(1)), Vector(Cell.Null)),
      tables,
    )
  }

  "EXCEPT ALL" should "subtract multiplicity" in {
    val _ = agreePaths(
      "with u as (select k from a except all select k from b) select k from u order by k",
      List(Vector(Cell.Int32(2)), Vector(Cell.Int32(3))),
      tables,
    )
  }

  "UNION of two columns" should "deduplicate pairs, keeping NULLs distinct by value" in {
    val _ = agreePaths(
      "with u as (select k, v from a union select k, w from b) select k, v from u order by k, v",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(1), Cell.Int32(50)),
        Vector(Cell.Int32(1), Cell.Int32(100)),
        Vector(Cell.Int32(1), Cell.Int32(200)),
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Int32(400)),
        Vector(Cell.Null, Cell.Int32(30)),
        Vector(Cell.Null, Cell.Null),
      ),
      tables,
    )
  }

  "UNION with an empty side" should "publish the other side" in {
    val _ = agreePaths(
      "with u as (select k from empty union select k from b) select k from u order by k",
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(4)), Vector(Cell.Null)),
      tables,
    )
  }

  "UNION in a CTE" should "filter after deduplication" in {
    val _ = agreePaths(
      "with u as (select k from a union select k from b) select k from u where k > 1 order by k",
      List(Vector(Cell.Int32(2)), Vector(Cell.Int32(3)), Vector(Cell.Int32(4))),
      tables,
    )
  }

  "UNION ALL in a derived table" should "count multiplicity by key" in {
    val _ = agreePaths(
      "select q.k, count(*) from (select k from a union all select k from b) q group by q.k order by q.k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(4)),
        Vector(Cell.Int32(2), Cell.Int64(1)),
        Vector(Cell.Int32(3), Cell.Int64(1)),
        Vector(Cell.Int32(4), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(2)),
      ),
      tables,
    )
  }

  "a bare UNION" should "deduplicate" in {
    val _ = agreePaths(
      "select k from a union select k from b order by k",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(4)),
        Vector(Cell.Null),
      ),
      tables,
    )
  }

  "UNION in a CTE" should "order descending with NULLs last" in {
    val _ = agreePaths(
      "with u as (select k from a union select k from b) select k from u order by k desc",
      List(
        Vector(Cell.Int32(4)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(1)),
        Vector(Cell.Null),
      ),
      tables,
    )
  }

  "INTERSECT of two columns" should "keep only pairs present on both sides" in {
    val _ = agreePaths(
      "with u as (select k, v from a intersect select k, w from b) select k, v from u order by k, v",
      List.empty,
      tables,
    )
  }

  "UNION ALL in a CTE" should "filter after keeping duplicates" in {
    val _ = agreePaths(
      "with u as (select k from a union all select k from b) select k from u where k = 1 order by k",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(1)),
      ),
      tables,
    )
  }
