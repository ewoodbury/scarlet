package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1079: three-level nested derived tables and CTEs with aggregates at each level,
 * filters on aggregates from inner levels, and nested results joined back to a base table, against
 * the DuckDB oracle through [[SqlQueryCheck.agreePaths]]. Keys include NULLs and duplicates, and
 * empty inputs are included. An ungrouped global aggregate in a derived table and a derived table
 * without an alias are refused by name; those pins record DuckDB's expected rows.
 */
final class TestNestedDerivedTables1079 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts(
          "k",
          Array(1, 1, 2, 2, 3, 3, 0),
          Array(true, true, true, true, true, true, false),
        ),
        WideInput.nullableInts(
          "v",
          Array(10, 20, 30, 0, 50, 60, 70),
          Array(true, true, true, false, true, true, true),
        ),
      ),
      2,
    ),
    "u" -> DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", Array(1, 2, 4)), WideInput.ints("w", Array(100, 200, 400))),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableInts("v", Array.emptyIntArray, Array.emptyBooleanArray),
      ),
      1,
    ),
  )

  private val level1: List[Vector[Cell]] = List(
    Vector(Cell.Int32(1), Cell.Int64(30)),
    Vector(Cell.Int32(2), Cell.Int64(30)),
    Vector(Cell.Int32(3), Cell.Int64(110)),
    Vector(Cell.Null, Cell.Int64(70)),
  )

  "a grouped derived table" should "aggregate once" in {
    val _ = agreePaths(
      "select k, sum(v) as tot from t group by k order by k",
      level1,
      tables,
    )
  }

  "a two-level derived table" should "re-aggregate the inner sums" in {
    val _ = agreePaths(
      "select k, sum(tot) from (select k, sum(v) as tot from t group by k) q group by k order by k",
      level1,
      tables,
    )
  }

  "a three-level derived table" should "re-aggregate at every level" in {
    val _ = agreePaths(
      "select k, sum(tot) from (select k, sum(tot) as tot from (select k, sum(v) as tot from t group by k) q group by k) r group by k order by k",
      level1,
      tables,
    )
  }

  "a three-level derived table" should "count the re-aggregated rows" in {
    val _ = agreePaths(
      "select k, count(*) from (select k, sum(tot) as tot from (select k, sum(v) as tot from t group by k) q group by k) r group by k order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1)),
        Vector(Cell.Int32(2), Cell.Int64(1)),
        Vector(Cell.Int32(3), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
      tables,
    )
  }

  "a filter on an inner aggregate" should "keep only the large groups" in {
    val _ = agreePaths(
      "select k, tot from (select k, sum(v) as tot from t group by k) q where tot > 50 order by k",
      List(Vector(Cell.Int32(3), Cell.Int64(110)), Vector(Cell.Null, Cell.Int64(70))),
      tables,
    )
  }

  "a filter on a second-level aggregate" should "keep only the large groups" in {
    val _ = agreePaths(
      "select k, tot from (select k, sum(tot) as tot from (select k, sum(v) as tot from t group by k) q group by k) r where tot > 50 order by k",
      List(Vector(Cell.Int32(3), Cell.Int64(110)), Vector(Cell.Null, Cell.Int64(70))),
      tables,
    )
  }

  "a derived table joined back to a base table" should "keep the matched keys" in {
    val _ = agreePaths(
      "select q.k, q.tot, u.w from (select k, sum(v) as tot from t group by k) q join u on q.k = u.k order by q.k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(30), Cell.Int32(100)),
        Vector(Cell.Int32(2), Cell.Int64(30), Cell.Int32(200)),
      ),
      tables,
    )
  }

  "a derived table left-joined back to a base table" should "null-extend the unmatched keys" in {
    val _ = agreePaths(
      "select q.k, q.tot, u.w from (select k, sum(v) as tot from t group by k) q left join u on q.k = u.k order by q.k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(30), Cell.Int32(100)),
        Vector(Cell.Int32(2), Cell.Int64(30), Cell.Int32(200)),
        Vector(Cell.Int32(3), Cell.Int64(110), Cell.Null),
        Vector(Cell.Null, Cell.Int64(70), Cell.Null),
      ),
      tables,
    )
  }

  "a three-level derived table joined back" should "keep the matched keys" in {
    val _ = agreePaths(
      "select r.k, r.tot, u.w from (select k, sum(tot) as tot from (select k, sum(v) as tot from t group by k) q group by k) r join u on r.k = u.k order by r.k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(30), Cell.Int32(100)),
        Vector(Cell.Int32(2), Cell.Int64(30), Cell.Int32(200)),
      ),
      tables,
    )
  }

  "three nested CTEs" should "aggregate at every level" in {
    val _ = agreePaths(
      "with a as (select k, sum(v) as tot from t group by k), b as (select k, sum(tot) as tot from a group by k), c as (select k, sum(tot) as tot from b group by k) select k, tot from c order by k",
      level1,
      tables,
    )
  }

  "a CTE filtered on its aggregate" should "keep only the large groups" in {
    val _ = agreePaths(
      "with a as (select k, sum(v) as tot from t group by k) select k, tot from a where tot > 50 order by k",
      List(Vector(Cell.Int32(3), Cell.Int64(110)), Vector(Cell.Null, Cell.Int64(70))),
      tables,
    )
  }

  "a CTE joined back to a base table" should "keep the matched keys" in {
    val _ = agreePaths(
      "with a as (select k, sum(v) as tot from t group by k) select a.k, a.tot, u.w from a join u on a.k = u.k order by a.k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(30), Cell.Int32(100)),
        Vector(Cell.Int32(2), Cell.Int64(30), Cell.Int32(200)),
      ),
      tables,
    )
  }

  "an inner filter inside a derived table" should "restrict the rows before aggregating" in {
    val _ = agreePaths(
      "select k, sum(v) as tot from (select k, v from t where v > 15) s group by k order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(20)),
        Vector(Cell.Int32(2), Cell.Int64(30)),
        Vector(Cell.Int32(3), Cell.Int64(110)),
        Vector(Cell.Null, Cell.Int64(70)),
      ),
      tables,
    )
  }

  "an empty derived table" should "publish nothing" in {
    val _ = agreePaths(
      "select k, sum(v) from (select k, v from empty) e group by k order by k",
      List.empty,
      tables,
    )
  }

  "an empty three-level derived table" should "publish nothing" in {
    val _ = agreePaths(
      "select k, sum(tot) from (select k, sum(tot) as tot from (select k, sum(v) as tot from empty group by k) q group by k) r group by k order by k",
      List.empty,
      tables,
    )
  }

  "min and max over a derived table" should "find the smallest and largest sums" in {
    val _ = agreePaths(
      "select min(tot), max(tot) from (select k, sum(v) as tot from t group by k) q",
      List(Vector(Cell.Int64(30), Cell.Int64(110))),
      tables,
    )
  }

  "avg over a derived table" should "average the inner sums" in {
    val _ = agreePaths(
      "select avg(tot) from (select k, sum(v) as tot from t group by k) q",
      List(Vector(Cell.Float64(60.0))),
      tables,
    )
  }

  "count distinct over a derived table" should "deduplicate the inner sums" in {
    val _ = agreePaths(
      "select count(distinct tot), count(*) from (select k, sum(v) as tot from t group by k) q",
      List(Vector(Cell.Int64(3), Cell.Int64(4))),
      tables,
    )
  }

  "HAVING over a second-level aggregate" should "keep only the large groups" in {
    val _ = agreePaths(
      "select k, sum(tot) as tot from (select k, sum(v) as tot from t group by k) q group by k having sum(tot) > 50 order by k",
      List(Vector(Cell.Int32(3), Cell.Int64(110)), Vector(Cell.Null, Cell.Int64(70))),
      tables,
    )
  }

  "a plain three-level derived table" should "pass the rows through" in {
    val _ = agreePaths(
      "select k, v from (select k, v from (select k, v from t) q) r order by k, v",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(1), Cell.Int32(20)),
        Vector(Cell.Int32(2), Cell.Int32(30)),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Int32(50)),
        Vector(Cell.Int32(3), Cell.Int32(60)),
        Vector(Cell.Null, Cell.Int32(70)),
      ),
      tables,
    )
  }

  "count over a derived table" should "count one row per key" in {
    val _ = agreePaths(
      "select k, count(*) from (select k, sum(v) as tot from t group by k) q group by k order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1)),
        Vector(Cell.Int32(2), Cell.Int64(1)),
        Vector(Cell.Int32(3), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
      tables,
    )
  }

  "two derived tables joined" should "match on the shared key" in {
    val _ = agreePaths(
      "select a.k, a.tot, b.cnt from (select k, sum(v) as tot from t group by k) a join (select k, count(*) as cnt from t group by k) b on a.k = b.k order by a.k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(30), Cell.Int64(2)),
        Vector(Cell.Int32(2), Cell.Int64(30), Cell.Int64(2)),
        Vector(Cell.Int32(3), Cell.Int64(110), Cell.Int64(2)),
      ),
      tables,
    )
  }

  "a UNION ALL inside a derived table" should "aggregate over both sides" in {
    val _ = agreePaths(
      "select k, sum(v) as tot from (select k, v from t union all select k, w from u) q group by k order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(130)),
        Vector(Cell.Int32(2), Cell.Int64(230)),
        Vector(Cell.Int32(3), Cell.Int64(110)),
        Vector(Cell.Int32(4), Cell.Int64(400)),
        Vector(Cell.Null, Cell.Int64(70)),
      ),
      tables,
    )
  }

  "a window over a derived table" should "rank the inner rows" in {
    val _ = agreePaths(
      "select k, rank() over (order by v) from (select k, v from t) q order by k, v",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1)),
        Vector(Cell.Int32(1), Cell.Int64(2)),
        Vector(Cell.Int32(2), Cell.Int64(3)),
        Vector(Cell.Int32(2), Cell.Int64(7)),
        Vector(Cell.Int32(3), Cell.Int64(4)),
        Vector(Cell.Int32(3), Cell.Int64(5)),
        Vector(Cell.Null, Cell.Int64(6)),
      ),
      tables,
    )
  }

  "DISTINCT over a derived table" should "deduplicate the keys" in {
    val _ = agreePaths(
      "select distinct k from (select k, v from t) q order by k",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Null),
      ),
      tables,
    )
  }

  "LIMIT inside a derived table" should "keep the first rows" in {
    val _ = agreePaths(
      "select k, v from (select k, v from t order by v limit 3) q order by k, v",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(1), Cell.Int32(20)),
        Vector(Cell.Int32(2), Cell.Int32(30)),
      ),
      tables,
    )
  }

  "an ungrouped global aggregate in a derived table" should "be refused by name" in {
    // DuckDB: (240).
    refused(
      "select tot from (select sum(v) as tot from t) q",
      "a parenthesized query is not supported",
      tables,
    )
  }

  "a derived table without an alias" should "be refused by name" in {
    // DuckDB: (1, 10), (1, 20), (2, 30), (2, Null), (3, 50), (3, 60), (Null, 70).
    refused(
      "select k, v from (select k, v from t)",
      "a parenthesized query is not supported",
      tables,
    )
  }
