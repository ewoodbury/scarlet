package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 967: correlated `EXISTS`/`IN` subqueries against the DuckDB oracle through
 * [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, and the DuckDB oracle):
 * one-column correlation (including against an empty inner side and under an outer `GROUP BY`),
 * `IN`/`NOT IN` with NULLs in the inner side. Multi-column correlation and inner
 * `GROUP BY`/`HAVING` are refused by name (`exists needs one outer column`, `in needs one key`,
 * `that SQL syntax is not supported`) and are pinned with `refused` and recorded in the
 * assignment's Results rather than dropped. NULLs, empty inputs, and duplicate keys are included.
 */
final class TestCorrelatedMulti967 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "p" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts(
          "grp",
          Array(1, 1, 2, 0, 1, 3, 2),
          Array(true, true, true, false, true, true, true),
        ),
        WideInput.nullableInts("v", Array(10, 20, 10, 10, 30, 10, 20), Array.fill(7)(true)),
      ),
      1,
    ),
    "q" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts(
          "grp",
          Array(1, 1, 2, 0, 1, 2, 2),
          Array(true, true, true, false, true, true, true),
        ),
        WideInput.nullableInts(
          "v",
          Array(10, 10, 10, 10, 40, 20, 0),
          Array(true, true, true, true, true, true, false),
        ),
        WideInput.nullableInts("w", Array(100, 200, 300, 400, 500, 600, 700), Array.fill(7)(true)),
      ),
      1,
    ),
    "r" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts(
          "grp",
          Array(1, 1, 2, 1, 0, 2),
          Array(true, true, true, true, false, true),
        ),
        WideInput.nullableInts("v", Array(10, 10, 10, 20, 10, 20), Array.fill(6)(true)),
        WideInput.nullableInts("amt", Array(5, 7, 3, 1, 9, 2), Array.fill(6)(true)),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("grp", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableInts("v", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableInts("w", Array.emptyIntArray, Array.emptyBooleanArray),
      ),
      1,
    ),
  )

  "exists" should "match on one correlated column" in {
    val _ = agreePaths(
      "select p.grp, p.v from p where exists " +
        "(select 1 from q where q.grp = p.grp) order by p.grp, p.v",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(1), Cell.Int32(20)),
        Vector(Cell.Int32(1), Cell.Int32(30)),
        Vector(Cell.Int32(2), Cell.Int32(10)),
        Vector(Cell.Int32(2), Cell.Int32(20)),
      ),
      tables,
    )
  }

  "not exists" should "match on one correlated column, null group included" in {
    val _ = agreePaths(
      "select p.grp, p.v from p where not exists " +
        "(select 1 from q where q.grp = p.grp) order by p.grp, p.v",
      List(
        Vector(Cell.Int32(3), Cell.Int32(10)),
        Vector(Cell.Null, Cell.Int32(10)),
      ),
      tables,
    )
  }

  "exists" should "keep no rows against an empty inner side" in {
    val _ = agreePaths(
      "select p.grp, p.v from p where exists " +
        "(select 1 from empty where empty.grp = p.grp) order by p.grp, p.v",
      List.empty,
      tables,
    )
  }

  "not exists" should "keep every row against an empty inner side" in {
    val _ = agreePaths(
      "select p.grp, p.v from p where not exists " +
        "(select 1 from empty where empty.grp = p.grp) order by p.grp, p.v",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(1), Cell.Int32(20)),
        Vector(Cell.Int32(1), Cell.Int32(30)),
        Vector(Cell.Int32(2), Cell.Int32(10)),
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(3), Cell.Int32(10)),
        Vector(Cell.Null, Cell.Int32(10)),
      ),
      tables,
    )
  }

  "exists" should "refuse two correlated columns" in {
    // DuckDB returns (1, 10), (2, 10), (2, 20); SqlFrom.existsFrame only
    // admits one outer column. Recorded in Results.
    refused(
      "select p.grp, p.v from p where exists " +
        "(select 1 from q where q.grp = p.grp and q.v = p.v) order by p.grp, p.v",
      "exists needs one outer column",
      tables,
    )
  }

  "not exists" should "refuse two correlated columns" in {
    // DuckDB returns (1, 20), (1, 30), (3, 10), (null, 10). Recorded in Results.
    refused(
      "select p.grp, p.v from p where not exists " +
        "(select 1 from q where q.grp = p.grp and q.v = p.v) order by p.grp, p.v",
      "exists needs one outer column",
      tables,
    )
  }

  "exists" should "refuse an inner group by and having" in {
    // DuckDB returns (1, 10) only: only (grp 1, v 10) has count(*) >= 2
    // in r. SqlFrom.existsFrame refuses GROUP BY/HAVING. Recorded in Results.
    refused(
      "select p.grp, p.v from p where exists " +
        "(select 1 from r where r.grp = p.grp and r.v = p.v " +
        "group by r.grp, r.v having count(*) >= 2) order by p.grp, p.v",
      "that SQL syntax is not supported",
      tables,
    )
  }

  "exists" should "refuse an inner group by and having sum" in {
    // DuckDB returns (1, 10) only: sum(amt) > 10 holds only for (1, 10)
    // in r. Recorded in Results.
    refused(
      "select p.grp, p.v from p where exists " +
        "(select 1 from r where r.grp = p.grp and r.v = p.v " +
        "group by r.grp, r.v having sum(amt) > 10) order by p.grp, p.v",
      "that SQL syntax is not supported",
      tables,
    )
  }

  "group by" should "count rows passing a one-column exists" in {
    val _ = agreePaths(
      "select p.grp as g, count(*) as n from p where exists " +
        "(select 1 from q where q.grp = p.grp) group by g order by g",
      List(
        Vector(Cell.Int32(1), Cell.Int64(3L)),
        Vector(Cell.Int32(2), Cell.Int64(2L)),
      ),
      tables,
    )
  }

  "group by" should "refuse two correlated columns in exists" in {
    // DuckDB returns (1, 1), (2, 2). Recorded in Results.
    refused(
      "select p.grp as g, count(*) as n from p where exists " +
        "(select 1 from q where q.grp = p.grp and q.v = p.v) group by g order by g",
      "exists needs one outer column",
      tables,
    )
  }

  "in" should "keep rows whose value is in the correlated inner side" in {
    // (2, 20) matches a non-null inner value, so the inner null does not
    // make it unknown.
    val _ = agreePaths(
      "select p.grp, p.v from p where p.v in " +
        "(select v from q where q.grp = p.grp) order by p.grp, p.v",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(2), Cell.Int32(10)),
        Vector(Cell.Int32(2), Cell.Int32(20)),
      ),
      tables,
    )
  }

  "not in" should "treat an inner null as unknown, not as a mismatch" in {
    // grp 2's inner side holds a null v, so every grp-2 row is unknown and
    // drops out; grp 1 and grp 3 have no such row.
    val _ = agreePaths(
      "select p.grp, p.v from p where p.v not in " +
        "(select v from q where q.grp = p.grp) order by p.grp, p.v",
      List(
        Vector(Cell.Int32(1), Cell.Int32(20)),
        Vector(Cell.Int32(1), Cell.Int32(30)),
        Vector(Cell.Int32(3), Cell.Int32(10)),
        Vector(Cell.Null, Cell.Int32(10)),
      ),
      tables,
    )
  }

  "in" should "refuse two correlated columns through a third column" in {
    // DuckDB returns no rows (p.v never equals a q.w for the matching
    // (grp, v) pair). SqlSubquery.plainMembership only admits one key.
    // Recorded in Results.
    refused(
      "select p.grp, p.v from p where p.v in " +
        "(select w from q where q.grp = p.grp and q.v = p.v) order by p.grp, p.v",
      "in needs one key",
      tables,
    )
  }

  "in" should "refuse an inner group by" in {
    // DuckDB returns (1, 10), (1, 20), (2, 10), (2, 20). Recorded in Results.
    refused(
      "select p.grp, p.v from p where p.v in " +
        "(select v from r where r.grp = p.grp group by r.grp, r.v having count(*) >= 1) " +
        "order by p.grp, p.v",
      "in needs one key",
      tables,
    )
  }

  "not in" should "keep rows against an empty inner side" in {
    val _ = agreePaths(
      "select p.grp, p.v from p where p.v not in " +
        "(select v from empty where empty.grp = p.grp) order by p.grp, p.v",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(1), Cell.Int32(20)),
        Vector(Cell.Int32(1), Cell.Int32(30)),
        Vector(Cell.Int32(2), Cell.Int32(10)),
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(3), Cell.Int32(10)),
        Vector(Cell.Null, Cell.Int32(10)),
      ),
      tables,
    )
  }
