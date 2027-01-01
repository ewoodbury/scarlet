package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * CASE, COALESCE, and arithmetic in join `ON` clauses, verified with [[SqlQueryCheck.agreePaths]]
 * (optimize on and off, the row path, and the DuckDB oracle) for the joins the binder can build: a
 * plain column key with one-sided `BETWEEN`, inequality, and arithmetic comparison filters. An
 * inner join on a CASE, COALESCE, or arithmetic expression agrees with DuckDB as well. A key that
 * the join binder refuses is pinned by name. Nulls, empty inputs, and duplicate keys are included.
 *
 * The agree queries select at most one of the two key columns: the binder drops the right key of
 * an inner join and reads a later reference back through the surviving left key, so selecting both
 * keys resolves to the same ordinal twice, which the project refuses. That limitation lives in
 * `SqlFrom` (lead-owned) and `SqlConvert`, outside this assignment's `SqlRel`/`SqlBetween` scope;
 * it is recorded in the assignment's `## Results`.
 */
class TestCaseJoinKeys974 extends AnyFlatSpec with SqlQueryCheck:

  "inner join on a plain key" should "match duplicates and drop null keys" in {
    val _ = agreePaths(
      "select a.id, a.tag, b.rtag from l as a join r as b on a.id = b.rid order by a.id, a.tag, b.rtag",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("one"), Cell.Utf8("one")),
        Vector(Cell.Int32(2), Cell.Utf8("five"), Cell.Utf8("six")),
        Vector(Cell.Int32(2), Cell.Utf8("five"), Cell.Utf8("two")),
        Vector(Cell.Int32(2), Cell.Utf8("two"), Cell.Utf8("six")),
        Vector(Cell.Int32(2), Cell.Utf8("two"), Cell.Utf8("two")),
        Vector(Cell.Int32(3), Cell.Utf8("four"), Cell.Utf8("three")),
      ),
      tables,
    )
  }

  "inner join selecting only the right key" should "read it back through the left key" in {
    val _ = agreePaths(
      "select b.rid, a.tag, b.rtag from l as a join r as b on a.id = b.rid order by a.id, a.tag, b.rtag",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("one"), Cell.Utf8("one")),
        Vector(Cell.Int32(2), Cell.Utf8("five"), Cell.Utf8("six")),
        Vector(Cell.Int32(2), Cell.Utf8("five"), Cell.Utf8("two")),
        Vector(Cell.Int32(2), Cell.Utf8("two"), Cell.Utf8("six")),
        Vector(Cell.Int32(2), Cell.Utf8("two"), Cell.Utf8("two")),
        Vector(Cell.Int32(3), Cell.Utf8("four"), Cell.Utf8("three")),
      ),
      tables,
    )
  }

  "left join on a plain key" should "pad unmatched and null-keyed rows" in {
    val _ = agreePaths(
      "select a.id, a.tag, b.rtag from l as a left join r as b on a.id = b.rid order by a.id, a.tag, b.rtag",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("one"), Cell.Utf8("one")),
        Vector(Cell.Int32(2), Cell.Utf8("five"), Cell.Utf8("six")),
        Vector(Cell.Int32(2), Cell.Utf8("five"), Cell.Utf8("two")),
        Vector(Cell.Int32(2), Cell.Utf8("two"), Cell.Utf8("six")),
        Vector(Cell.Int32(2), Cell.Utf8("two"), Cell.Utf8("two")),
        Vector(Cell.Int32(3), Cell.Utf8("four"), Cell.Utf8("three")),
        Vector(Cell.Int32(4), Cell.Utf8("seven"), Cell.Null),
        Vector(Cell.Null, Cell.Utf8("three"), Cell.Null),
        Vector(Cell.Null, Cell.Null, Cell.Null),
      ),
      tables,
    )
  }

  "inner join with a BETWEEN filter on the right side" should "keep only the in-range matches" in {
    val _ = agreePaths(
      "select a.id, a.tag, b.rtag from l as a join r as b on a.id = b.rid and b.rlg between 10 and 30 order by a.id, a.tag, b.rtag",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("one"), Cell.Utf8("one")),
        Vector(Cell.Int32(2), Cell.Utf8("five"), Cell.Utf8("six")),
        Vector(Cell.Int32(2), Cell.Utf8("two"), Cell.Utf8("six")),
        Vector(Cell.Int32(3), Cell.Utf8("four"), Cell.Utf8("three")),
      ),
      tables,
    )
  }

  "left join with a BETWEEN filter on the right side" should "pad rows whose only matches are out of range" in {
    val _ = agreePaths(
      "select a.id, a.tag, b.rtag from l as a left join r as b on a.id = b.rid and b.rlg between 10 and 30 order by a.id, a.tag, b.rtag",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("one"), Cell.Utf8("one")),
        Vector(Cell.Int32(2), Cell.Utf8("five"), Cell.Utf8("six")),
        Vector(Cell.Int32(2), Cell.Utf8("two"), Cell.Utf8("six")),
        Vector(Cell.Int32(3), Cell.Utf8("four"), Cell.Utf8("three")),
        Vector(Cell.Int32(4), Cell.Utf8("seven"), Cell.Null),
        Vector(Cell.Null, Cell.Utf8("three"), Cell.Null),
        Vector(Cell.Null, Cell.Null, Cell.Null),
      ),
      tables,
    )
  }

  "inner join with a BETWEEN filter on the left side" should "filter before matching" in {
    val _ = agreePaths(
      "select a.id, a.tag, b.rtag from l as a join r as b on a.id = b.rid and a.lg between 20 and 40 order by a.id, a.tag, b.rtag",
      List(
        Vector(Cell.Int32(2), Cell.Utf8("five"), Cell.Utf8("six")),
        Vector(Cell.Int32(2), Cell.Utf8("five"), Cell.Utf8("two")),
        Vector(Cell.Int32(2), Cell.Utf8("two"), Cell.Utf8("six")),
        Vector(Cell.Int32(2), Cell.Utf8("two"), Cell.Utf8("two")),
      ),
      tables,
    )
  }

  "left join with an inequality filter on the right side" should "pad rows with no in-range match" in {
    val _ = agreePaths(
      "select a.id, a.tag, b.rtag from l as a left join r as b on a.id = b.rid and b.rlg >= 30 order by a.id, a.tag, b.rtag",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("one"), Cell.Null),
        Vector(Cell.Int32(2), Cell.Utf8("five"), Cell.Utf8("two")),
        Vector(Cell.Int32(2), Cell.Utf8("two"), Cell.Utf8("two")),
        Vector(Cell.Int32(3), Cell.Utf8("four"), Cell.Utf8("three")),
        Vector(Cell.Int32(4), Cell.Utf8("seven"), Cell.Null),
        Vector(Cell.Null, Cell.Utf8("three"), Cell.Null),
        Vector(Cell.Null, Cell.Null, Cell.Null),
      ),
      tables,
    )
  }

  "an arithmetic inequality filter in ON" should "keep the pairs that pass it" in {
    val _ = duckPaths(
      "select a.id, a.tag, b.rtag from l as a join r as b on a.id = b.rid and b.rlg + 10 > 40 order by a.id, a.tag, b.rtag",
      tables,
    )
  }

  "a CASE filter in ON" should "be refused by name" in {
    refused(
      "select a.id, a.tag, b.rtag from l as a join r as b on a.id = b.rid and case when b.rtag = 'two' then true else false end order by a.id, a.tag, b.rtag",
      "CASE",
      tables,
    )
  }

  "inner join against an empty right side" should "return no rows" in {
    val _ = agreePaths(
      "select a.id, a.tag, b.rtag from l as a join er as b on a.id = b.rid order by a.id, a.tag",
      List.empty,
      tables,
    )
  }

  "left join against an empty right side" should "pad every left row" in {
    val _ = agreePaths(
      "select a.id, a.tag, b.rtag from l as a left join er as b on a.id = b.rid order by a.id, a.tag",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("one"), Cell.Null),
        Vector(Cell.Int32(2), Cell.Utf8("five"), Cell.Null),
        Vector(Cell.Int32(2), Cell.Utf8("two"), Cell.Null),
        Vector(Cell.Int32(3), Cell.Utf8("four"), Cell.Null),
        Vector(Cell.Int32(4), Cell.Utf8("seven"), Cell.Null),
        Vector(Cell.Null, Cell.Utf8("three"), Cell.Null),
        Vector(Cell.Null, Cell.Null, Cell.Null),
      ),
      tables,
    )
  }

  "a CASE key on one side" should "agree with DuckDB" in {
    duckPaths(
      "select a.id, b.rid from l as a join r as b on case when a.id is null then -1 else a.id end = b.rid order by 1, 2",
      tables,
    )
  }

  "a CASE key on both sides" should "agree with DuckDB" in {
    // Each side reads one input, so both become keys. A null id is -1, and it matches a null rid.
    duckPaths(
      "select a.id, b.rid from l as a left join r as b on case when a.id is null then -1 else a.id end = case when b.rid is null then -1 else b.rid end order by 1, 2",
      tables,
    )
  }

  "a CASE key without ELSE" should "agree with DuckDB" in {
    duckPaths(
      "select a.id, b.rid from l as a join r as b on case when a.id = 1 then 1 end = b.rid",
      tables,
    )
  }

  "a COALESCE key on one side" should "agree with DuckDB" in {
    duckPaths(
      "select a.id, b.rid from l as a join r as b on coalesce(a.id, -1) = b.rid order by 1, 2",
      tables,
    )
  }

  "a COALESCE key on both sides" should "agree with DuckDB" in {
    duckPaths(
      "select a.id, b.rid from l as a left join r as b on coalesce(a.id, -1) = coalesce(b.rid, -1) order by 1, 2",
      tables,
    )
  }

  "an arithmetic key on both sides" should "agree with DuckDB" in {
    duckPaths(
      "select a.id, b.rid from l as a join r as b on a.id + 1 = b.rid + 1 order by 1, 2",
      tables,
    )
  }

  "a mixed INT and BIGINT CASE key" should "agree with DuckDB" in {
    duckPaths(
      "select a.id, b.rid from l as a join r as b on case when a.lg is null then 0 else a.lg end = b.rid",
      tables,
    )
  }

  "ORDER BY on the dropped right key" should "sort by the surviving left key" in {
    val _ = duckPaths(
      "select b.rid, a.tag, b.rtag from l as a join r as b on a.id = b.rid order by b.rid, a.tag, b.rtag",
      tables,
    )
  }

  "a two-sided inequality in ON" should "keep the pairs that pass it" in {
    val _ = duckPaths(
      "select a.id, b.rid from l as a join r as b on a.id = b.rid and a.id < b.rlg order by a.id, b.rid",
      tables,
    )
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "l" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts(
            "id",
            Array(1, 2, 0, 3, 2, 0, 4),
            Array(true, true, false, true, true, false, true),
          ),
          WideInput.nullableLongs(
            "lg",
            Array(10L, 20L, 30L, 10L, 40L, 50L, 60L),
            Array.fill(7)(true),
          ),
          WideInput.nullableStrings(
            "tag",
            Array("one", "two", "three", "four", "five", "", "seven"),
            Array(true, true, true, true, true, false, true),
          ),
        ),
        3,
      ),
      "r" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts(
            "rid",
            Array(1, 2, 3, 0, 5, 2),
            Array(true, true, true, false, true, true),
          ),
          WideInput.longs("rlg", Array(10L, 99L, 30L, 40L, 50L, 20L)),
          WideInput.nullableStrings(
            "rtag",
            Array("one", "two", "three", "four", "five", "six"),
            Array.fill(6)(true),
          ),
        ),
        3,
      ),
      "er" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("rid", Array.empty[Int]),
          WideInput.longs("rlg", Array.empty[Long]),
          WideInput.strings("rtag", Array.empty[String]),
        ),
        3,
      ),
    )
