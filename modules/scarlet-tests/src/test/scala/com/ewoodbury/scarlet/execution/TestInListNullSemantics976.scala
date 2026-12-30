package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * NULL semantics in `IN` and `NOT IN` literal lists: a NULL list member makes a miss unknown, so a
 * filter drops it and `NOT IN` keeps no row, while a hit stays true. A NULL left operand is
 * unknown. Every query runs through [[SqlQueryCheck.agreePaths]]: optimize on and off, the row
 * path, and the DuckDB oracle, with pinned expected rows.
 */
class TestInListNullSemantics976 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "in with a null last" should "keep only the listed hits" in {
    agreePaths(
      "select id from nums where id in (1, null) order by id asc nulls last",
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(1))),
      tables,
    )
  }

  "in with a null first" should "keep only the listed hits" in {
    agreePaths(
      "select id from nums where id in (null, 1) order by id asc nulls last",
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(1))),
      tables,
    )
  }

  "in with a null in the middle" should "keep only the listed hits" in {
    agreePaths(
      "select id from nums where id in (1, null, 2) order by id asc nulls last",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(2)),
      ),
      tables,
    )
  }

  "in with only a null" should "keep no row" in {
    agreePaths(
      "select id from nums where id in (null) order by id asc nulls last",
      List.empty,
      tables,
    )
  }

  "in with duplicate elements" should "keep each hit once per row" in {
    agreePaths(
      "select id from nums where id in (1, 1, 2, 2) order by id asc nulls last",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(2)),
      ),
      tables,
    )
  }

  "in with a single element" should "keep the matching rows" in {
    agreePaths(
      "select id from nums where id in (2) order by id asc nulls last",
      List(Vector(Cell.Int32(2)), Vector(Cell.Int32(2))),
      tables,
    )
    agreePaths(
      "select id from empty_i where id in (1, null) order by id asc nulls last",
      List.empty,
      tables,
    )
  }

  "not in with a single element" should "keep the non-matching rows" in {
    agreePaths(
      "select id from nums where id not in (1) order by id asc nulls last",
      List(
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(4)),
      ),
      tables,
    )
  }

  "not in with several elements" should "keep rows outside the list" in {
    agreePaths(
      "select id from nums where id not in (1, 2) order by id asc nulls last",
      List(Vector(Cell.Int32(3)), Vector(Cell.Int32(4))),
      tables,
    )
  }

  "not in with a null last" should "keep no row" in {
    agreePaths(
      "select id from nums where id not in (1, null) order by id asc nulls last",
      List.empty,
      tables,
    )
  }

  "not in with a null first" should "keep no row" in {
    agreePaths(
      "select id from nums where id not in (null, 2) order by id asc nulls last",
      List.empty,
      tables,
    )
  }

  "not in with only a null" should "keep no row" in {
    agreePaths(
      "select id from nums where id not in (null) order by id asc nulls last",
      List.empty,
      tables,
    )
  }

  "not of an in with several elements" should "keep rows outside the list" in {
    agreePaths(
      "select id from nums where not (id in (1, 2)) order by id asc nulls last",
      List(Vector(Cell.Int32(3)), Vector(Cell.Int32(4))),
      tables,
    )
  }

  "not of an in with a null" should "keep no row" in {
    agreePaths(
      "select id from nums where not (id in (1, null)) order by id asc nulls last",
      List.empty,
      tables,
    )
  }

  "in in the select list" should "report unknown as null on a miss" in {
    agreePaths(
      "select id, id in (1, null) as hit from nums order by id asc nulls last",
      List(
        Vector(Cell.Int32(1), Cell.Bool(true)),
        Vector(Cell.Int32(1), Cell.Bool(true)),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Null, Cell.Null),
      ),
      tables,
    )
  }

  "not in in the select list" should "report false on a hit and unknown on a miss" in {
    agreePaths(
      "select id, id not in (1, null) as hit from nums order by id asc nulls last",
      List(
        Vector(Cell.Int32(1), Cell.Bool(false)),
        Vector(Cell.Int32(1), Cell.Bool(false)),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Null, Cell.Null),
      ),
      tables,
    )
  }

  "not in with a single element in the select list" should "report inequality" in {
    agreePaths(
      "select id, id not in (1) as hit from nums order by id asc nulls last",
      List(
        Vector(Cell.Int32(1), Cell.Bool(false)),
        Vector(Cell.Int32(1), Cell.Bool(false)),
        Vector(Cell.Int32(2), Cell.Bool(true)),
        Vector(Cell.Int32(2), Cell.Bool(true)),
        Vector(Cell.Int32(3), Cell.Bool(true)),
        Vector(Cell.Int32(4), Cell.Bool(true)),
        Vector(Cell.Null, Cell.Null),
      ),
      tables,
    )
  }

  "in followed by another conjunct" should "apply both" in {
    agreePaths(
      "select id from nums where id in (1, 2, 3) and id > 1 order by id asc nulls last",
      List(Vector(Cell.Int32(2)), Vector(Cell.Int32(2)), Vector(Cell.Int32(3))),
      tables,
    )
  }

  "in over strings with a null in the middle" should "keep the listed hits" in {
    agreePaths(
      "select name from names where name in ('a', null, 'b') order by name asc nulls last",
      List(Vector(Cell.Utf8("a")), Vector(Cell.Utf8("a")), Vector(Cell.Utf8("b"))),
      tables,
    )
  }

  "not in over strings with a null" should "keep no row" in {
    agreePaths(
      "select name from names where name not in ('a', null) order by name asc nulls last",
      List.empty,
      tables,
    )
  }

  "in and not in over booleans with a null" should "follow the null rules" in {
    // No ORDER BY: Bool columns are not sortable, and every result here is a single row or
    // identical rows, so order cannot matter.
    agreePaths(
      "select flag from flags where flag in (true, null)",
      List(Vector(Cell.Bool(true))),
      tables,
    )
    agreePaths(
      "select flag from flags where flag not in (true)",
      List(Vector(Cell.Bool(false)), Vector(Cell.Bool(false))),
      tables,
    )
    agreePaths(
      "select flag from flags where flag not in (true, null)",
      List.empty,
      tables,
    )
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "nums" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts(
            "id",
            Array(1, 2, 3, 0, 2, 1, 4),
            Array(true, true, true, false, true, true, true),
          ),
        ),
        1,
      ),
      "empty_i" -> DatasetPlans.ofColumns(Vector(WideInput.ints("id", Array.empty[Int])), 1),
      "names" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableStrings(
            "name",
            Array("a", "b", "", "c", "a"),
            Array(true, true, false, true, true),
          ),
        ),
        1,
      ),
      "flags" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableBools(
            "flag",
            Array(true, false, true, false),
            Array(true, true, false, true),
          ),
        ),
        1,
      ),
    )
