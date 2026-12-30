package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * UNION, UNION ALL, INTERSECT, INTERSECT ALL, EXCEPT, and EXCEPT ALL followed by ORDER BY (output
 * name and ordinal, ASC/DESC, NULLS LAST), LIMIT and OFFSET; parenthesized arms with their own
 * ORDER BY/LIMIT; and mixed set operations, where INTERSECT binds tighter than UNION and EXCEPT.
 * Nulls sort last on every key. Every query runs through [[SqlQueryCheck.agreePaths]]: optimize on
 * and off, the row path, and the DuckDB oracle, with pinned expected rows. NULLS FIRST is refused
 * by name.
 */
class TestSetOpsOrderLimit973 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "union ordered by output name descending with nulls last" should "take the top rows" in {
    agreePaths(
      "select id from li union select id from ri order by id desc nulls last limit 3",
      List(Vector(Cell.Int32(4)), Vector(Cell.Int32(3)), Vector(Cell.Int32(2))),
      tables,
    )
  }

  "union all ordered by ordinal descending with nulls last" should "skip then take" in {
    agreePaths(
      "select id from li union all select id from ri order by 1 desc nulls last limit 2 offset 1",
      List(Vector(Cell.Int32(3)), Vector(Cell.Int32(2))),
      tables,
    )
  }

  "union ordered by ordinal ascending with nulls last" should "take the first rows" in {
    agreePaths(
      "select id from li union select id from ri order by 1 asc nulls last limit 2",
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2))),
      tables,
    )
  }

  "union all ordered by ordinal ascending" should "honour offset then limit" in {
    agreePaths(
      "select id from li union all select id from ri order by 1 asc nulls last limit 2 offset 1",
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(1))),
      tables,
    )
  }

  "intersect ordered by output name descending with nulls last" should "keep null last" in {
    agreePaths(
      "select id from li intersect select id from ri order by id desc nulls last",
      List(Vector(Cell.Int32(2)), Vector(Cell.Int32(1)), Vector(Cell.Null)),
      tables,
    )
  }

  "except ordered by ordinal descending" should "keep the left-only value" in {
    agreePaths(
      "select id from li except select id from ri order by 1 desc",
      List(Vector(Cell.Int32(3))),
      tables,
    )
  }

  "except all ordered by ordinal ascending with nulls last" should "keep leftover copies" in {
    agreePaths(
      "select id from li except all select id from ri order by 1 asc nulls last",
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(3))),
      tables,
    )
  }

  "intersect all ordered by ordinal ascending with nulls last" should "keep the smaller multiplicity" in {
    agreePaths(
      "select id from li intersect all select id from ri order by 1 asc nulls last",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Null),
      ),
      tables,
    )
  }

  "union ordered by ordinal ascending with nulls first" should "be refused by name" in {
    refused(
      "select id from li union select id from ri order by 1 asc nulls first",
      "NULLS FIRST",
      tables,
    )
  }

  "parenthesized arms with their own order and limit" should "limit before combining" in {
    agreePaths(
      "(select id from li order by id desc limit 2) union all (select id from ri order by id asc limit 2) order by 1",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
      ),
      tables,
    )
  }

  "a parenthesized set operation arm with its own order and limit" should "limit before the outer except" in {
    agreePaths(
      "(select id from li union select id from ri order by 1 desc limit 3) except select id from ri order by 1",
      List(Vector(Cell.Int32(3))),
      tables,
    )
  }

  "union with an intersect arm" should "bind intersect tighter than union" in {
    agreePaths(
      "select id from li union select id from ri intersect select id from empty_i order by 1",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Null),
      ),
      tables,
    )
  }

  "except with an intersect arm" should "bind intersect tighter than except" in {
    agreePaths(
      "select id from li except select id from ri intersect select id from empty_i order by 1",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Null),
      ),
      tables,
    )
  }

  "intersect followed by union with an empty arm" should "keep the intersection" in {
    agreePaths(
      "select id from li intersect select id from ri union select id from empty_i order by 1",
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)), Vector(Cell.Null)),
      tables,
    )
  }

  "union of nullable text ordered by name descending with nulls last" should "take the top rows" in {
    agreePaths(
      "select name from lt union select name from rt order by name desc nulls last limit 3",
      List(Vector(Cell.Utf8("d")), Vector(Cell.Utf8("c")), Vector(Cell.Utf8("b"))),
      tables,
    )
  }

  "except all of nullable text ordered by ordinal ascending" should "keep leftover values" in {
    agreePaths(
      "select name from lt except all select name from rt order by 1 asc nulls last",
      List(Vector(Cell.Utf8("b")), Vector(Cell.Utf8("c")), Vector(Cell.Null)),
      tables,
    )
  }

  "union of nullable pairs ordered by two keys" should "take the first four tuples" in {
    agreePaths(
      "select id, name from pair_left union select id, name from pair_right order by 1 asc nulls last, 2 asc nulls last limit 4",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("x")),
        Vector(Cell.Int32(2), Cell.Utf8("y")),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Null, Cell.Utf8("x")),
      ),
      tables,
    )
  }

  "intersect all of nullable pairs ordered by two keys descending" should "keep the common tuples" in {
    agreePaths(
      "select id, name from pair_left intersect all select id, name from pair_right order by 1 desc nulls last, 2 desc nulls last",
      List(
        Vector(Cell.Int32(2), Cell.Utf8("y")),
        Vector(Cell.Int32(1), Cell.Utf8("x")),
      ),
      tables,
    )
  }

  "union of renamed columns ordered by the alias" should "use the first arm's name" in {
    agreePaths(
      "select id as n from li union select id from ri order by n desc nulls last limit 2",
      List(Vector(Cell.Int32(4)), Vector(Cell.Int32(3))),
      tables,
    )
  }

  "union all with an empty arm ordered descending" should "take the largest right value" in {
    agreePaths(
      "select id from empty_i union all select id from ri order by 1 desc limit 1",
      List(Vector(Cell.Int32(4))),
      tables,
    )
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "li" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts(
            "id",
            Array(1, 1, 2, 3, 0, 2),
            Array(true, true, true, true, false, true),
          ),
        ),
        1,
      ),
      "ri" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts("id", Array(1, 2, 2, 0, 4), Array(true, true, true, false, true)),
        ),
        1,
      ),
      "empty_i" -> DatasetPlans.ofColumns(Vector(WideInput.ints("id", Array.empty[Int])), 1),
      "lt" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableStrings(
            "name",
            Array("b", "a", "b", "", "c", ""),
            Array(true, true, true, false, true, false),
          ),
        ),
        1,
      ),
      "rt" -> DatasetPlans.ofColumns(
        Vector(
          WideInput
            .nullableStrings("name", Array("a", "b", "", "d"), Array(true, true, false, true)),
        ),
        1,
      ),
      "pair_left" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts("id", Array(1, 1, 2, 0, 2), Array(true, true, true, false, true)),
          WideInput.nullableStrings(
            "name",
            Array("x", "x", "y", "x", ""),
            Array(true, true, true, true, false),
          ),
        ),
        2,
      ),
      "pair_right" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts("id", Array(1, 2, 2, 0), Array(true, true, true, false)),
          WideInput
            .nullableStrings("name", Array("x", "y", "y", ""), Array(true, true, true, false)),
        ),
        2,
      ),
    )
