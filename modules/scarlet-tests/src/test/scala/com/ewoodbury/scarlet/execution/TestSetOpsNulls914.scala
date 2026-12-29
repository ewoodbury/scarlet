package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * UNION, UNION ALL, INTERSECT, INTERSECT ALL, EXCEPT, and EXCEPT ALL over nullable int, nullable
 * text, and two-column inputs, with duplicates and empty sides. Nulls compare equal and sort last;
 * distinct forms keep the first copy of each tuple and ALL forms keep or subtract by multiplicity.
 * Every query runs through [[SqlQueryCheck.agreePaths]]: optimize on and off, the row path, and
 * the DuckDB oracle, with pinned expected rows.
 */
class TestSetOpsNulls914 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "union of nullable ints" should "deduplicate and keep one null" in {
    val _ = agreePaths(
      "select id from li union select id from ri order by 1",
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

  "union all of nullable ints" should "keep every copy, nulls included" in {
    val _ = agreePaths(
      "select id from li union all select id from ri order by 1",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(4)),
        Vector(Cell.Null),
        Vector(Cell.Null),
      ),
      tables,
    )
  }

  "intersect of nullable ints" should "keep only common values, including null" in {
    val _ = agreePaths(
      "select id from li intersect select id from ri order by 1",
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)), Vector(Cell.Null)),
      tables,
    )
  }

  "intersect all of nullable ints" should "keep the smaller multiplicity" in {
    val _ = agreePaths(
      "select id from li intersect all select id from ri order by 1",
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)), Vector(Cell.Int32(2)), Vector(Cell.Null)),
      tables,
    )
  }

  "except of nullable ints" should "drop common values, including null" in {
    val _ = agreePaths(
      "select id from li except select id from ri order by 1",
      List(Vector(Cell.Int32(3))),
      tables,
    )
  }

  "except all of nullable ints" should "subtract multiplicity and keep leftover copies" in {
    val _ = agreePaths(
      "select id from li except all select id from ri order by 1",
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(3))),
      tables,
    )
  }

  "union of nullable ints with an empty side" should "keep the distinct left" in {
    val _ = agreePaths(
      "select id from li union select id from empty_i order by 1",
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)), Vector(Cell.Int32(3)), Vector(Cell.Null)),
      tables,
    )
    val _ = agreePaths(
      "select id from empty_i union select id from ri order by 1",
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)), Vector(Cell.Int32(4)), Vector(Cell.Null)),
      tables,
    )
  }

  "intersect and intersect all of nullable ints with an empty side" should "be empty" in {
    val _ = agreePaths(
      "select id from li intersect select id from empty_i order by 1",
      List.empty,
      tables,
    )
    val _ = agreePaths(
      "select id from empty_i intersect all select id from ri order by 1",
      List.empty,
      tables,
    )
  }

  "except of nullable ints with an empty side" should "keep the left, distinct or all" in {
    val _ = agreePaths(
      "select id from li except select id from empty_i order by 1",
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)), Vector(Cell.Int32(3)), Vector(Cell.Null)),
      tables,
    )
    val _ = agreePaths(
      "select id from li except all select id from empty_i order by 1",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Null),
      ),
      tables,
    )
  }

  "union of nullable text" should "deduplicate and keep one null" in {
    val _ = agreePaths(
      "select name from lt union select name from rt order by 1",
      List(
        Vector(Cell.Utf8("a")),
        Vector(Cell.Utf8("b")),
        Vector(Cell.Utf8("c")),
        Vector(Cell.Utf8("d")),
        Vector(Cell.Null),
      ),
      tables,
    )
  }

  "union all of nullable text" should "keep every copy, nulls included" in {
    val _ = agreePaths(
      "select name from lt union all select name from rt order by 1",
      List(
        Vector(Cell.Utf8("a")),
        Vector(Cell.Utf8("a")),
        Vector(Cell.Utf8("b")),
        Vector(Cell.Utf8("b")),
        Vector(Cell.Utf8("b")),
        Vector(Cell.Utf8("c")),
        Vector(Cell.Utf8("d")),
        Vector(Cell.Null),
        Vector(Cell.Null),
        Vector(Cell.Null),
      ),
      tables,
    )
  }

  "intersect of nullable text" should "keep only common values, including null" in {
    val _ = agreePaths(
      "select name from lt intersect select name from rt order by 1",
      List(Vector(Cell.Utf8("a")), Vector(Cell.Utf8("b")), Vector(Cell.Null)),
      tables,
    )
  }

  "intersect all of nullable text" should "keep the smaller multiplicity" in {
    val _ = agreePaths(
      "select name from lt intersect all select name from rt order by 1",
      List(Vector(Cell.Utf8("a")), Vector(Cell.Utf8("b")), Vector(Cell.Null)),
      tables,
    )
  }

  "except of nullable text" should "drop common values, including null" in {
    val _ = agreePaths(
      "select name from lt except select name from rt order by 1",
      List(Vector(Cell.Utf8("c"))),
      tables,
    )
  }

  "except all of nullable text" should "subtract multiplicity and keep leftover copies" in {
    val _ = agreePaths(
      "select name from lt except all select name from rt order by 1",
      List(Vector(Cell.Utf8("b")), Vector(Cell.Utf8("c")), Vector(Cell.Null)),
      tables,
    )
  }

  "set operations of nullable text with an empty side" should "match the empty arm" in {
    val _ = agreePaths(
      "select name from lt union select name from empty_t order by 1",
      List(
        Vector(Cell.Utf8("a")),
        Vector(Cell.Utf8("b")),
        Vector(Cell.Utf8("c")),
        Vector(Cell.Null),
      ),
      tables,
    )
    val _ = agreePaths(
      "select name from lt intersect select name from empty_t order by 1",
      List.empty,
      tables,
    )
    val _ = agreePaths(
      "select name from lt except all select name from empty_t order by 1",
      List(
        Vector(Cell.Utf8("a")),
        Vector(Cell.Utf8("b")),
        Vector(Cell.Utf8("b")),
        Vector(Cell.Utf8("c")),
        Vector(Cell.Null),
        Vector(Cell.Null),
      ),
      tables,
    )
  }

  "union of nullable pairs" should "deduplicate tuples with null components" in {
    val _ = agreePaths(
      "select id, name from pair_left union select id, name from pair_right order by 1, 2",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("x")),
        Vector(Cell.Int32(2), Cell.Utf8("y")),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Null, Cell.Utf8("x")),
        Vector(Cell.Null, Cell.Null),
      ),
      tables,
    )
  }

  "union all of nullable pairs" should "keep every tuple copy" in {
    val _ = agreePaths(
      "select id, name from pair_left union all select id, name from pair_right order by 1, 2",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("x")),
        Vector(Cell.Int32(1), Cell.Utf8("x")),
        Vector(Cell.Int32(1), Cell.Utf8("x")),
        Vector(Cell.Int32(2), Cell.Utf8("y")),
        Vector(Cell.Int32(2), Cell.Utf8("y")),
        Vector(Cell.Int32(2), Cell.Utf8("y")),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Null, Cell.Utf8("x")),
        Vector(Cell.Null, Cell.Null),
      ),
      tables,
    )
  }

  "intersect and intersect all of nullable pairs" should "keep only common tuples" in {
    val expected =
      List(Vector(Cell.Int32(1), Cell.Utf8("x")), Vector(Cell.Int32(2), Cell.Utf8("y")))
    val _ = agreePaths(
      "select id, name from pair_left intersect select id, name from pair_right order by 1, 2",
      expected,
      tables,
    )
    val _ = agreePaths(
      "select id, name from pair_left intersect all select id, name from pair_right order by 1, 2",
      expected,
      tables,
    )
  }

  "except of nullable pairs" should "keep left tuples absent on the right" in {
    val _ = agreePaths(
      "select id, name from pair_left except select id, name from pair_right order by 1, 2",
      List(Vector(Cell.Int32(2), Cell.Null), Vector(Cell.Null, Cell.Utf8("x"))),
      tables,
    )
  }

  "except all of nullable pairs" should "subtract by multiplicity, nulls included" in {
    val _ = agreePaths(
      "select id, name from pair_left except all select id, name from pair_right order by 1, 2",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("x")),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Null, Cell.Utf8("x")),
      ),
      tables,
    )
  }

  "set operations of nullable pairs with an empty side" should "match the empty arm" in {
    val _ = agreePaths(
      "select id, name from pair_left union select id, name from pair_empty order by 1, 2",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("x")),
        Vector(Cell.Int32(2), Cell.Utf8("y")),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Null, Cell.Utf8("x")),
      ),
      tables,
    )
    val _ = agreePaths(
      "select id, name from pair_left intersect select id, name from pair_empty order by 1, 2",
      List.empty,
      tables,
    )
    val _ = agreePaths(
      "select id, name from pair_left except all select id, name from pair_empty order by 1, 2",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("x")),
        Vector(Cell.Int32(1), Cell.Utf8("x")),
        Vector(Cell.Int32(2), Cell.Utf8("y")),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Null, Cell.Utf8("x")),
      ),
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
      "empty_t" -> DatasetPlans
        .ofColumns(Vector(WideInput.strings("name", Array.empty[String])), 1),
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
      "pair_empty" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array.empty[Int]),
          WideInput.strings("name", Array.empty[String]),
        ),
        1,
      ),
    )
