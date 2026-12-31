package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}

/**
 * `GROUP BY` by ordinal, by alias, and by column, verified with [[SqlQueryCheck.agreePaths]]
 * (optimize on and off, the row path, and the DuckDB oracle). Nulls, empty inputs, and duplicate
 * keys are included. Invalid ordinals and ambiguous aliases are pinned as refusals by name.
 */
class TestGroupByOrdinalsAliases979 extends AnyFlatSpec with SqlQueryCheck:

  "the shared path checks" should "restore EngineConfig after a query" in {
    val before = EngineConfig.get
    val _ = agreePaths(
      "select name, count(*) from g group by 1 order by 1",
      List(
        Vector(Cell.Utf8("a"), Cell.Int64(3)),
        Vector(Cell.Utf8("b"), Cell.Int64(2)),
        Vector(Cell.Utf8("c"), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
      tables,
    )
    EngineConfig.get shouldBe before
  }

  "GROUP BY one ordinal" should "group by the first select item" in {
    val _ = agreePaths(
      "select name, count(*) from g group by 1 order by 1",
      List(
        Vector(Cell.Utf8("a"), Cell.Int64(3)),
        Vector(Cell.Utf8("b"), Cell.Int64(2)),
        Vector(Cell.Utf8("c"), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
      tables,
    )
  }

  "GROUP BY a column" should "agree with the ordinal form" in {
    val _ = agreePaths(
      "select name, count(*) from g group by name order by 1",
      List(
        Vector(Cell.Utf8("a"), Cell.Int64(3)),
        Vector(Cell.Utf8("b"), Cell.Int64(2)),
        Vector(Cell.Utf8("c"), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
      tables,
    )
  }

  "GROUP BY an ordinal on an integer key" should "group and sort with nulls last" in {
    val _ = agreePaths(
      "select grp, count(*) from g group by 1 order by 1",
      List(
        Vector(Cell.Int32(1), Cell.Int64(4)),
        Vector(Cell.Int32(2), Cell.Int64(2)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
      tables,
    )
  }

  "GROUP BY two ordinals" should "group by both select items" in {
    val _ = agreePaths(
      "select name, grp, count(*) from g group by 1, 2 order by 1, 2",
      List(
        Vector(Cell.Utf8("a"), Cell.Int32(1), Cell.Int64(1)),
        Vector(Cell.Utf8("a"), Cell.Int32(2), Cell.Int64(2)),
        Vector(Cell.Utf8("b"), Cell.Int32(1), Cell.Int64(2)),
        Vector(Cell.Utf8("c"), Cell.Null, Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int32(1), Cell.Int64(1)),
      ),
      tables,
    )
  }

  "GROUP BY two columns" should "agree with the ordinal form" in {
    val _ = agreePaths(
      "select name, grp, count(*) from g group by name, grp order by 1, 2",
      List(
        Vector(Cell.Utf8("a"), Cell.Int32(1), Cell.Int64(1)),
        Vector(Cell.Utf8("a"), Cell.Int32(2), Cell.Int64(2)),
        Vector(Cell.Utf8("b"), Cell.Int32(1), Cell.Int64(2)),
        Vector(Cell.Utf8("c"), Cell.Null, Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int32(1), Cell.Int64(1)),
      ),
      tables,
    )
  }

  "GROUP BY an alias of an expression" should "group by the computed key" in {
    val _ = agreePaths(
      "select upper(name) as n, count(*) from g group by n order by 1",
      List(
        Vector(Cell.Utf8("A"), Cell.Int64(3)),
        Vector(Cell.Utf8("B"), Cell.Int64(2)),
        Vector(Cell.Utf8("C"), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
      tables,
    )
  }

  "GROUP BY an ordinal on an expression" should "group by the computed key" in {
    val _ = agreePaths(
      "select upper(name), count(*) from g group by 1 order by 1",
      List(
        Vector(Cell.Utf8("A"), Cell.Int64(3)),
        Vector(Cell.Utf8("B"), Cell.Int64(2)),
        Vector(Cell.Utf8("C"), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
      tables,
    )
  }

  "GROUP BY mixed ordinals and columns" should "use both forms together" in {
    val _ = agreePaths(
      "select name, grp, count(*) from g group by 1, grp order by 1, 2",
      List(
        Vector(Cell.Utf8("a"), Cell.Int32(1), Cell.Int64(1)),
        Vector(Cell.Utf8("a"), Cell.Int32(2), Cell.Int64(2)),
        Vector(Cell.Utf8("b"), Cell.Int32(1), Cell.Int64(2)),
        Vector(Cell.Utf8("c"), Cell.Null, Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int32(1), Cell.Int64(1)),
      ),
      tables,
    )
  }

  "GROUP BY with ORDER BY on an aggregate alias" should "sort by the aggregate" in {
    // The tiebreaker keeps the order deterministic: on a bare `order by c desc` Scarlet puts
    // the null-keyed group first, DuckDB puts nulls last. That is SqlFinish/SqlOrder
    // (lead-owned), recorded in the assignment's Results, not a group-key behaviour.
    val _ = agreePaths(
      "select name, count(*) as c from g group by 1 order by c desc, 1",
      List(
        Vector(Cell.Utf8("a"), Cell.Int64(3)),
        Vector(Cell.Utf8("b"), Cell.Int64(2)),
        Vector(Cell.Utf8("c"), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
      tables,
    )
  }

  "GROUP BY with ORDER BY on an ordinal" should "sort by the key" in {
    val _ = agreePaths(
      "select grp, count(*) from g group by 1 order by 1 desc",
      List(
        Vector(Cell.Int32(2), Cell.Int64(2)),
        Vector(Cell.Int32(1), Cell.Int64(4)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
      tables,
    )
  }

  "GROUP BY an alias that shadows a column name" should "resolve to the column and refuse" in {
    // DuckDB resolves `name` to the input column, not the alias, and refuses because `grp`
    // is then neither a key nor an aggregate. Scarlet's column-wins rule (SqlGroupAlias)
    // reaches the same refusal.
    refused(
      "select grp as name, count(*) from g group by name order by 1",
      "must be in the GROUP BY or inside an aggregate",
      tables,
    )
  }

  "GROUP BY a quoted alias" should "group by the quoted name" in {
    val _ = agreePaths(
      "select upper(name) as \"N\", count(*) from g group by \"N\" order by 1",
      List(
        Vector(Cell.Utf8("A"), Cell.Int64(3)),
        Vector(Cell.Utf8("B"), Cell.Int64(2)),
        Vector(Cell.Utf8("C"), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
      tables,
    )
  }

  "GROUP BY against an empty input" should "return no rows" in {
    val _ = agreePaths(
      "select name, count(*) from e group by 1 order by 1",
      List.empty,
      tables,
    )
  }

  "an ordinal beyond the select list" should "be refused by name" in {
    refused(
      "select name, count(*) from g group by 3",
      "group ordinal 3 is outside the select list",
      tables,
    )
  }

  "ordinal zero" should "be refused by name" in {
    refused(
      "select name, count(*) from g group by 0",
      "group ordinal 0 is outside the select list",
      tables,
    )
  }

  "a negative ordinal" should "be refused by name" in {
    refused(
      "select name, count(*) from g group by -1",
      "group ordinal -1 is outside the select list",
      tables,
    )
  }

  "a duplicated alias" should "be refused by name" in {
    refused(
      "select name as x, grp as x, count(*) from g group by x",
      "alias x names more than one select item",
      tables,
    )
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "g" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableStrings(
            "name",
            Array("a", "a", "b", "b", "c", "", "a"),
            Array(true, true, true, true, true, false, true),
          ),
          WideInput.nullableInts(
            "grp",
            Array(1, 2, 1, 1, 0, 1, 2),
            Array(true, true, true, true, false, true, true),
          ),
          WideInput.longs("val", Array(10L, 20L, 30L, 40L, 50L, 60L, 70L)),
        ),
        3,
      ),
      "e" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.strings("name", Array.empty[String]),
          WideInput.ints("grp", Array.empty[Int]),
          WideInput.longs("val", Array.empty[Long]),
        ),
        3,
      ),
    )
