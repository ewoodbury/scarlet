package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 993: pair (row) `IN`/`NOT IN` subqueries against the DuckDB oracle through
 * [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, DuckDB). NULL in the first,
 * second, or both elements on either side; a partial NULL in an inner pair must not exclude outer
 * rows whose other element already differs (three-valued `NOT IN`); empty inner results; duplicate
 * pairs; grouped inner selects; inner set operations; columns selected in reversed order; and use
 * under `OR`.
 */
final class TestPairInSubqueries993 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "a" -> DatasetPlans.ofColumns(
      Vector(
        WideInput
          .nullableInts("x", Array(1, 2, 0, 3, 1, 2), Array(true, true, false, true, true, true)),
        WideInput.nullableInts(
          "y",
          Array(10, 20, 30, 40, 50, 0),
          Array(true, true, true, true, true, false),
        ),
      ),
      1,
    ),
    "b" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts(
          "x2",
          Array(1, 1, 2, 0, 4, 2),
          Array(true, true, true, false, true, true),
        ),
        WideInput.nullableInts(
          "y2",
          Array(10, 20, 20, 30, 40, 0),
          Array(true, true, true, true, true, false),
        ),
      ),
      1,
    ),
    "bd" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("x2", Array(1, 1, 2, 1), Array.fill(4)(true)),
        WideInput.nullableInts("y2", Array(10, 10, 20, 10), Array.fill(4)(true)),
      ),
      1,
    ),
    "bn" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("x2", Array(1, 0), Array(true, false)),
        WideInput.nullableInts("y2", Array(10, 0), Array(true, false)),
      ),
      1,
    ),
    "e" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("x2", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableInts("y2", Array.emptyIntArray, Array.emptyBooleanArray),
      ),
      1,
    ),
  )

  private def pairs(rows: (Int, Int)*): List[Vector[Cell]] =
    rows.toList.map { case (x, y) => Vector(Cell.Int32(x), Cell.Int32(y)) }

  "pair IN" should "match exact pairs" in {
    val _ = agreePaths(
      "select a.x, a.y from a where (a.x, a.y) in (select b.x2, b.y2 from b) order by a.x, a.y",
      pairs((1, 10), (2, 20)),
      tables,
    )
  }

  "pair NOT IN" should "keep rows whose pair differs from every partial-NULL inner pair" in {
    val _ = agreePaths(
      "select a.x, a.y from a where (a.x, a.y) not in (select b.x2, b.y2 from b) order by a.x, a.y",
      pairs((1, 50), (3, 40)),
      tables,
    )
  }

  "pair IN" should "match nothing when the inner columns are reversed" in {
    val _ = agreePaths(
      "select a.x, a.y from a where (a.x, a.y) in (select b.y2, b.x2 from b) order by a.x, a.y",
      List.empty,
      tables,
    )
  }

  "pair NOT IN" should "keep non-null rows when the inner columns are reversed" in {
    val _ = agreePaths(
      "select a.x, a.y from a where (a.x, a.y) not in (select b.y2, b.x2 from b) order by a.x, a.y",
      pairs((1, 10), (1, 50), (2, 20), (3, 40)),
      tables,
    )
  }

  "pair IN" should "match nothing over an empty inner side" in {
    val _ = agreePaths(
      "select a.x, a.y from a where (a.x, a.y) in (select e.x2, e.y2 from e) order by a.x, a.y",
      List.empty,
      tables,
    )
  }

  "pair NOT IN" should "keep every outer row over an empty inner side" in {
    val _ = agreePaths(
      "select a.x, a.y from a where (a.x, a.y) not in (select e.x2, e.y2 from e) order by a.x, a.y",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(1), Cell.Int32(50)),
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Int32(40)),
        Vector(Cell.Null, Cell.Int32(30)),
      ),
      tables,
    )
  }

  "pair IN" should "refuse a grouped inner select" in {
    // The grouped select goes through SqlGroup, which refuses a key-only grouped select;
    // DuckDB returns (1, 10), (2, 20). Recorded in the assignment's Results.
    refused(
      "select a.x, a.y from a where (a.x, a.y) in " +
        "(select b.x2, b.y2 from b group by b.x2, b.y2) order by a.x, a.y",
      "a grouped select lists the keys",
      tables,
    )
  }

  "pair NOT IN" should "refuse a grouped inner select" in {
    refused(
      "select a.x, a.y from a where (a.x, a.y) not in " +
        "(select b.x2, b.y2 from b group by b.x2, b.y2) order by a.x, a.y",
      "a grouped select lists the keys",
      tables,
    )
  }

  "pair IN" should "refuse an inner UNION ALL" in {
    // Set-operation inners are refused by name in SqlSubquery.body; DuckDB returns
    // (1, 10), (2, 20). Recorded in the assignment's Results.
    refused(
      "select a.x, a.y from a where (a.x, a.y) in " +
        "(select b.x2, b.y2 from b union all select b.x2, b.y2 from b) order by a.x, a.y",
      "that SQL syntax is not supported",
      tables,
    )
  }

  "pair NOT IN" should "refuse an inner UNION ALL" in {
    refused(
      "select a.x, a.y from a where (a.x, a.y) not in " +
        "(select b.x2, b.y2 from b union all select b.x2, b.y2 from b) order by a.x, a.y",
      "that SQL syntax is not supported",
      tables,
    )
  }

  "pair IN" should "refuse under OR at the outer level" in {
    // SqlIn.asBool only binds literal-list IN; a pair-subquery IN under a boolean refuses
    // by name. DuckDB returns (1, 10), (1, 50), (2, 20). Recorded in the assignment's Results.
    refused(
      "select a.x, a.y from a where (a.x, a.y) in (select b.x2, b.y2 from b) or a.y > 45 " +
        "order by a.x, a.y",
      "IN is not supported",
      tables,
    )
  }

  "pair NOT IN" should "match nothing when an inner pair is all NULL" in {
    val _ = agreePaths(
      "select a.x, a.y from a where (a.x, a.y) not in (select bn.x2, bn.y2 from bn) " +
        "order by a.x, a.y",
      List.empty,
      tables,
    )
  }

  "pair IN" should "match the non-null pair of an all-NULL inner table" in {
    val _ = agreePaths(
      "select a.x, a.y from a where (a.x, a.y) in (select bn.x2, bn.y2 from bn) order by a.x, a.y",
      pairs((1, 10)),
      tables,
    )
  }

  "pair IN" should "match duplicate inner pairs once" in {
    val _ = agreePaths(
      "select a.x, a.y from a where (a.x, a.y) in (select bd.x2, bd.y2 from bd) order by a.x, a.y",
      pairs((1, 10), (2, 20)),
      tables,
    )
  }

  "pair NOT IN" should "keep non-matching rows over duplicate inner pairs" in {
    val _ = agreePaths(
      "select a.x, a.y from a where (a.x, a.y) not in (select bd.x2, bd.y2 from bd) " +
        "order by a.x, a.y",
      List(
        Vector(Cell.Int32(1), Cell.Int32(50)),
        Vector(Cell.Int32(3), Cell.Int32(40)),
        Vector(Cell.Null, Cell.Int32(30)),
      ),
      tables,
    )
  }

  "pair IN" should "match nothing with the outer pair reversed" in {
    val _ = agreePaths(
      "select a.x, a.y from a where (a.y, a.x) in (select b.x2, b.y2 from b) order by a.x, a.y",
      List.empty,
      tables,
    )
  }

  "pair NOT IN" should "keep non-null rows with the outer pair reversed" in {
    val _ = agreePaths(
      "select a.x, a.y from a where (a.y, a.x) not in (select b.x2, b.y2 from b) order by a.x, a.y",
      pairs((1, 10), (1, 50), (2, 20), (3, 40)),
      tables,
    )
  }
