package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 968: three-way joins mixing INNER and LEFT, with the same predicate placed in ON
 * versus WHERE, predicates on the nullable side, IS NULL anti-join patterns, and aggregates over
 * the result, against the DuckDB oracle. Every agreeing query runs through
 * [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, and the DuckDB oracle). One
 * mismatch is recorded instead: `IS NULL` on a nullable side's join key, because null-extended
 * rows carry the left key into the right side's key column (see the assignment Results; the fix
 * belongs to lead-owned join execution).
 */
final class TestThreeWayJoins968 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val input: Map[String, Dataset[Row]] = Map(
    "a" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5, 6)),
        WideInput.nullableInts(
          "k",
          Array(1, 2, 3, 4, 5, 0),
          Array(true, true, true, true, true, false),
        ),
        WideInput.ints("v", Array(10, 20, 30, 40, 50, 60)),
      ),
      2,
    ),
    "b" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts(
          "k",
          Array(1, 2, 3, 3, 6, 0),
          Array(true, true, true, true, true, false),
        ),
        WideInput.ints("w", Array(100, 200, 300, 350, 600, 700)),
      ),
      2,
    ),
    "c" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts(
          "k",
          Array(1, 3, 4, 7, 0),
          Array(true, true, true, true, false),
        ),
        WideInput.ints("x", Array(1000, 3000, 4000, 7000, 9000)),
      ),
      2,
    ),
  )

  private val innerLeft: List[Vector[Cell]] = List(
    Vector(Cell.Int32(1), Cell.Int32(100), Cell.Int32(1000)),
    Vector(Cell.Int32(2), Cell.Int32(200), Cell.Null),
    Vector(Cell.Int32(3), Cell.Int32(300), Cell.Int32(3000)),
    Vector(Cell.Int32(3), Cell.Int32(350), Cell.Int32(3000)),
  )

  "inner then left" should "join on both keys, keeping unmatched right rows null" in {
    val _ = agreePaths(
      "select a.id, b.w, c.x from a inner join b on a.k = b.k left join c on b.k = c.k order by a.id, b.w",
      innerLeft,
      input,
    )
    val _ = agreePaths(
      "select a.id, b.w, c.x from a inner join b on a.k = b.k left join c on b.k = c.k where a.id > 1 order by a.id, b.w",
      innerLeft.drop(1),
      input,
    )
  }

  "left then inner" should "drop left rows with no match in the inner join" in {
    val _ = agreePaths(
      "select a.id, b.w, c.x from a left join b on a.k = b.k inner join c on a.k = c.k order by a.id, b.w",
      List(
        Vector(Cell.Int32(1), Cell.Int32(100), Cell.Int32(1000)),
        Vector(Cell.Int32(3), Cell.Int32(300), Cell.Int32(3000)),
        Vector(Cell.Int32(3), Cell.Int32(350), Cell.Int32(3000)),
        Vector(Cell.Int32(4), Cell.Null, Cell.Int32(4000)),
      ),
      input,
    )
  }

  "left then left" should "keep every left row, nulling both right sides" in {
    val _ = agreePaths(
      "select a.id, c.x from a left join b on a.k = b.k left join c on a.k = c.k order by a.id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(1000)),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Int32(3000)),
        Vector(Cell.Int32(3), Cell.Int32(3000)),
        Vector(Cell.Int32(4), Cell.Int32(4000)),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Null),
      ),
      input,
    )
    val _ = agreePaths(
      "select a.id, c.x from a left join b on a.k = b.k left join c on a.k = c.k where a.id > 3 order by a.id",
      List(
        Vector(Cell.Int32(4), Cell.Int32(4000)),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Null),
      ),
      input,
    )
  }

  "a plain left join" should "keep unmatched and null-keyed left rows" in {
    val _ = agreePaths(
      "select a.id, b.w from a left join b on a.k = b.k order by a.id, b.w",
      List(
        Vector(Cell.Int32(1), Cell.Int32(100)),
        Vector(Cell.Int32(2), Cell.Int32(200)),
        Vector(Cell.Int32(3), Cell.Int32(300)),
        Vector(Cell.Int32(3), Cell.Int32(350)),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Null),
      ),
      input,
    )
  }

  "a predicate in ON" should "keep unmatched left rows when filtering the nullable side" in {
    val _ = agreePaths(
      "select a.id, b.w from a left join b on a.k = b.k and b.w > 250 order by a.id, b.w",
      List(
        Vector(Cell.Int32(1), Cell.Null),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Int32(300)),
        Vector(Cell.Int32(3), Cell.Int32(350)),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Null),
      ),
      input,
    )
    val _ = agreePaths(
      "select a.id, b.w, c.x from a inner join b on a.k = b.k left join c on b.k = c.k and c.x > 2500 order by a.id, b.w",
      List(
        Vector(Cell.Int32(1), Cell.Int32(100), Cell.Null),
        Vector(Cell.Int32(2), Cell.Int32(200), Cell.Null),
        Vector(Cell.Int32(3), Cell.Int32(300), Cell.Int32(3000)),
        Vector(Cell.Int32(3), Cell.Int32(350), Cell.Int32(3000)),
      ),
      input,
    )
  }

  "the same predicate in WHERE" should "drop the unmatched rows the ON form keeps" in {
    val _ = agreePaths(
      "select a.id, b.w from a left join b on a.k = b.k where b.w > 250 order by a.id, b.w",
      List(
        Vector(Cell.Int32(3), Cell.Int32(300)),
        Vector(Cell.Int32(3), Cell.Int32(350)),
      ),
      input,
    )
    val _ = agreePaths(
      "select a.id, b.w, c.x from a inner join b on a.k = b.k left join c on b.k = c.k where c.x > 2500 order by a.id, b.w",
      List(
        Vector(Cell.Int32(3), Cell.Int32(300), Cell.Int32(3000)),
        Vector(Cell.Int32(3), Cell.Int32(350), Cell.Int32(3000)),
      ),
      input,
    )
  }

  "an IS NULL anti-join" should "keep the unmatched rows, on a value column" in {
    val _ = agreePaths(
      "select a.id, b.w from a left join b on a.k = b.k where b.w is null order by a.id",
      List(
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Null),
      ),
      input,
    )
    val _ = agreePaths(
      "select a.id, b.w from a left join b on a.k = b.k where b.w is null and a.id > 3 order by a.id",
      List(
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Null),
      ),
      input,
    )
    val _ = agreePaths(
      "select a.id, b.w, c.x from a inner join b on a.k = b.k left join c on b.k = c.k where c.x is null order by a.id, b.w",
      List(Vector(Cell.Int32(2), Cell.Int32(200), Cell.Null)),
      input,
    )
  }

  "aggregates over the result" should "count and sum the joined rows" in {
    val _ = agreePaths(
      "select count(*), sum(a.v), sum(b.w), sum(c.x) from a inner join b on a.k = b.k left join c on b.k = c.k",
      List(Vector(Cell.Int64(4L), Cell.Int64(90L), Cell.Int64(950L), Cell.Int64(7000L))),
      input,
    )
    val _ = agreePaths(
      "select a.id, count(*) as c, sum(b.w) as sw from a left join b on a.k = b.k group by a.id order by a.id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1L), Cell.Int64(100L)),
        Vector(Cell.Int32(2), Cell.Int64(1L), Cell.Int64(200L)),
        Vector(Cell.Int32(3), Cell.Int64(2L), Cell.Int64(650L)),
        Vector(Cell.Int32(4), Cell.Int64(1L), Cell.Null),
        Vector(Cell.Int32(5), Cell.Int64(1L), Cell.Null),
        Vector(Cell.Int32(6), Cell.Int64(1L), Cell.Null),
      ),
      input,
    )
  }

  "an empty input" should "produce no rows" in {
    val _ = agreePaths(
      "select a.id, b.w, c.x from a inner join b on a.k = b.k left join c on b.k = c.k where a.id > 999 order by a.id",
      List.empty[Vector[Cell]],
      input,
    )
  }

  "IS NULL on a join key" should "currently keep only the null-keyed left row" in {
    // KNOWN MISMATCH (see the assignment Results): DuckDB returns (4, Null), (5, Null),
    // (6, Null) here, because every unmatched left row null-extends b. Scarlet instead
    // carries the left key into b.k on null extension (b.k is 4 and 5, not null), so
    // only the row whose left key is already null survives. The fix belongs to
    // lead-owned join execution (WideJoin / ColumnJoin).
    val (rows, _) =
      samePaths(
        "select a.id, b.w from a left join b on a.k = b.k where b.k is null order by a.id",
        input,
      )
    rows shouldBe List(Vector(Cell.Int32(6), Cell.Null))
    val (keys, _) = samePaths(
      "select a.id, b.k as bk, b.w from a left join b on a.k = b.k order by a.id, b.w",
      input,
    )
    keys shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int32(100)),
      Vector(Cell.Int32(2), Cell.Int32(2), Cell.Int32(200)),
      Vector(Cell.Int32(3), Cell.Int32(3), Cell.Int32(300)),
      Vector(Cell.Int32(3), Cell.Int32(3), Cell.Int32(350)),
      Vector(Cell.Int32(4), Cell.Int32(4), Cell.Null),
      Vector(Cell.Int32(5), Cell.Int32(5), Cell.Null),
      Vector(Cell.Int32(6), Cell.Null, Cell.Null),
    )
  }
