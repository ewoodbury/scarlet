package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Windows over grouped aggregates, verified with [[SqlQueryCheck.agreePaths]] (optimize on and
 * off, the row path, and the DuckDB oracle). Windows over a `GROUP BY` result run through an
 * aliased derived table; a window written in the same grouped select is refused, as `SqlGroup` is
 * on an open lead branch. A window over an ungrouped global aggregate in a derived table is
 * refused the same way an unaliased one is. The `d` group has only NULL `x` values, so its
 * `sum(x)` is NULL. Join keys are ints with distinct column names across the joined tables.
 */
final class TestWindowsOverAggregates1018 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input(
        "g",
        ColumnKind.Utf8,
        Vector(
          Cell.Utf8("a"),
          Cell.Utf8("a"),
          Cell.Utf8("a"),
          Cell.Utf8("b"),
          Cell.Utf8("b"),
          Cell.Utf8("b"),
          Cell.Utf8("c"),
          Cell.Utf8("c"),
          Cell.Utf8("a"),
          Cell.Utf8("d"),
          Cell.Utf8("d"),
        ),
      ),
      input(
        "x",
        ColumnKind.Int32,
        Vector(
          Cell.Int32(10),
          Cell.Int32(20),
          Cell.Null,
          Cell.Int32(5),
          Cell.Int32(15),
          Cell.Null,
          Cell.Null,
          Cell.Int32(30),
          Cell.Int32(10),
          Cell.Null,
          Cell.Null,
        ),
      ),
    ),
    2,
  )

  private val p: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input(
        "pk",
        ColumnKind.Int32,
        Vector(
          Cell.Int32(1),
          Cell.Int32(1),
          Cell.Int32(2),
          Cell.Int32(2),
          Cell.Int32(3),
          Cell.Int32(3),
          Cell.Null,
          Cell.Int32(1),
        ),
      ),
      input(
        "q",
        ColumnKind.Int32,
        Vector(
          Cell.Int32(10),
          Cell.Int32(20),
          Cell.Int32(10),
          Cell.Int32(20),
          Cell.Int32(10),
          Cell.Int32(10),
          Cell.Int32(10),
          Cell.Int32(20),
        ),
      ),
      input(
        "x",
        ColumnKind.Int32,
        Vector(
          Cell.Int32(5),
          Cell.Null,
          Cell.Int32(7),
          Cell.Int32(8),
          Cell.Null,
          Cell.Int32(9),
          Cell.Int32(1),
          Cell.Int32(11),
        ),
      ),
    ),
    2,
  )

  private val w: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input(
        "wk",
        ColumnKind.Int32,
        Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(3), Cell.Int32(1)),
      ),
      input(
        "y",
        ColumnKind.Int32,
        Vector(Cell.Int32(100), Cell.Int32(200), Cell.Int32(300), Cell.Null),
      ),
    ),
    2,
  )

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input("g", ColumnKind.Utf8, Vector.empty),
      input("x", ColumnKind.Int32, Vector.empty),
    ),
    2,
  )

  private val tables: Map[String, Dataset[Row]] =
    Map("t" -> t, "p" -> p, "w" -> w, "empty" -> empty)

  private val groupedBySum: String =
    "(select g, sum(x) as s from t group by g) q"

  private val groupedByCount: String =
    "(select g, count(*) as n from t group by g) q"

  private val joinedGrouped: String =
    "(select a.pk as pk, a.q as q, sum(a.x) as sx, sum(b.y) as sy " +
      "from p as a join w as b on a.pk = b.wk group by a.pk, a.q) q"

  "SUM(COUNT(*)) over all groups" should "agree with DuckDB" in {
    val _ = agreePaths(
      s"select g, n, sum(n) over () as total from $groupedByCount order by g",
      List(
        Vector(Cell.Utf8("a"), Cell.Int64(4L), Cell.Int64(11L)),
        Vector(Cell.Utf8("b"), Cell.Int64(3L), Cell.Int64(11L)),
        Vector(Cell.Utf8("c"), Cell.Int64(2L), Cell.Int64(11L)),
        Vector(Cell.Utf8("d"), Cell.Int64(2L), Cell.Int64(11L)),
      ),
      tables,
    )
  }

  "SUM(SUM(x)) over a partition by the group key" should "agree with DuckDB" in {
    val _ = agreePaths(
      s"select g, s, sum(s) over (partition by g) as ps from $groupedBySum order by g",
      List(
        Vector(Cell.Utf8("a"), Cell.Int64(40L), Cell.Int64(40L)),
        Vector(Cell.Utf8("b"), Cell.Int64(20L), Cell.Int64(20L)),
        Vector(Cell.Utf8("c"), Cell.Int64(30L), Cell.Int64(30L)),
        Vector(Cell.Utf8("d"), Cell.Null, Cell.Null),
      ),
      tables,
    )
  }

  "SUM(SUM(x)) over all groups, with a NULL aggregate" should "agree with DuckDB" in {
    val _ = agreePaths(
      s"select g, s, sum(s) over () as total from $groupedBySum order by g",
      List(
        Vector(Cell.Utf8("a"), Cell.Int64(40L), Cell.Int64(90L)),
        Vector(Cell.Utf8("b"), Cell.Int64(20L), Cell.Int64(90L)),
        Vector(Cell.Utf8("c"), Cell.Int64(30L), Cell.Int64(90L)),
        Vector(Cell.Utf8("d"), Cell.Null, Cell.Int64(90L)),
      ),
      tables,
    )
  }

  "RANK() over SUM(x) descending" should "agree with DuckDB" in {
    val _ = agreePaths(
      s"select g, s, rank() over (order by s desc) as r from $groupedBySum order by g",
      List(
        Vector(Cell.Utf8("a"), Cell.Int64(40L), Cell.Int64(1L)),
        Vector(Cell.Utf8("b"), Cell.Int64(20L), Cell.Int64(3L)),
        Vector(Cell.Utf8("c"), Cell.Int64(30L), Cell.Int64(2L)),
        Vector(Cell.Utf8("d"), Cell.Null, Cell.Int64(4L)),
      ),
      tables,
    )
  }

  "a running SUM over the grouped order" should "agree with DuckDB" in {
    val _ = agreePaths(
      s"select g, s, sum(s) over (order by g rows between unbounded preceding and current row) as run from $groupedBySum order by g",
      List(
        Vector(Cell.Utf8("a"), Cell.Int64(40L), Cell.Int64(40L)),
        Vector(Cell.Utf8("b"), Cell.Int64(20L), Cell.Int64(60L)),
        Vector(Cell.Utf8("c"), Cell.Int64(30L), Cell.Int64(90L)),
        Vector(Cell.Utf8("d"), Cell.Null, Cell.Int64(90L)),
      ),
      tables,
    )
  }

  "COUNT(*) and SUM over an ungrouped input" should "agree with DuckDB" in {
    val expected: List[Vector[Cell]] = List.fill(11)(Vector(Cell.Int64(11L), Cell.Int64(90L)))
    val _ = agreePaths(
      "select count(*) over () as c, sum(x) over () as sx from t order by 1, 2",
      expected,
      tables,
    )
  }

  "SUM(COUNT(x)) over all groups" should "agree with DuckDB" in {
    val _ = agreePaths(
      "select g, c, sum(c) over () as total from (select g, count(x) as c from t group by g) q order by g",
      List(
        Vector(Cell.Utf8("a"), Cell.Int64(3L), Cell.Int64(6L)),
        Vector(Cell.Utf8("b"), Cell.Int64(2L), Cell.Int64(6L)),
        Vector(Cell.Utf8("c"), Cell.Int64(1L), Cell.Int64(6L)),
        Vector(Cell.Utf8("d"), Cell.Int64(0L), Cell.Int64(6L)),
      ),
      tables,
    )
  }

  "a window over a joined input grouped by two keys" should "agree with DuckDB" in {
    val _ = agreePaths(
      s"select q.pk as pk, q.q as q, q.sx as sx, q.sy as sy, rank() over (order by q.sy desc) as r from $joinedGrouped order by q.pk, q.q",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int64(10L), Cell.Int64(100L), Cell.Int64(5L)),
        Vector(Cell.Int32(1), Cell.Int32(20), Cell.Int64(22L), Cell.Int64(200L), Cell.Int64(2L)),
        Vector(Cell.Int32(2), Cell.Int32(10), Cell.Int64(7L), Cell.Int64(200L), Cell.Int64(2L)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int64(8L), Cell.Int64(200L), Cell.Int64(2L)),
        Vector(Cell.Int32(3), Cell.Int32(10), Cell.Int64(9L), Cell.Int64(600L), Cell.Int64(1L)),
      ),
      tables,
    )
  }

  "SUM over a joined input grouped by two keys" should "agree with DuckDB" in {
    val _ = agreePaths(
      s"select q.pk as pk, q.q as q, q.sy as sy, sum(q.sy) over () as total from $joinedGrouped order by q.pk, q.q",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int64(100L), Cell.Int64(1300L)),
        Vector(Cell.Int32(1), Cell.Int32(20), Cell.Int64(200L), Cell.Int64(1300L)),
        Vector(Cell.Int32(2), Cell.Int32(10), Cell.Int64(200L), Cell.Int64(1300L)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int64(200L), Cell.Int64(1300L)),
        Vector(Cell.Int32(3), Cell.Int32(10), Cell.Int64(600L), Cell.Int64(1300L)),
      ),
      tables,
    )
  }

  "HAVING combined with a window over the surviving groups" should "agree with DuckDB" in {
    val _ = agreePaths(
      "select g, s, sum(s) over () as total from (select g, sum(x) as s from t group by g having count(*) > 1) q order by g",
      List(
        Vector(Cell.Utf8("a"), Cell.Int64(40L), Cell.Int64(90L)),
        Vector(Cell.Utf8("b"), Cell.Int64(20L), Cell.Int64(90L)),
        Vector(Cell.Utf8("c"), Cell.Int64(30L), Cell.Int64(90L)),
        Vector(Cell.Utf8("d"), Cell.Null, Cell.Int64(90L)),
      ),
      tables,
    )
  }

  "a window ordered differently from the grouping" should "agree with DuckDB" in {
    val _ = agreePaths(
      s"select g, s, rank() over (order by g) as r from $groupedBySum order by g",
      List(
        Vector(Cell.Utf8("a"), Cell.Int64(40L), Cell.Int64(1L)),
        Vector(Cell.Utf8("b"), Cell.Int64(20L), Cell.Int64(2L)),
        Vector(Cell.Utf8("c"), Cell.Int64(30L), Cell.Int64(3L)),
        Vector(Cell.Utf8("d"), Cell.Null, Cell.Int64(4L)),
      ),
      tables,
    )
  }

  "a derived table filtering the window result" should "agree with DuckDB" in {
    val _ = agreePaths(
      s"select g, s, r from (select g, s, rank() over (order by s desc) as r from $groupedBySum) w where r <= 2 order by g",
      List(
        Vector(Cell.Utf8("a"), Cell.Int64(40L), Cell.Int64(1L)),
        Vector(Cell.Utf8("c"), Cell.Int64(30L), Cell.Int64(2L)),
      ),
      tables,
    )
  }

  "a window over an empty grouped input" should "return no rows" in {
    val _ = agreePaths(
      "select g, s, sum(s) over () as total from (select g, sum(x) as s from empty group by g) q order by g",
      List.empty[Vector[Cell]],
      tables,
    )
  }

  "SUM(COUNT(*)) in one grouped select" should "be refused, as SqlGroup owns grouped selects" in {
    // DuckDB returns (a, 11), (b, 11), (c, 11), (d, 11).
    refused(
      "select g, sum(count(*)) over () as total from t group by g order by g",
      "a grouped select lists the keys",
      tables,
    )
  }

  "RANK() over SUM(x) in one grouped select" should "be refused, as SqlGroup owns grouped selects" in {
    // DuckDB returns (a, 3), (b, 1), (c, 2), (d, 4).
    refused(
      "select g, rank() over (order by sum(x)) as r from t group by g order by g",
      "a grouped select lists the keys",
      tables,
    )
  }

  "SUM(SUM(x)) in one grouped select" should "be refused, as SqlGroup owns grouped selects" in {
    // DuckDB returns (a, 40), (b, 20), (c, 30), (d, null).
    refused(
      "select g, sum(sum(x)) over (partition by g) as ps from t group by g order by g",
      "a grouped select lists the keys",
      tables,
    )
  }

  "a window over an ungrouped global aggregate" should "be refused by name" in {
    // DuckDB returns (11, 11). The parenthesized global aggregate has no supported form.
    refused(
      "select n, sum(n) over () as total from (select count(*) as n from t) q",
      "a parenthesized query is not supported",
      tables,
    )
  }
