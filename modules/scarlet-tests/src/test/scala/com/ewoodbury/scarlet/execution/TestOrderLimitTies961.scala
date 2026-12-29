package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 961: `ORDER BY` with `LIMIT`/`OFFSET`, ties, and nulls, verified with
 * [[SqlQueryCheck.agreePaths]] (optimize on/off, row path, DuckDB oracle). Every query carries a
 * unique tiebreak (`id`, or `s` for grouped rows) so the expected order is total where DuckDB's
 * choice among ties would be unspecified. Scarlet sorts nulls last in both directions and refuses
 * `NULLS FIRST`, so `DESC` queries pin `NULLS LAST` explicitly; the refusal is pinned below.
 */
final class TestOrderLimitTies961 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input(
        "id",
        ColumnKind.Int32,
        Vector(1, 2, 3, 4, 5, 6, 7, 8, 9, 10).map(Cell.Int32.apply),
      ),
      input(
        "k",
        ColumnKind.Int32,
        Vector(
          Cell.Int32(2),
          Cell.Null,
          Cell.Int32(1),
          Cell.Int32(2),
          Cell.Null,
          Cell.Int32(3),
          Cell.Int32(1),
          Cell.Int32(2),
          Cell.Null,
          Cell.Int32(3),
        ),
      ),
      input(
        "v",
        ColumnKind.Int32,
        Vector(10, 20, 30, 40, 50, 60, 70, 80, 90, 100).map(Cell.Int32.apply),
      ),
      input(
        "s",
        ColumnKind.Utf8,
        Vector("b", "a", "c", "b", "a", "d", "c", "b", "a", "d").map(Cell.Utf8.apply),
      ),
    ),
    2,
  )

  private val u: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input(
        "id2",
        ColumnKind.Int32,
        Vector(1, 2, 3, 4, 5, 6).map(Cell.Int32.apply),
      ),
      input(
        "k",
        ColumnKind.Int32,
        Vector(
          Cell.Int32(1),
          Cell.Int32(2),
          Cell.Int32(3),
          Cell.Null,
          Cell.Int32(2),
          Cell.Int32(1),
        ),
      ),
      input(
        "w",
        ColumnKind.Int32,
        Vector(100, 200, 300, 400, 500, 600).map(Cell.Int32.apply),
      ),
    ),
    1,
  )

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input("id", ColumnKind.Int32, Vector.empty),
      input("k", ColumnKind.Int32, Vector.empty),
      input("v", ColumnKind.Int32, Vector.empty),
      input("s", ColumnKind.Utf8, Vector.empty),
    ),
    1,
  )

  private def tables: Map[String, Dataset[Row]] =
    Map("t" -> t, "u" -> u, "e" -> empty)

  private def i(value: Int): Vector[Cell] = Vector(Cell.Int32(value))

  "order by a nullable key ascending" should "put nulls last and break ties by id" in {
    agreePaths(
      "select id, k, v from t order by k asc, id",
      List(
        Vector(Cell.Int32(3), Cell.Int32(1), Cell.Int32(30)),
        Vector(Cell.Int32(7), Cell.Int32(1), Cell.Int32(70)),
        Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(10)),
        Vector(Cell.Int32(4), Cell.Int32(2), Cell.Int32(40)),
        Vector(Cell.Int32(8), Cell.Int32(2), Cell.Int32(80)),
        Vector(Cell.Int32(6), Cell.Int32(3), Cell.Int32(60)),
        Vector(Cell.Int32(10), Cell.Int32(3), Cell.Int32(100)),
        Vector(Cell.Int32(2), Cell.Null, Cell.Int32(20)),
        Vector(Cell.Int32(5), Cell.Null, Cell.Int32(50)),
        Vector(Cell.Int32(9), Cell.Null, Cell.Int32(90)),
      ),
      tables,
    )
  }

  "order by a nullable key descending with nulls last" should "reverse the keys, keep nulls last" in {
    agreePaths(
      "select id, k from t order by k desc nulls last, id",
      List(
        Vector(Cell.Int32(6), Cell.Int32(3)),
        Vector(Cell.Int32(10), Cell.Int32(3)),
        Vector(Cell.Int32(1), Cell.Int32(2)),
        Vector(Cell.Int32(4), Cell.Int32(2)),
        Vector(Cell.Int32(8), Cell.Int32(2)),
        Vector(Cell.Int32(3), Cell.Int32(1)),
        Vector(Cell.Int32(7), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(9), Cell.Null),
      ),
      tables,
    )
  }

  "limit with order by" should "take the first rows" in {
    agreePaths(
      "select id, k from t order by k asc nulls last, id limit 3",
      List(
        Vector(Cell.Int32(3), Cell.Int32(1)),
        Vector(Cell.Int32(7), Cell.Int32(1)),
        Vector(Cell.Int32(1), Cell.Int32(2)),
      ),
      tables,
    )
  }

  "limit and offset with order by" should "take a window after ordering" in {
    agreePaths(
      "select id, k from t order by k desc nulls last, id limit 3 offset 2",
      List(
        Vector(Cell.Int32(1), Cell.Int32(2)),
        Vector(Cell.Int32(4), Cell.Int32(2)),
        Vector(Cell.Int32(8), Cell.Int32(2)),
      ),
      tables,
    )
  }

  "limit 0 with order by" should "return no rows" in {
    agreePaths("select id, k from t order by k asc, id limit 0", List.empty, tables)
  }

  "offset past the end" should "return no rows" in {
    agreePaths("select id, k from t order by k asc, id offset 99", List.empty, tables)
  }

  "offset without limit" should "drop the first rows after ordering" in {
    agreePaths(
      "select id, k from t order by k asc, id offset 3",
      List(
        Vector(Cell.Int32(4), Cell.Int32(2)),
        Vector(Cell.Int32(8), Cell.Int32(2)),
        Vector(Cell.Int32(6), Cell.Int32(3)),
        Vector(Cell.Int32(10), Cell.Int32(3)),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(9), Cell.Null),
      ),
      tables,
    )
  }

  "limit and offset with duplicate keys" should "break ties by id before windowing" in {
    agreePaths(
      "select id, k from t order by k asc, id limit 4 offset 2",
      List(
        Vector(Cell.Int32(1), Cell.Int32(2)),
        Vector(Cell.Int32(4), Cell.Int32(2)),
        Vector(Cell.Int32(8), Cell.Int32(2)),
        Vector(Cell.Int32(6), Cell.Int32(3)),
      ),
      tables,
    )
  }

  "order by an expression" should "sort on the expression with nulls last" in {
    agreePaths(
      "select id, k * 2 as kk from t order by k * 2 desc nulls last, id limit 3",
      List(
        Vector(Cell.Int32(6), Cell.Int32(6)),
        Vector(Cell.Int32(10), Cell.Int32(6)),
        Vector(Cell.Int32(1), Cell.Int32(4)),
      ),
      tables,
    )
  }

  "order by a string key descending" should "take the first rows" in {
    agreePaths(
      "select id, s from t order by s desc nulls last, id limit 4",
      List(
        Vector(Cell.Int32(6), Cell.Utf8("d")),
        Vector(Cell.Int32(10), Cell.Utf8("d")),
        Vector(Cell.Int32(3), Cell.Utf8("c")),
        Vector(Cell.Int32(7), Cell.Utf8("c")),
      ),
      tables,
    )
  }

  "a top-n subquery joined back" should "keep only the top rows on the join" in {
    agreePaths(
      "select topn.id, topn.k, u.id2, u.w from (select id, k from t order by k asc, id limit 4) topn join u on u.k = topn.k order by topn.id, u.id2",
      List(
        Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(2), Cell.Int32(200)),
        Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(5), Cell.Int32(500)),
        Vector(Cell.Int32(3), Cell.Int32(1), Cell.Int32(1), Cell.Int32(100)),
        Vector(Cell.Int32(3), Cell.Int32(1), Cell.Int32(6), Cell.Int32(600)),
        Vector(Cell.Int32(4), Cell.Int32(2), Cell.Int32(2), Cell.Int32(200)),
        Vector(Cell.Int32(4), Cell.Int32(2), Cell.Int32(5), Cell.Int32(500)),
        Vector(Cell.Int32(7), Cell.Int32(1), Cell.Int32(1), Cell.Int32(100)),
        Vector(Cell.Int32(7), Cell.Int32(1), Cell.Int32(6), Cell.Int32(600)),
      ),
      tables,
    )
  }

  "a top-n subquery with limit and offset joined back" should "window before the join" in {
    agreePaths(
      "select topn.id, topn.k from (select id, k from t order by k asc, id limit 3 offset 2) topn order by topn.id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(2)),
        Vector(Cell.Int32(4), Cell.Int32(2)),
        Vector(Cell.Int32(8), Cell.Int32(2)),
      ),
      tables,
    )
  }

  "a left join over a top-n subquery with null keys" should "keep null-key rows unmatched" in {
    agreePaths(
      "select topn.id, topn.k, u.id2 from (select id, k from t order by k asc, id limit 8) topn left join u on u.k = topn.k order by topn.id, u.id2",
      List(
        Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(2)),
        Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(5)),
        Vector(Cell.Int32(2), Cell.Null, Cell.Null),
        Vector(Cell.Int32(3), Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(3), Cell.Int32(1), Cell.Int32(6)),
        Vector(Cell.Int32(4), Cell.Int32(2), Cell.Int32(2)),
        Vector(Cell.Int32(4), Cell.Int32(2), Cell.Int32(5)),
        Vector(Cell.Int32(6), Cell.Int32(3), Cell.Int32(3)),
        Vector(Cell.Int32(7), Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(7), Cell.Int32(1), Cell.Int32(6)),
        Vector(Cell.Int32(8), Cell.Int32(2), Cell.Int32(2)),
        Vector(Cell.Int32(8), Cell.Int32(2), Cell.Int32(5)),
        Vector(Cell.Int32(10), Cell.Int32(3), Cell.Int32(3)),
      ),
      tables,
    )
  }

  "an inner join on a nullable key" should "never match null keys" in {
    agreePaths(
      "select t.id, u.id2 from t join u on u.k = t.k order by t.id, u.id2 limit 6",
      List(
        Vector(Cell.Int32(1), Cell.Int32(2)),
        Vector(Cell.Int32(1), Cell.Int32(5)),
        Vector(Cell.Int32(3), Cell.Int32(1)),
        Vector(Cell.Int32(3), Cell.Int32(6)),
        Vector(Cell.Int32(4), Cell.Int32(2)),
        Vector(Cell.Int32(4), Cell.Int32(5)),
      ),
      tables,
    )
  }

  "the is null anti-join idiom over a nullable key" should "find exactly the null-key rows" in {
    agreePaths(
      "select t.id from t left join u on u.k = t.k where u.id2 is null order by t.id",
      List(i(2), i(5), i(9)),
      tables,
    )
  }

  "order by an aggregate" should "break count ties by the group key" in {
    agreePaths(
      "select s, count(*) as c from t group by s order by c desc, s asc limit 3",
      List(
        Vector(Cell.Utf8("a"), Cell.Int64(3)),
        Vector(Cell.Utf8("b"), Cell.Int64(3)),
        Vector(Cell.Utf8("c"), Cell.Int64(2)),
      ),
      tables,
    )
  }

  "an aggregate top-n subquery joined back" should "keep only the top groups" in {
    // Grouped by the nullable int key: counts are k=2: 3, null: 3, 3: 2, 1: 2. `order by c desc,
    // k desc nulls last` picks k=2 and the null group; the null group matches no t row, so only
    // the k=2 rows come back. (A string-key version of this join is refused by SqlFrom, which
    // stays reserved; see the assignment's Results.)
    agreePaths(
      "select topn.k, topn.c, t.id from (select k, count(*) as c from t group by k order by c desc, k desc nulls last limit 2) topn join t on t.k = topn.k order by topn.k, t.id",
      List(
        Vector(Cell.Int32(2), Cell.Int64(3), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int64(3), Cell.Int32(4)),
        Vector(Cell.Int32(2), Cell.Int64(3), Cell.Int32(8)),
      ),
      tables,
    )
  }

  "order by on an empty input" should "return no rows" in {
    agreePaths("select id, k from e order by k asc, id limit 3", List.empty, tables)
    agreePaths("select id, k from e order by k desc nulls last, id offset 2", List.empty, tables)
  }

  "nulls first" should "stay refused" in {
    refused("select id, k from t order by k asc nulls first", "is not supported", tables)
    refused("select id, k from t order by k desc nulls first", "is not supported", tables)
  }
