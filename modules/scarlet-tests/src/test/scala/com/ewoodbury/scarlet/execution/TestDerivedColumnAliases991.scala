package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Derived tables with a column alias list against the DuckDB oracle: plain, grouped, joined, and
 * set-operation bodies; nested renames; an outer join against a renamed derived table; aggregates
 * over renamed columns; a short list that renames only the prefix; and a list that is too long.
 * `NULL`s, an empty input, and duplicates are included. Every query runs through
 * [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, and the DuckDB oracle).
 */
final class TestDerivedColumnAliases991 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8)),
        WideInput.nullableInts(
          "v",
          Array(10, 20, 0, 40, 50, 60, 10, 0),
          Array(true, true, false, true, true, true, true, false),
        ),
        WideInput.nullableStrings(
          "s",
          Array("a", "b", "a", "c", "b", "c", "a", "d"),
          Array(true, true, true, true, true, false, true, true),
        ),
      ),
      2,
    ),
    "u" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2, 3)),
        WideInput.ints("w", Array(100, 200, 300)),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array.emptyIntArray),
        WideInput.nullableInts("v", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableStrings("s", Array.empty[String], Array.emptyBooleanArray),
      ),
      1,
    ),
  )

  private def kv(pairs: (Int, Cell)*): List[Vector[Cell]] =
    pairs.map { case (k, v) => Vector(Cell.Int32(k), v) }.toList

  private def ks(values: Int*): List[Vector[Cell]] =
    values.map(k => Vector(Cell.Int32(k))).toList

  "a plain derived table with an alias list" should "rename its columns" in {
    agreePaths(
      "select d.x, d.y from (select k, v from t) d(x, y) order by d.x",
      kv(
        1 -> Cell.Int32(10),
        2 -> Cell.Int32(20),
        3 -> Cell.Null,
        4 -> Cell.Int32(40),
        5 -> Cell.Int32(50),
        6 -> Cell.Int32(60),
        7 -> Cell.Int32(10),
        8 -> Cell.Null,
      ),
      tables,
    )
    agreePaths(
      "select d.x, d.y from (select k + 1, v * 2 from t) d(x, y) order by d.x",
      kv(
        2 -> Cell.Int32(20),
        3 -> Cell.Int32(40),
        4 -> Cell.Null,
        5 -> Cell.Int32(80),
        6 -> Cell.Int32(100),
        7 -> Cell.Int32(120),
        8 -> Cell.Int32(20),
        9 -> Cell.Null,
      ),
      tables,
    )
  }

  "a grouped derived table with an alias list" should "rename the group and count" in {
    agreePaths(
      "select g, c from (select s, count(*) from t group by s) d(g, c) order by g",
      List(
        Vector(Cell.Utf8("a"), Cell.Int64(3)),
        Vector(Cell.Utf8("b"), Cell.Int64(2)),
        Vector(Cell.Utf8("c"), Cell.Int64(1)),
        Vector(Cell.Utf8("d"), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
      tables,
    )
  }

  "a derived table over joined tables" should "rename every output column" in {
    agreePaths(
      "select d.x, d.y, d.z from (select t.k as a, t.v as b, u.w as c " +
        "from t join u on t.k = u.k) d(x, y, z) order by d.x",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(100)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(200)),
        Vector(Cell.Int32(3), Cell.Null, Cell.Int32(300)),
      ),
      tables,
    )
    agreePaths(
      "select d.x, d.y from (select k, v from t where k <= 4) d(x, y) join u on d.x = u.k " +
        "order by d.x",
      kv(1 -> Cell.Int32(10), 2 -> Cell.Int32(20), 3 -> Cell.Null),
      tables,
    )
  }

  "a derived table over a set operation" should "rename and keep duplicates" in {
    agreePaths(
      "select x from (select k from t union all select k from u) d(x) order by x",
      ks(1, 1, 2, 2, 3, 3, 4, 5, 6, 7, 8),
      tables,
    )
    agreePaths(
      "select x from (select k from t union all select k from t) d(x) order by x",
      ks(1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8),
      tables,
    )
    agreePaths(
      "select d.x from (select distinct k from t) d(x) order by d.x",
      ks(1, 2, 3, 4, 5, 6, 7, 8),
      tables,
    )
  }

  "nested derived tables" should "rename again at each level" in {
    agreePaths(
      "select e.p, e.q from (select x, y from (select k, v from t) d(x, y)) e(p, q) order by e.p",
      kv(
        1 -> Cell.Int32(10),
        2 -> Cell.Int32(20),
        3 -> Cell.Null,
        4 -> Cell.Int32(40),
        5 -> Cell.Int32(50),
        6 -> Cell.Int32(60),
        7 -> Cell.Int32(10),
        8 -> Cell.Null,
      ),
      tables,
    )
  }

  "an outer join against a renamed derived table" should "null the unmatched side" in {
    agreePaths(
      "select d.x, u.w from (select k, v from t) d(x, y) left join u on d.x = u.k " +
        "order by d.x, u.w",
      List(
        Vector(Cell.Int32(1), Cell.Int32(100)),
        Vector(Cell.Int32(2), Cell.Int32(200)),
        Vector(Cell.Int32(3), Cell.Int32(300)),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Null),
        Vector(Cell.Int32(7), Cell.Null),
        Vector(Cell.Int32(8), Cell.Null),
      ),
      tables,
    )
  }

  "aggregates over renamed columns" should "use the alias names" in {
    agreePaths(
      "select sum(y), max(y) from (select k, v from t) d(x, y)",
      List(Vector(Cell.Int64(190), Cell.Int32(60))),
      tables,
    )
    agreePaths(
      "select d.x, d.y from (select k, v from t) d(x, y) where d.y > 15 order by d.x",
      kv(2 -> Cell.Int32(20), 4 -> Cell.Int32(40), 5 -> Cell.Int32(50), 6 -> Cell.Int32(60)),
      tables,
    )
    agreePaths(
      "select d.x from (select k from t where v > 15) d(x) order by d.x",
      ks(2, 4, 5, 6),
      tables,
    )
  }

  "a short alias list" should "rename only the prefix and keep the rest" in {
    agreePaths(
      "select d.x, d.v from (select k, v from t) d(x) order by d.x",
      kv(
        1 -> Cell.Int32(10),
        2 -> Cell.Int32(20),
        3 -> Cell.Null,
        4 -> Cell.Int32(40),
        5 -> Cell.Int32(50),
        6 -> Cell.Int32(60),
        7 -> Cell.Int32(10),
        8 -> Cell.Null,
      ),
      tables,
    )
    agreePaths(
      "select d.x from (select k from empty) d(x) order by d.x",
      List.empty,
      tables,
    )
  }

  "an alias list that is too long" should "be refused by name" in {
    refused(
      "select d.x, d.y, d.z from (select k, v from t) d(x, y, z) order by d.x",
      "the derived table names a different width",
      tables,
    )
  }

  "an alias list differing only in case" should "keep the inner names" in {
    agreePaths(
      "select d.K, d.V from (select k, v from t) d(K, V) order by d.K",
      kv(
        1 -> Cell.Int32(10),
        2 -> Cell.Int32(20),
        3 -> Cell.Null,
        4 -> Cell.Int32(40),
        5 -> Cell.Int32(50),
        6 -> Cell.Int32(60),
        7 -> Cell.Int32(10),
        8 -> Cell.Null,
      ),
      tables,
    )
  }

  "a derived table with its own ORDER BY and LIMIT" should "limit before the outer read" in {
    agreePaths(
      "select x, y from (select k, v from t order by k limit 3) d(x, y) order by x",
      kv(1 -> Cell.Int32(10), 2 -> Cell.Int32(20), 3 -> Cell.Null),
      tables,
    )
  }

  "a join of two renamed derived tables" should "be refused on duplicate column names" in {
    // DuckDB returns (1, 1), (2, 2), (3, 3). Both sides carry the same column names, which the
    // wide pack refuses; the qualified-name handling is the lead's. Recorded in Results.
    refusedAtCollect(
      "select a.x, b.p from (select k from t) a(x) join (select k from u) b(p) " +
        "on a.x = b.p order by a.x",
      "column names must be unique",
      tables,
    )
  }

  "grouping by renamed columns alone" should "be refused by name" in {
    // DuckDB returns the eight rows. The group shape (keys only, no aggregates) is not a
    // supported group form; that limitation lives in SqlGroup, on a lead branch. Recorded
    // in Results.
    refusedAtCollect(
      "select d.x, d.y from (select k, v from t) d(x, y) group by d.x, d.y order by d.x",
      "a grouped select lists the keys",
      tables,
    )
  }
