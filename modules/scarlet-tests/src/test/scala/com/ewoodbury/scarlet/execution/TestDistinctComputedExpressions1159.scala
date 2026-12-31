package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1159: `SELECT DISTINCT` over computed expressions — arithmetic, `CASE`, `COALESCE`,
 * casts and string functions, with NULLs, duplicates, `ORDER BY` and `LIMIT`, over joins and
 * grouped derived tables — through [[SqlQueryCheck.agreePaths]] against the DuckDB oracle.
 * `ORDER BY` on an unaliased computed expression is refused by name (an alias or ordinal works);
 * `length` returns `Int32` in Scarlet against DuckDB's `Int64`, pinned with `samePaths`. `n / 10`
 * uses Scarlet's integer division, pinned with `samePaths`. `n - n` has no `ORDER BY`, and DuckDB
 * returns those rows in either order, so the pin is Scarlet's order and the same values. A grouped
 * select listing a computed key plus `count(*)` agrees with DuckDB, as do grouped inners that omit
 * the key (1134). `extract(year ...)`, string joins and grouped-computed derived tables are
 * covered by 1106, 1067 and 1018.
 */
final class TestDistinctComputedExpressions1159
    extends AnyFlatSpec
    with SqlBatch
    with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6, 7, 8).map(Cell.Int32.apply)),
        input(
          "n",
          ColumnKind.Int32,
          Vector(
            Cell.Int32(10),
            Cell.Int32(20),
            Cell.Null,
            Cell.Int32(20),
            Cell.Int32(-5),
            Cell.Int32(0),
            Cell.Int32(100),
            Cell.Int32(20),
          ),
        ),
        input(
          "x",
          ColumnKind.Float64,
          Vector(
            Cell.Float64(1.5),
            Cell.Float64(2.0),
            Cell.Null,
            Cell.Float64(2.5),
            Cell.Float64(-1.5),
            Cell.Float64(0.0),
            Cell.Float64(100.25),
            Cell.Float64(2.0),
          ),
        ),
        input(
          "s",
          ColumnKind.Utf8,
          Vector(
            Cell.Utf8("ab"),
            Cell.Utf8("AB"),
            Cell.Utf8("abc"),
            Cell.Utf8("ab"),
            Cell.Utf8(""),
            Cell.Utf8("c"),
            Cell.Utf8("abc"),
            Cell.Null,
          ),
        ),
      ),
      2,
    ),
    "other" -> DatasetPlans.ofColumns(
      Vector(
        input("ok", ColumnKind.Int32, Vector(Cell.Int32(20), Cell.Int32(30), Cell.Int32(99))),
        input("os", ColumnKind.Utf8, Vector(Cell.Utf8("ab"), Cell.Utf8("zz"), Cell.Utf8("ab"))),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector.empty[Cell]),
        input("n", ColumnKind.Int32, Vector.empty[Cell]),
      ),
      1,
    ),
  )

  private def agree(sql: String, rows: List[Vector[Cell]]): Unit =
    val _ = agreePaths(sql, rows, tables)

  private def one(k: Int): List[Vector[Cell]] = List(Vector(Cell.Int32(k)))

  "distinct over arithmetic" should "match DuckDB through an alias" in {
    agree(
      "select distinct n + 1 as v from t order by v",
      List(
        Vector(Cell.Int32(-4)),
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(11)),
        Vector(Cell.Int32(21)),
        Vector(Cell.Int32(101)),
        Vector(Cell.Null),
      ),
    )
    agree(
      "select distinct abs(n) as v from t order by v",
      List(
        Vector(Cell.Int32(0)),
        Vector(Cell.Int32(5)),
        Vector(Cell.Int32(10)),
        Vector(Cell.Int32(20)),
        Vector(Cell.Int32(100)),
        Vector(Cell.Null),
      ),
    )
    // No ORDER BY. DuckDB returns null and 0 in either order; Scarlet keeps first-seen order.
    val (minus, _) = samePaths("select distinct n - n from t", tables)
    minus shouldBe List(Vector(Cell.Int32(0)), Vector(Cell.Null))
    DuckConformance.query("select distinct n - n from t", tables) should contain theSameElementsAs
      minus
  }

  "distinct over arithmetic" should "match DuckDB by ordinal and with LIMIT" in {
    agree(
      "select distinct n + 1 from t order by 1",
      List(
        Vector(Cell.Int32(-4)),
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(11)),
        Vector(Cell.Int32(21)),
        Vector(Cell.Int32(101)),
        Vector(Cell.Null),
      ),
    )
    agree(
      "select distinct n + 1 as v from t order by v desc limit 2",
      List(Vector(Cell.Int32(101)), Vector(Cell.Int32(21))),
    )
    agree(
      "select distinct n from t order by n limit 3",
      List(Vector(Cell.Int32(-5)), Vector(Cell.Int32(0)), Vector(Cell.Int32(10))),
    )
  }

  "distinct over arithmetic" should "use integer division" in {
    // DuckDB divides as doubles (-0.5, 0.0, 1.0, 2.0, 10.0); Scarlet divides as ints.
    val (rows, _) = samePaths("select distinct n / 10 as v from t order by v", tables)
    rows shouldBe List(
      Vector(Cell.Int32(0)),
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(10)),
      Vector(Cell.Null),
    )
  }

  "distinct over case and coalesce" should "match DuckDB" in {
    // Unordered distinct: DuckDB returns the same three values in a different order.
    val (caseRows, _) = samePaths(
      "select distinct case when n > 15 then 'big' when n < 0 then 'neg' else 'small' end from t",
      tables,
    )
    caseRows shouldBe List(
      Vector(Cell.Utf8("small")),
      Vector(Cell.Utf8("big")),
      Vector(Cell.Utf8("neg")),
    )
    agree(
      "select distinct coalesce(n, 0) as v from t order by v",
      List(
        Vector(Cell.Int32(-5)),
        Vector(Cell.Int32(0)),
        Vector(Cell.Int32(10)),
        Vector(Cell.Int32(20)),
        Vector(Cell.Int32(100)),
      ),
    )
    agree(
      "select distinct coalesce(x, 0.0) as v from t order by v",
      List(
        Vector(Cell.Float64(-1.5)),
        Vector(Cell.Float64(0.0)),
        Vector(Cell.Float64(1.5)),
        Vector(Cell.Float64(2.0)),
        Vector(Cell.Float64(2.5)),
        Vector(Cell.Float64(100.25)),
      ),
    )
    val (nullRows, _) = samePaths(
      "select distinct case when n is null then 'missing' else 'present' end from t",
      tables,
    )
    nullRows shouldBe List(Vector(Cell.Utf8("present")), Vector(Cell.Utf8("missing")))
  }

  "distinct over casts and string functions" should "match DuckDB" in {
    agree(
      "select distinct cast(n as bigint) as v from t order by v",
      List(
        Vector(Cell.Int64(-5L)),
        Vector(Cell.Int64(0L)),
        Vector(Cell.Int64(10L)),
        Vector(Cell.Int64(20L)),
        Vector(Cell.Int64(100L)),
        Vector(Cell.Null),
      ),
    )
    // Unordered distincts: DuckDB returns the same values in a different order.
    val (upperRows, _) = samePaths("select distinct upper(s) from t", tables)
    upperRows shouldBe List(
      Vector(Cell.Utf8("AB")),
      Vector(Cell.Utf8("ABC")),
      Vector(Cell.Utf8("")),
      Vector(Cell.Utf8("C")),
      Vector(Cell.Null),
    )
    val (lowerRows, _) = samePaths("select distinct lower(s) from t", tables)
    lowerRows shouldBe List(
      Vector(Cell.Utf8("ab")),
      Vector(Cell.Utf8("abc")),
      Vector(Cell.Utf8("")),
      Vector(Cell.Utf8("c")),
      Vector(Cell.Null),
    )
    val (concatRows, _) = samePaths("select distinct s || '!' from t", tables)
    concatRows shouldBe List(
      Vector(Cell.Utf8("ab!")),
      Vector(Cell.Utf8("AB!")),
      Vector(Cell.Utf8("abc!")),
      Vector(Cell.Utf8("!")),
      Vector(Cell.Utf8("c!")),
      Vector(Cell.Null),
    )
  }

  "distinct over length" should "return Int32" in {
    // DuckDB returns Int64 lengths; Scarlet returns Int32 with the same values.
    val (rows, _) = samePaths("select distinct length(s) as v from t order by v", tables)
    rows shouldBe List(
      Vector(Cell.Int32(0)),
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
      Vector(Cell.Null),
    )
  }

  "distinct over two expressions" should "match DuckDB" in {
    agree(
      "select distinct n + 1 as a, upper(s) as b from t order by a, b",
      List(
        Vector(Cell.Int32(-4), Cell.Utf8("")),
        Vector(Cell.Int32(1), Cell.Utf8("C")),
        Vector(Cell.Int32(11), Cell.Utf8("AB")),
        Vector(Cell.Int32(21), Cell.Utf8("AB")),
        Vector(Cell.Int32(21), Cell.Null),
        Vector(Cell.Int32(101), Cell.Utf8("ABC")),
        Vector(Cell.Null, Cell.Utf8("ABC")),
      ),
    )
  }

  "distinct over a join" should "match DuckDB" in {
    agree("select distinct t.n + 1 as v from t join other on t.n = other.ok order by v", one(21))
    refusedAtCollect(
      "select distinct upper(t.s) from t join other on t.s = other.os",
      "join key",
      tables,
    )
  }

  "distinct over a derived table" should "match DuckDB" in {
    agree(
      "select distinct v from (select n + 1 as v from t) q order by v",
      List(
        Vector(Cell.Int32(-4)),
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(11)),
        Vector(Cell.Int32(21)),
        Vector(Cell.Int32(101)),
        Vector(Cell.Null),
      ),
    )
    agree(
      "select distinct n from (select n, count(*) as c from t group by n) q order by n",
      List(
        Vector(Cell.Int32(-5)),
        Vector(Cell.Int32(0)),
        Vector(Cell.Int32(10)),
        Vector(Cell.Int32(20)),
        Vector(Cell.Int32(100)),
        Vector(Cell.Null),
      ),
    )
    agree(
      "select distinct v from (select n + 1 as v, count(*) as c from t group by n) q order by v",
      List(
        Vector(Cell.Int32(-4)),
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(11)),
        Vector(Cell.Int32(21)),
        Vector(Cell.Int32(101)),
        Vector(Cell.Null),
      ),
    )
  }

  "distinct over an empty input" should "return no rows" in {
    agree("select distinct n + 1 as v from empty order by v", List.empty)
    agree("select distinct n from t where n = 20", one(20))
  }

  "distinct ordered by a bare computed expression" should "be refused" in {
    refusedAtCollect(
      "select distinct n + 1 from t order by n + 1",
      "ORDER BY is not supported",
      tables,
    )
    refusedAtCollect(
      "select distinct cast(n as bigint) from t order by cast(n as bigint)",
      "ORDER BY is not supported",
      tables,
    )
  }
