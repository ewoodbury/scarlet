package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1004: constant arithmetic in `IN` and `NOT IN` lists, compared against DuckDB through
 * [[SqlQueryCheck.agreePaths]] (optimize on/off, row path, DuckDB oracle). Covers computed
 * members, `SqlIn.one` with a single computed member, negative and parenthesized constants, INT
 * and BIGINT mixtures, NULL members under `NOT` and `OR`, date and string constant expressions,
 * and computed members inside `CASE` and in `WHERE` on both sides of INNER and LEFT JOINs, over
 * outer rows with duplicates and a null key. `IN` in `HAVING` is refused even for plain literals
 * (lead-owned `SqlGroup`), and constant division by zero and overflow are refused by name, as
 * recorded in the assignment's `## Results`.
 */
final class TestInConstantArithmetic1004 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  // t: a [1999, 2000, 2001, 0, 1999, null], v 10..60, s x/y/z, d day counts 19782..19784.
  private def t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts(
        "a",
        Array(1999, 2000, 2001, 0, 1999, 0),
        Array(true, true, true, true, true, false),
      ),
      WideInput.ints("v", Array(10, 20, 30, 40, 50, 60)),
      WideInput.strings("s", Array("x", "y", "z", "x", "y", "z")),
      WideInput.ints("d", Array(19782, 19783, 19784, 19782, 19783, 19784)),
    ),
    1,
  )

  // u: (1999, p) (2000, q) (2001, r).
  private def u: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k", Array(1999, 2000, 2001)),
      WideInput.strings("name", Array("p", "q", "r")),
    ),
    1,
  )

  // big: (1999, 1) (2000, 2) (2001, 3) (1999, 4), k is Int64.
  private def big: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.longs("k", Array(1999L, 2000L, 2001L, 1999L)),
      WideInput.ints("w", Array(1, 2, 3, 4)),
    ),
    1,
  )

  private def tables: Map[String, Dataset[Row]] = Map("t" -> t, "u" -> u, "big" -> big)

  private def emptyTables: Map[String, Dataset[Row]] =
    tables + ("t_empty" -> DatasetPlans.ofColumns(
      Vector(WideInput.ints("a", Array.empty[Int])),
      1,
    ))

  private def refused(sql: String, message: String): Unit =
    val thrown = intercept[IllegalArgumentException](Sql.run(sql, tables))
    thrown.getMessage should include(message)

  "constant arithmetic in an IN list" should "match DuckDB" in {
    agreePaths(
      "select a, v from t where a in (1999 + 0, 1998 + 2) order by v",
      List(
        Vector(Cell.Int32(1999), Cell.Int32(10)),
        Vector(Cell.Int32(2000), Cell.Int32(20)),
        Vector(Cell.Int32(1999), Cell.Int32(50)),
      ),
      tables,
    )
  }

  "constant arithmetic in a NOT IN list" should "match DuckDB" in {
    agreePaths(
      "select a, v from t where a not in (1999 + 0, 1998 + 2) order by v",
      List(Vector(Cell.Int32(2001), Cell.Int32(30)), Vector(Cell.Int32(0), Cell.Int32(40))),
      tables,
    )
  }

  "a single computed member" should "match DuckDB" in {
    agreePaths(
      "select a, v from t where a in (1999 + 0) order by v",
      List(Vector(Cell.Int32(1999), Cell.Int32(10)), Vector(Cell.Int32(1999), Cell.Int32(50))),
      tables,
    )
  }

  "negative and parenthesized constants" should "match DuckDB" in {
    agreePaths(
      "select a, v from t where a in (-1, (1999 + 0)) order by v",
      List(Vector(Cell.Int32(1999), Cell.Int32(10)), Vector(Cell.Int32(1999), Cell.Int32(50))),
      tables,
    )
  }

  "a computed member in CASE" should "match DuckDB" in {
    agreePaths(
      "select v, case when a in (1999 + 0) then 'hit' else 'miss' end from t order by v",
      List(
        Vector(Cell.Int32(10), Cell.Utf8("hit")),
        Vector(Cell.Int32(20), Cell.Utf8("miss")),
        Vector(Cell.Int32(30), Cell.Utf8("miss")),
        Vector(Cell.Int32(40), Cell.Utf8("miss")),
        Vector(Cell.Int32(50), Cell.Utf8("hit")),
        Vector(Cell.Int32(60), Cell.Utf8("miss")),
      ),
      tables,
    )
  }

  "a computed member in an INNER JOIN condition" should "match DuckDB" in {
    agreePaths(
      "select t.v, u.name from t join u on u.k = t.a and t.a in (1999 + 0, 1998 + 2) order by t.v",
      List(
        Vector(Cell.Int32(10), Cell.Utf8("p")),
        Vector(Cell.Int32(20), Cell.Utf8("q")),
        Vector(Cell.Int32(50), Cell.Utf8("p")),
      ),
      tables,
    )
  }

  "a computed member in a LEFT JOIN WHERE" should "match DuckDB" in {
    agreePaths(
      "select t.v, u.name from t left join u on u.k = t.a where t.a in (1999 + 0, 1998 + 2) order by t.v",
      List(
        Vector(Cell.Int32(10), Cell.Utf8("p")),
        Vector(Cell.Int32(20), Cell.Utf8("q")),
        Vector(Cell.Int32(50), Cell.Utf8("p")),
      ),
      tables,
    )
  }

  "a computed member on the right side of a LEFT JOIN" should "match DuckDB" in {
    agreePaths(
      "select t.v, u.name from t left join u on u.k in (1999 + 0, 1998 + 2) and u.k = t.a order by t.v",
      List(
        Vector(Cell.Int32(10), Cell.Utf8("p")),
        Vector(Cell.Int32(20), Cell.Utf8("q")),
        Vector(Cell.Int32(30), Cell.Null),
        Vector(Cell.Int32(40), Cell.Null),
        Vector(Cell.Int32(50), Cell.Utf8("p")),
        Vector(Cell.Int32(60), Cell.Null),
      ),
      tables,
    )
  }

  "a NULL member under NOT IN" should "match DuckDB" in {
    agreePaths(
      "select a, v from t where a not in (1999 + 0, null) order by v",
      List.empty,
      tables,
    )
  }

  "a NULL member under OR" should "match DuckDB" in {
    agreePaths(
      "select a, v from t where a in (1999 + 0, null) or a = 2001 order by v",
      List(
        Vector(Cell.Int32(1999), Cell.Int32(10)),
        Vector(Cell.Int32(2001), Cell.Int32(30)),
        Vector(Cell.Int32(1999), Cell.Int32(50)),
      ),
      tables,
    )
  }

  "arithmetic over date day counts" should "match DuckDB" in {
    agreePaths(
      "select v from t where d in (19782 + 0, 19781 + 2) order by v",
      List(
        Vector(Cell.Int32(10)),
        Vector(Cell.Int32(20)),
        Vector(Cell.Int32(40)),
        Vector(Cell.Int32(50)),
      ),
      tables,
    )
  }

  "string concatenation in an IN list" should "match DuckDB" in {
    agreePaths(
      "select v, s from t where s in ('x' || 'a', 'y') order by v",
      List(Vector(Cell.Int32(20), Cell.Utf8("y")), Vector(Cell.Int32(50), Cell.Utf8("y"))),
      tables,
    )
  }

  "constant arithmetic over a BIGINT column" should "match DuckDB" in {
    agreePaths(
      "select k, w from big where k in (1999 + 0, 2000 + 1) order by w",
      List(
        Vector(Cell.Int64(1999L), Cell.Int32(1)),
        Vector(Cell.Int64(2001L), Cell.Int32(3)),
        Vector(Cell.Int64(1999L), Cell.Int32(4)),
      ),
      tables,
    )
  }

  "an empty input" should "produce no rows through IN" in {
    agreePaths(
      "select a from t_empty where a in (1999 + 0) order by a",
      List.empty,
      emptyTables,
    )
  }

  "IN in HAVING" should "be refused by name" in {
    refused("select a, count(*) from t group by a having a in (1999, 2000)", "IN is not supported")
  }

  "division by zero in an IN list constant" should "be refused by name" in {
    refused("select v from t where a in (1999 / 0)", "division by zero in an IN list constant")
  }

  "overflow in an IN list constant" should "be refused by name" in {
    refused(
      "select v from t where a in (9223372036854775807 + 1)",
      "integer overflow in an IN list constant",
    )
  }
