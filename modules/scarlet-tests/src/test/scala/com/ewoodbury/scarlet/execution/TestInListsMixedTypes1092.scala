package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1092: `IN` and `NOT IN` literal lists with NULL members, mixed INTEGER/BIGINT/DOUBLE
 * literals, expressions on the left side, long lists and strings, in WHERE, CASE and join
 * predicates. NULL semantics for single-column lists were pinned in 976; this suite takes the
 * mixed-type, expression and long-list forms. Every query runs through
 * [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, and the DuckDB oracle), except
 * shapes Scarlet refuses by name, pinned with [[SqlQueryCheck.refused]].
 */
final class TestInListsMixedTypes1092 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8, 9, 10)),
      WideInput.nullableInts(
        "k",
        Array(1, 2, 3, 4, 5, 0, 1, 2, 10, 7),
        Array(true, true, true, true, true, false, true, true, true, true),
      ),
      WideInput.ints("v", Array(10, 20, 30, 40, 50, 60, 70, 80, 90, 100)),
    ),
    2,
  )

  private val u: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4)),
      WideInput.longs("k", Array(1L, 2L, 9007199254740993L, 4L)),
    ),
    2,
  )

  private val d: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5)),
      WideInput.doubles("x", Array(1.5, 2.5, 3.5, 4.5, 1.5)),
    ),
    2,
  )

  private val s: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6)),
      WideInput.nullableStrings(
        "name",
        Array("a", "b", "c", "d", "a", "x"),
        Array(true, true, true, true, true, false),
      ),
    ),
    2,
  )

  private val tables: Map[String, Dataset[Row]] = Map("t" -> t, "u" -> u, "d" -> d, "s" -> s)

  private def ids(expected: List[Int]): List[Vector[Cell]] =
    expected.map(id => Vector(Cell.Int32(id)))

  "an int list" should "keep the members" in {
    agreePaths(
      "select id from t where k in (1, 2, 3) order by id",
      ids(List(1, 2, 3, 7, 8)),
      tables,
    )
  }

  "a not-in int list" should "exclude members and null keys" in {
    agreePaths(
      "select id from t where k not in (1, 2) order by id",
      ids(List(3, 4, 5, 9, 10)),
      tables,
    )
  }

  "a null member" should "not change the in set" in {
    agreePaths(
      "select id from t where k in (1, 2, null) order by id",
      ids(List(1, 2, 7, 8)),
      tables,
    )
  }

  "a null member" should "empty the not-in set" in {
    agreePaths(
      "select id from t where k not in (1, 2, null) order by id",
      List.empty[Vector[Cell]],
      tables,
    )
  }

  "an expression on the left" should "test the computed value" in {
    agreePaths("select id from t where k + 0 in (2, 3) order by id", ids(List(2, 3, 8)), tables)
  }

  "an expression in the list" should "test the computed member" in {
    agreePaths(
      "select id from t where v in (10, 30, 99 + 1) order by id",
      ids(List(1, 3, 10)),
      tables,
    )
  }

  "a long key" should "match int literals" in {
    agreePaths("select id from u where k in (1, 2, 3) order by id", ids(List(1, 2)), tables)
  }

  "a long key" should "match a bigint literal by arithmetic" in {
    agreePaths(
      "select id from u where k in (9007199254740991 + 2, 2) order by id",
      ids(List(2, 3)),
      tables,
    )
  }

  "a double list" should "keep the exact members" in {
    agreePaths(
      "select id from d where x in (1.5, 2.5, 3.5) order by id",
      ids(List(1, 2, 3, 5)),
      tables,
    )
  }

  "a mixed int and double list" should "stay refused by name: a double member in an int list" in {
    // DuckDB returns ids 2 and 8 (the int member 2 matches, 1.5 matches nothing). SqlIn.one
    // takes no mixed-kind member.
    refused(
      "select id from t where k in (1.5, 2) order by id",
      "that SQL syntax is not supported",
      tables,
    )
  }

  "a case over the list" should "flag the members" in {
    agreePaths(
      "select id, case when k in (1, 2) then 1 else 0 end from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(1)),
        Vector(Cell.Int32(3), Cell.Int32(0)),
        Vector(Cell.Int32(4), Cell.Int32(0)),
        Vector(Cell.Int32(5), Cell.Int32(0)),
        Vector(Cell.Int32(6), Cell.Int32(0)),
        Vector(Cell.Int32(7), Cell.Int32(1)),
        Vector(Cell.Int32(8), Cell.Int32(1)),
        Vector(Cell.Int32(9), Cell.Int32(0)),
        Vector(Cell.Int32(10), Cell.Int32(0)),
      ),
      tables,
    )
  }

  "a long list" should "keep every row under one hundred" in {
    agreePaths(
      s"select id from t where v in (${(1 to 100).mkString(", ")}) order by id",
      ids((1 to 10).toList),
      tables,
    )
  }

  "a long list" should "keep only the members" in {
    agreePaths(
      s"select id from t where k in (${(1 to 100).filter(_ % 2 == 1).mkString(", ")}) order by id",
      ids(List(1, 3, 5, 7, 10)),
      tables,
    )
  }

  "a string list" should "keep the members" in {
    agreePaths(
      "select id from s where name in ('a', 'b', 'c') order by id",
      ids(List(1, 2, 3, 5)),
      tables,
    )
  }

  "a string not-in list" should "exclude members and null keys" in {
    agreePaths(
      "select id from s where name not in ('a', 'b') order by id",
      ids(List(3, 4)),
      tables,
    )
  }

  "a string list with a null member" should "empty the not-in set" in {
    agreePaths(
      "select id from s where name not in ('a', 'b', null) order by id",
      List.empty[Vector[Cell]],
      tables,
    )
  }

  "a duplicated list" should "keep the members once" in {
    agreePaths(
      "select id from t where k in (1, 1, 2, 2) order by id",
      ids(List(1, 2, 7, 8)),
      tables,
    )
  }

  "a covering not-in list" should "keep no rows" in {
    agreePaths(
      "select id from t where k not in (1, 2, 3, 4, 5, 7, 10) order by id",
      List.empty[Vector[Cell]],
      tables,
    )
  }

  "an in list after a join" should "stay refused at collect: the join cannot be lowered" in {
    // DuckDB returns ids 1, 2, 7 and 8. PhysicalPlanner.fallback refuses the lowered join.
    refusedAtCollect(
      "select t.id from t join u on u.k = t.k where t.k in (1, 2) order by t.id",
      "Join could not be lowered onto Executor",
      tables,
    )
  }
