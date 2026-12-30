package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}

/**
 * Assignment 1123: WHERE predicates spanning both sides of a join. Cross-side comparisons,
 * expressions, ORs, and right-side filters on LEFT joins agree with DuckDB, as do multi-way joins
 * whose later `ON` references the first table, and later `ON`s referencing the middle table's key
 * on left joins. An inner join on the middle table's key is still refused, naming the duplicate
 * column names.
 */
final class TestFiltersAcrossJoinSides1123 extends AnyFlatSpec with SqlQueryCheck:

  private val l: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5)),
      WideInput.nullableInts("k", Array(1, 2, 3, 0, 2), Array(true, true, true, false, true)),
      WideInput.ints("v", Array(10, 20, 30, 40, 50)),
    ),
    1,
  )

  private val r: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts("k", Array(1, 2, 2, 3, 0), Array(true, true, true, true, false)),
      WideInput.ints("w", Array(100, 200, 210, 300, 400)),
    ),
    1,
  )

  private val m: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k", Array(1, 2, 3)),
      WideInput.ints("x", Array(1000, 2000, 3000)),
    ),
    1,
  )

  private val rEmpty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts("k", Array.empty[Int], Array.empty[Boolean]),
      WideInput.ints("w", Array.empty[Int]),
    ),
    1,
  )

  private val input: Map[String, Dataset[Row]] = Map("l" -> l, "r" -> r, "m" -> m, "re" -> rEmpty)

  private def joined(rows: List[List[Int]]): List[Vector[Cell]] =
    rows.map(row => row.map(v => Cell.Int32(v)).toVector)

  "inner joins with cross-side WHERE predicates" should "agree with DuckDB" in {
    agreePaths(
      "select l.id, v, w from l join r on l.k = r.k where l.v < r.w order by l.id, w",
      joined(
        List(
          List(1, 10, 100),
          List(2, 20, 200),
          List(2, 20, 210),
          List(3, 30, 300),
          List(5, 50, 200),
          List(5, 50, 210),
        ),
      ),
      input,
    )
    agreePaths(
      "select l.id, v, w from l join r on l.k = r.k where r.w > l.v * 10 order by l.id, w",
      joined(List(List(2, 20, 210))),
      input,
    )
    agreePaths(
      "select l.id, v, w from l join r on l.k = r.k where l.v = r.w / 10 order by l.id, w",
      joined(List(List(1, 10, 100), List(2, 20, 200), List(3, 30, 300))),
      input,
    )
    agreePaths(
      "select l.id, v, w from l join r on l.k = r.k where l.v > r.w order by l.id, w",
      List.empty,
      input,
    )
    agreePaths(
      "select l.id, v, w from l join r on l.k = r.k where l.v > 25 or r.w < 150 order by l.id, w",
      joined(List(List(1, 10, 100), List(3, 30, 300), List(5, 50, 200), List(5, 50, 210))),
      input,
    )
  }

  "LEFT joins with cross-side WHERE predicates" should "agree with DuckDB" in {
    agreePaths(
      "select l.id, v, w from l left join r on l.k = r.k where r.w > 150 order by l.id, w",
      joined(
        List(
          List(2, 20, 200),
          List(2, 20, 210),
          List(3, 30, 300),
          List(5, 50, 200),
          List(5, 50, 210),
        ),
      ),
      input,
    )
    agreePaths(
      "select l.id, v, w from l left join r on l.k = r.k where l.v < r.w order by l.id, w",
      joined(
        List(
          List(1, 10, 100),
          List(2, 20, 200),
          List(2, 20, 210),
          List(3, 30, 300),
          List(5, 50, 200),
          List(5, 50, 210),
        ),
      ),
      input,
    )
    agreePaths(
      "select l.id, v, w from l left join r on l.k = r.k where r.k is null order by l.id",
      List(Vector(Cell.Int32(4), Cell.Int32(40), Cell.Null)),
      input,
    )
    agreePaths(
      "select l.id, v, w from l left join r on l.k = r.k where l.v + r.w > 200 order by l.id, w",
      joined(
        List(
          List(2, 20, 200),
          List(2, 20, 210),
          List(3, 30, 300),
          List(5, 50, 200),
          List(5, 50, 210),
        ),
      ),
      input,
    )
    agreePaths(
      "select l.id, v, w from l left join r on l.k = r.k where l.v > 25 or r.w < 150 order by l.id, w",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(100)),
        Vector(Cell.Int32(3), Cell.Int32(30), Cell.Int32(300)),
        Vector(Cell.Int32(4), Cell.Int32(40), Cell.Null),
        Vector(Cell.Int32(5), Cell.Int32(50), Cell.Int32(200)),
        Vector(Cell.Int32(5), Cell.Int32(50), Cell.Int32(210)),
      ),
      input,
    )
    agreePaths(
      "select l.id, v, w from l left join r on l.k = r.k where l.v = r.w order by l.id, w",
      List.empty,
      input,
    )
  }

  it should "agree on empty inputs" in {
    agreePaths(
      "select l.id, v, w from l join re on l.k = re.k where l.v < re.w order by l.id",
      List.empty,
      input,
    )
    agreePaths(
      "select l.id, v, w from l left join re on l.k = re.k where l.v < re.w order by l.id",
      List.empty,
      input,
    )
  }

  "multi-way joins with cross-side WHERE predicates" should "agree with DuckDB" in {
    agreePaths(
      "select l.id, v, w, x from l join r on l.k = r.k join m on r.k = m.k where l.v < r.w and r.w < m.x order by l.id, w",
      joined(
        List(
          List(1, 10, 100, 1000),
          List(2, 20, 200, 2000),
          List(2, 20, 210, 2000),
          List(3, 30, 300, 3000),
          List(5, 50, 200, 2000),
          List(5, 50, 210, 2000),
        ),
      ),
      input,
    )
    agreePaths(
      "select l.id, v, w, x from l left join r on l.k = r.k left join m on l.k = m.k where r.w is null or m.x > 2500 order by l.id, w",
      List(
        Vector(Cell.Int32(3), Cell.Int32(30), Cell.Int32(300), Cell.Int32(3000)),
        Vector(Cell.Int32(4), Cell.Int32(40), Cell.Null, Cell.Null),
      ),
      input,
    )
    agreePaths(
      "select l.id, v, w, x from l join r on l.k = r.k left join m on r.k = m.k where l.v < r.w and r.w < m.x order by l.id, w",
      joined(
        List(
          List(1, 10, 100, 1000),
          List(2, 20, 200, 2000),
          List(2, 20, 210, 2000),
          List(3, 30, 300, 3000),
          List(5, 50, 200, 2000),
          List(5, 50, 210, 2000),
        ),
      ),
      input,
    )
  }

  it should "agree when a later ON references the middle table's key on left joins" in {
    agreePaths(
      "select l.id, v, w, x from l left join r on l.k = r.k left join m on r.k = m.k where r.w is null or m.x > 2500 order by l.id, w",
      List(
        Vector(Cell.Int32(3), Cell.Int32(30), Cell.Int32(300), Cell.Int32(3000)),
        Vector(Cell.Int32(4), Cell.Int32(40), Cell.Null, Cell.Null),
      ),
      input,
    )
    agreePaths(
      "select l.id, v, w, x from l left join r on l.k = r.k left join m on r.k = m.k order by l.id, w",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(100), Cell.Int32(1000)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(200), Cell.Int32(2000)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(210), Cell.Int32(2000)),
        Vector(Cell.Int32(3), Cell.Int32(30), Cell.Int32(300), Cell.Int32(3000)),
        Vector(Cell.Int32(4), Cell.Int32(40), Cell.Null, Cell.Null),
        Vector(Cell.Int32(5), Cell.Int32(50), Cell.Int32(200), Cell.Int32(2000)),
        Vector(Cell.Int32(5), Cell.Int32(50), Cell.Int32(210), Cell.Int32(2000)),
      ),
      input,
    )
  }

  it should "refuse an inner join on the middle table's key" in {
    refusedAtCollect(
      "select l.id, v, w, x from l left join r on l.k = r.k join m on r.k = m.k where l.v < r.w order by l.id, w",
      "column names must be unique",
      input,
    )
  }
