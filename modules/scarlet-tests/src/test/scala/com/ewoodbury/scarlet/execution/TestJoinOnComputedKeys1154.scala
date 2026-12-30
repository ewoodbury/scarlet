package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1154: joins on computed keys — one-sided arithmetic, case functions, casts between
 * int and long, and `COALESCE` of a key, inner and left, with NULLs and duplicate keys. The plain
 * equi join agrees through [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, and
 * the DuckDB oracle); every computed-key shape is refused by name in `SqlFrom.equiKeys` (`that SQL
 * syntax is not supported`, on the reserved-file list), with DuckDB's answer recorded in each test
 * name.
 *
 * Fixture `l(id, k, s)`: (1,1,'A'),(2,2,'B'),(3,3,'a'),(4,NULL,'C'),(5,2,'B'),(6,4,'D');
 * `r(k, lg, s)`: (2,2,'a'),(3,3,'b'),(4,4,'c'),(5,5,'d'),(NULL,6,'e'),(2,7,'A'); `e(k)`: empty.
 */
final class TestJoinOnComputedKeys1154 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val input: Map[String, Dataset[Row]] = Map(
    "l" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5, 6)),
        WideInput
          .nullableInts("k", Array(1, 2, 3, 0, 2, 4), Array(true, true, true, false, true, true)),
        WideInput.strings("s", Array("A", "B", "a", "C", "B", "D")),
      ),
      1,
    ),
    "r" -> DatasetPlans.ofColumns(
      Vector(
        WideInput
          .nullableInts("k", Array(2, 3, 4, 5, 0, 2), Array(true, true, true, true, false, true)),
        WideInput.ints("lg", Array(2, 3, 4, 5, 6, 7)),
        WideInput.strings("s", Array("a", "b", "c", "d", "e", "A")),
      ),
      1,
    ),
    "e" -> DatasetPlans.ofColumns(Vector(WideInput.ints("k", Array.empty[Int])), 1),
  )

  "a plain equi join" should "match on the shared key" in {
    agreePaths(
      "select l.id, r.k from l join r on l.k = r.k order by l.id, r.k",
      List(
        Vector(Cell.Int32(2), Cell.Int32(2)),
        Vector(Cell.Int32(2), Cell.Int32(2)),
        Vector(Cell.Int32(3), Cell.Int32(3)),
        Vector(Cell.Int32(5), Cell.Int32(2)),
        Vector(Cell.Int32(5), Cell.Int32(2)),
        Vector(Cell.Int32(6), Cell.Int32(4)),
      ),
      input,
    )
  }

  "an inner join on k + 1" should "stay refused: DuckDB returns (1,2),(1,2),(2,3),(3,4),(5,3),(6,5)" in {
    refused(
      "select l.id, r.k from l join r on l.k + 1 = r.k order by l.id, r.k",
      "that SQL syntax",
      input,
    )
  }

  "an inner join on k - 1" should "stay refused: DuckDB returns (3,2),(6,3)" in {
    refused(
      "select l.id, r.k from l join r on l.k - 1 = r.k order by l.id",
      "that SQL syntax",
      input,
    )
  }

  "an inner join on k * 2" should "stay refused: DuckDB returns (1,2),(1,2),(2,4),(5,4)" in {
    refused(
      "select l.id, r.k from l join r on l.k * 2 = r.k order by l.id, r.k",
      "that SQL syntax",
      input,
    )
  }

  "an inner join on lower(s)" should "stay refused: DuckDB returns (1,2),(2,3),(3,2),(4,4),(5,3),(6,5)" in {
    refused(
      "select l.id, r.k from l join r on lower(l.s) = r.s order by l.id",
      "that SQL syntax",
      input,
    )
  }

  "an inner join on upper(s)" should "stay refused: DuckDB returns (1,2)" in {
    refused(
      "select l.id, r.k from l join r on upper(l.s) = r.s order by l.id",
      "that SQL syntax",
      input,
    )
  }

  "an inner join casting the left key to bigint" should "stay refused: DuckDB returns (2,2),(2,2),(5,2),(5,2)" in {
    refused(
      "select l.id, r.lg from l join r on cast(l.k as bigint) = r.lg order by l.id, r.lg",
      "that SQL syntax",
      input,
    )
  }

  "an inner join casting the right key to bigint" should "stay refused: DuckDB returns (2,2),(2,2),(3,3),(5,2),(5,2),(6,4)" in {
    refused(
      "select l.id, r.k from l join r on l.k = cast(r.k as bigint) order by l.id, r.k",
      "that SQL syntax",
      input,
    )
  }

  "an inner join on coalesce of the left key" should "stay refused: DuckDB returns (2,2),(2,2),(3,3),(5,2),(5,2),(6,4)" in {
    refused(
      "select l.id, r.k from l join r on coalesce(l.k, 0) = r.k order by l.id, r.k",
      "that SQL syntax",
      input,
    )
  }

  "a left join on k + 1" should "stay refused: DuckDB returns (1,2),(1,2),(2,3),(3,4),(4,null),(5,3),(6,5)" in {
    refused(
      "select l.id, r.k from l left join r on l.k + 1 = r.k order by l.id, r.k",
      "that SQL syntax",
      input,
    )
  }

  "a left join on lower(s)" should "stay refused: DuckDB returns (1,2),(2,3),(3,2),(4,4),(5,3),(6,5)" in {
    refused(
      "select l.id, r.k from l left join r on lower(l.s) = r.s order by l.id",
      "that SQL syntax",
      input,
    )
  }

  "an inner join on k + 10" should "stay refused: DuckDB returns no rows" in {
    refused(
      "select l.id, r.k from l join r on l.k + 10 = r.k order by l.id",
      "that SQL syntax",
      input,
    )
  }

  "a left join on k + 10" should "stay refused: DuckDB returns all six left rows with null r.k" in {
    refused(
      "select l.id, r.k from l left join r on l.k + 10 = r.k order by l.id",
      "that SQL syntax",
      input,
    )
  }

  "an inner join on a computed key against an empty table" should "stay refused: DuckDB returns no rows" in {
    refused(
      "select l.id, e.k from l join e on l.k + 1 = e.k order by l.id",
      "that SQL syntax",
      input,
    )
  }

  "an inner join on abs of a difference" should "stay refused: DuckDB returns (6,2),(6,2)" in {
    refused(
      "select l.id, r.k from l join r on abs(l.k - 2) = r.k order by l.id",
      "that SQL syntax",
      input,
    )
  }

  "an inner join with a second condition" should "stay refused: DuckDB returns (2,3),(3,4),(5,3),(6,5)" in {
    refused(
      "select l.id, r.k from l join r on l.k + 1 = r.k and l.k > 1 order by l.id",
      "that SQL syntax",
      input,
    )
  }

  "an inner join on cast keys to varchar" should "stay refused: DuckDB returns (2,2),(2,2),(3,3),(5,2),(5,2),(6,4)" in {
    refused(
      "select l.id, r.k from l join r on cast(l.k as varchar) = cast(r.k as varchar) order by l.id, r.k",
      "that SQL syntax",
      input,
    )
  }
