package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1161: `BETWEEN` and `NOT BETWEEN` with NULL bounds, reversed bounds, mixed
 * int/long/double bounds, dates and strings, in `WHERE`, `CASE`, `HAVING` and a join condition.
 * Every query runs through [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, and
 * the DuckDB oracle).
 *
 * Fixture `t(id, xi, xl, xd, dte, s)`: (1,5,100,1.5,2024-02-29,'banana'),
 * (2,10,200,2.5,2024-01-15,'apple'), (3,NULL,300,NULL,NULL,NULL),
 * (4,1,NULL,0.5,2024-01-16,'cherry'), (5,20,400,3.5,2024-01-17,'Banana'),
 * (6,7,150,-1.5,2024-01-14,'date'), (7,3,50,1.0,2024-01-15,'apple'), (8,9,250,2.0,NULL,'fig'),
 * (9,15,350,4.5,2024-01-18,''); `u(id, lo, hi)`: (1,2,10),(2,100,200).
 */
final class TestBetweenNullBounds1161 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val input: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8, 9)),
        WideInput.nullableInts(
          "xi",
          Array(5, 10, 0, 1, 20, 7, 3, 9, 15),
          Array(true, true, false, true, true, true, true, true, true),
        ),
        WideInput.nullableLongs(
          "xl",
          Array(100, 200, 300, 0, 400, 150, 50, 250, 350),
          Array(true, true, true, false, true, true, true, true, true),
        ),
        WideInput.nullableDoubles(
          "xd",
          Array(1.5, 2.5, 0.0, 0.5, 3.5, -1.5, 1.0, 2.0, 4.5),
          Array(true, true, false, true, true, true, true, true, true),
        ),
        WideInput.nullableDates(
          "dte",
          Array(19782, 19737, 0, 19738, 19739, 19736, 19737, 0, 19740),
          Array(true, true, false, true, true, true, true, false, true),
        ),
        WideInput.nullableStrings(
          "s",
          Array("banana", "apple", "x", "cherry", "Banana", "date", "apple", "fig", ""),
          Array(true, true, false, true, true, true, true, true, true),
        ),
      ),
      1,
    ),
    "u" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2)),
        WideInput.ints("lo", Array(2, 100)),
        WideInput.ints("hi", Array(10, 200)),
      ),
      1,
    ),
  )

  private def agree(sql: String, ids: List[Int]): Unit =
    agreePaths(sql, ids.map(id => Vector(Cell.Int32(id))), input)

  "an int column between int bounds" should "keep the middle values" in {
    agree("select id from t where xi between 2 and 10 order by id", List(1, 2, 6, 7, 8))
  }

  "an int column not between int bounds" should "keep the outside values" in {
    agree("select id from t where xi not between 2 and 10 order by id", List(4, 5, 9))
  }

  "a between with a null lower bound" should "match nothing" in {
    agree("select id from t where xi between null and 10 order by id", List.empty)
  }

  "a between with a null upper bound" should "match nothing" in {
    agree("select id from t where xi between 2 and null order by id", List.empty)
  }

  "a between with both bounds null" should "match nothing" in {
    agree("select id from t where xi between null and null order by id", List.empty)
  }

  "a between with reversed bounds" should "match nothing" in {
    agree("select id from t where xi between 10 and 2 order by id", List.empty)
  }

  "a long column between long bounds" should "keep the middle values" in {
    agree("select id from t where xl between 100 and 300 order by id", List(1, 2, 3, 6, 8))
  }

  "a double column between double bounds" should "keep the middle values" in {
    agree("select id from t where xd between 1.0 and 2.5 order by id", List(1, 2, 7, 8))
  }

  "a double column between int bounds" should "keep the middle values" in {
    agree("select id from t where xd between 1 and 3 order by id", List(1, 2, 7, 8))
  }

  "an int column between double bounds" should "keep the middle values" in {
    agree("select id from t where xi between 2.5 and 9.5 order by id", List(1, 6, 7, 8))
  }

  "a long column between a long and a double bound" should "keep the middle values" in {
    agree("select id from t where xl between 100 and 300.0 order by id", List(1, 2, 3, 6, 8))
  }

  "a date column between date bounds" should "keep the middle dates" in {
    agree(
      "select id from t where dte between date '2024-01-14' and date '2024-02-29' order by id",
      List(1, 2, 4, 5, 6, 7, 9),
    )
  }

  "a date column between a null and a date bound" should "match nothing" in {
    agree("select id from t where dte between null and date '2024-02-29' order by id", List.empty)
  }

  "a string column between string bounds" should "keep the middle strings" in {
    agree("select id from t where s between 'apple' and 'cherry' order by id", List(1, 2, 4, 7))
  }

  "a string column not between string bounds" should "keep the outside strings" in {
    agree(
      "select id from t where s not between 'apple' and 'cherry' order by id",
      List(5, 6, 8, 9),
    )
  }

  "a double column not between double bounds" should "keep the outside values" in {
    agree("select id from t where xd not between 1.0 and 2.5 order by id", List(4, 5, 6, 9))
  }

  "a between inside CASE" should "label the middle values" in {
    agreePaths(
      "select id, case when xi between 2 and 10 then 'mid' else 'out' end from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("mid")),
        Vector(Cell.Int32(2), Cell.Utf8("mid")),
        Vector(Cell.Int32(3), Cell.Utf8("out")),
        Vector(Cell.Int32(4), Cell.Utf8("out")),
        Vector(Cell.Int32(5), Cell.Utf8("out")),
        Vector(Cell.Int32(6), Cell.Utf8("mid")),
        Vector(Cell.Int32(7), Cell.Utf8("mid")),
        Vector(Cell.Int32(8), Cell.Utf8("mid")),
        Vector(Cell.Int32(9), Cell.Utf8("out")),
      ),
      input,
    )
  }

  "a between in HAVING over a group minimum" should "stay refused: DuckDB returns apple, banana, cherry, date, fig" in {
    refused(
      "select s, min(xi) from t group by s having min(xi) between 0 and 10 order by s",
      "BETWEEN is not supported",
      input,
    )
  }

  "a between in a join condition" should "stay refused: DuckDB returns (2,1),(6,1),(7,1),(8,1)" in {
    refused(
      "select t.id, u.id from t join u on t.xi between u.lo and u.hi order by t.id",
      "JOIN is not supported",
      input,
    )
  }

  "a between with an impossible extra filter" should "match nothing" in {
    agree("select id from t where xi between 2 and 10 and xi > 100 order by id", List.empty)
  }
