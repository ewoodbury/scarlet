package com.ewoodbury.scarlet.execution

import java.time.LocalDate

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 842: comparisons, `BETWEEN`, `IN`, `AND`, `OR`, and `NOT` bind in the SELECT list
 * through `SqlPred.condition`, as they already do in `WHERE`. Every query runs through
 * [[SqlQueryCheck.duckPaths]] (optimize on and off, the row path, and the DuckDB oracle); a null
 * operand yields null, not false.
 */
final class TestSelectListBooleanExpressions842
    extends AnyFlatSpec
    with SqlBatch
    with SqlQueryCheck:

  "an int comparison" should "bind in the select list" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Bool(true)),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Bool(true)),
    )
    val _ = agreePaths("select k, i > 0 from t order by k", expected, tables)
    val unequal = List(
      Vector(Cell.Int32(1), Cell.Bool(true)),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Bool(true)),
    )
    val _ = agreePaths("select k, i <> 1 from t order by k", unequal, tables)
  }

  "a text comparison" should "bind in the select list" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Bool(false)),
      Vector(Cell.Int32(2), Cell.Bool(true)),
      Vector(Cell.Int32(3), Cell.Null),
    )
    val _ = agreePaths("select k, s < 'b' from t order by k", expected, tables)
    val equal = List(
      Vector(Cell.Int32(1), Cell.Bool(true)),
      Vector(Cell.Int32(2), Cell.Bool(false)),
      Vector(Cell.Int32(3), Cell.Null),
    )
    val _ = agreePaths("select k, s = 'hello' from t order by k", equal, tables)
  }

  "a double comparison" should "bind in the select list" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Bool(true)),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Bool(true)),
    )
    val _ = agreePaths("select k, x > 1.0 from t order by k", expected, tables)
  }

  "a date comparison" should "bind in the select list" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Bool(true)),
      Vector(Cell.Int32(2), Cell.Bool(false)),
      Vector(Cell.Int32(3), Cell.Null),
    )
    val _ = agreePaths("select k, dt > DATE '2024-02-01' from t order by k", expected, tables)
  }

  "a long comparison" should "bind in the select list" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Null),
      Vector(Cell.Int32(2), Cell.Bool(true)),
      Vector(Cell.Int32(3), Cell.Bool(true)),
    )
    val _ = agreePaths("select k, j >= 7 from t order by k", expected, tables)
  }

  "not of a comparison" should "keep nulls null" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Bool(false)),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Bool(false)),
    )
    val _ = agreePaths("select k, not (i > 0) from t order by k", expected, tables)
  }

  "and of comparisons" should "use three-valued logic" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Null),
      Vector(Cell.Int32(2), Cell.Bool(false)),
      Vector(Cell.Int32(3), Cell.Bool(false)),
    )
    val _ = agreePaths("select k, i > 0 and j < 0 from t order by k", expected, tables)
  }

  "or of comparisons" should "use three-valued logic" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Bool(true)),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Bool(true)),
    )
    val _ = agreePaths("select k, i > 0 or s = 'hello' from t order by k", expected, tables)
  }

  "between" should "bind in the select list" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Bool(false)),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Bool(false)),
    )
    val _ = agreePaths("select k, i between 0 and 3 from t order by k", expected, tables)
  }

  "in" should "bind in the select list" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Bool(false)),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Bool(false)),
    )
    val _ = agreePaths("select k, i in (1, 3) from t order by k", expected, tables)
  }

  "a comparison inside case when" should "bind" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(1)),
      Vector(Cell.Int32(2), Cell.Int32(0)),
      Vector(Cell.Int32(3), Cell.Int32(1)),
    )
    val _ =
      agreePaths("select k, case when i > 0 then 1 else 0 end from t order by k", expected, tables)
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3)),
          WideInput.nullableInts("i", Array(5, 0, 7), Array(true, false, true)),
          WideInput.nullableLongs("j", Array(0L, 9L, 7L), Array(false, true, true)),
          WideInput.nullableDoubles("x", Array(1.5, 0.0, 2.5), Array(true, false, true)),
          WideInput.nullableStrings("s", Array("hello", "a", "z"), Array(true, true, false)),
          WideInput.nullableDates(
            "dt",
            Array(
              LocalDate.of(2024, 2, 15).toEpochDay.toInt,
              LocalDate.of(2024, 1, 15).toEpochDay.toInt,
              LocalDate.of(2024, 2, 1).toEpochDay.toInt,
            ),
            Array(true, true, false),
          ),
        ),
        1,
      ),
    )
