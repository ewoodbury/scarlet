package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1249: a string literal beside a computed string expression binds as text, on either
 * side and for all six comparison operators. A date-shaped literal beside a computed string
 * compares as text, not as a date, and a concatenation compared with a literal takes the text path
 * instead of naming the literal a date.
 */
final class TestComputedStringComparisons1249 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val w: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8)),
      WideInput.nullableStrings(
        "s",
        Array("hello", "world", "", "éclair", "banana", "aa", "hello", "x"),
        Array(true, true, true, true, true, true, true, false),
      ),
      WideInput.ints("n", Array(2, 3, 1, 4, 2, 1, 2, 5)),
    ),
    2,
  )

  private val tables: Map[String, Dataset[Row]] = Map("w" -> w)

  private def ids(values: Int*): List[Vector[Cell]] =
    values.toList.map(id => Vector(Cell.Int32(id)))

  "a substring compared with a literal" should "agree in both orders" in {
    agreePaths("select id from w where substring(s, 1, 1) = 'h' order by id", ids(1, 7), tables)
    agreePaths("select id from w where 'h' = substring(s, 1, 1) order by id", ids(1, 7), tables)
  }

  it should "agree for range operators" in {
    agreePaths("select id from w where substring(s, 1, 1) < 'h' order by id", ids(3, 5, 6), tables)
    agreePaths("select id from w where substring(s, 1, 1) > 'h' order by id", ids(2, 4), tables)
    agreePaths(
      "select id from w where substring(s, 1, 1) >= 'h' order by id",
      ids(1, 2, 4, 7),
      tables,
    )
    agreePaths(
      "select id from w where substring(s, 1, 1) <= 'h' order by id",
      ids(1, 3, 5, 6, 7),
      tables,
    )
    // The NULL row (id 8) is unknown, not a match, for every operator.
    agreePaths(
      "select id from w where substring(s, 1, 1) <> 'h' order by id",
      ids(2, 3, 4, 5, 6),
      tables,
    )
    agreePaths(
      "select id from w where 'h' <> substring(s, 1, 1) order by id",
      ids(2, 3, 4, 5, 6),
      tables,
    )
  }

  it should "agree for an empty literal" in {
    agreePaths("select id from w where substring(s, 1, 1) = '' order by id", ids(3), tables)
    agreePaths("select id from w where '' = substring(s, 1, 1) order by id", ids(3), tables)
  }

  it should "agree for other string functions" in {
    agreePaths("select id from w where upper(s) = 'HELLO' order by id", ids(1, 7), tables)
    agreePaths("select id from w where 'HELLO' = upper(s) order by id", ids(1, 7), tables)
    agreePaths("select id from w where lower(s) = 'banana' order by id", ids(5), tables)
  }

  it should "compare a date-shaped literal as text" in {
    agreePaths(
      "select id from w where substring(s, 1, 10) = '2024-01-01' order by id",
      Nil,
      tables,
    )
    agreePaths(
      "select id from w where '2024-01-01' = substring(s, 1, 10) order by id",
      Nil,
      tables,
    )
  }

  it should "agree for a concatenation compared with a literal" in {
    duckPaths("select id from w where s || '-' || n = 'hello-2' order by id", tables)
    duckPaths("select id from w where 'hello-2' = s || '-' || n order by id", tables)
  }

  it should "agree in a selected boolean expression" in {
    agreePaths(
      "select id, substring(s, 1, 1) = 'h' from w order by id",
      List(
        Vector(Cell.Int32(1), Cell.Bool(true)),
        Vector(Cell.Int32(2), Cell.Bool(false)),
        Vector(Cell.Int32(3), Cell.Bool(false)),
        Vector(Cell.Int32(4), Cell.Bool(false)),
        Vector(Cell.Int32(5), Cell.Bool(false)),
        Vector(Cell.Int32(6), Cell.Bool(false)),
        Vector(Cell.Int32(7), Cell.Bool(true)),
        Vector(Cell.Int32(8), Cell.Null),
      ),
      tables,
    )
  }
