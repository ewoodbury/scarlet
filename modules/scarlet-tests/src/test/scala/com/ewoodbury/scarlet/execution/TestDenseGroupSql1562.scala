package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}

/**
 * Assignment 1562. Grouped sums over a dense int window, a long window, a key that does not fit
 * that window, and a null key beside a dense run all match DuckDB.
 */
final class TestDenseGroupSql1562 extends AnyFlatSpec with SqlQueryCheck:

  private def ints(keys: Array[Int], values: Array[Int]): Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(WideInput.ints("k", keys), WideInput.ints("v", values)),
        1,
      ),
    )

  "even keys inside a dense window" should "match DuckDB" in {
    val keys = Array.tabulate(50)(i => i * 2)
    val values = Array.fill(50)(7)
    val expected = keys.map(k => Vector(Cell.Int32(k), Cell.Int64(7L))).toList
    agreePaths("select k, sum(v) from t group by k order by k", expected, ints(keys, values))
  }

  "duplicate keys inside a dense window" should "match DuckDB" in {
    val keys = Array(0, 0, 1, 1, 2, 2)
    val values = Array(3, 4, 5, 6, 7, 8)
    val expected = List(
      Vector(Cell.Int32(0), Cell.Int64(7L)),
      Vector(Cell.Int32(1), Cell.Int64(11L)),
      Vector(Cell.Int32(2), Cell.Int64(15L)),
    )
    agreePaths("select k, sum(v) from t group by k order by k", expected, ints(keys, values))
  }

  "negative keys inside a dense window" should "match DuckDB" in {
    val keys = Array.tabulate(41)(i => i - 20)
    val values = Array.tabulate(41)(i => i + 1)
    val expected =
      keys.zip(values).map((k, v) => Vector(Cell.Int32(k), Cell.Int64(v.toLong))).toList
    agreePaths("select k, sum(v) from t group by k order by k", expected, ints(keys, values))
  }

  "a key outside the sampled span" should "match DuckDB" in {
    val keys = Array.tabulate(100)(identity) :+ 100000
    val values = Array.fill(101)(5)
    val expected =
      ((0 until 100).map(k => Vector(Cell.Int32(k), Cell.Int64(5L))) :+
        Vector(Cell.Int32(100000), Cell.Int64(5L))).toList
    agreePaths("select k, sum(v) from t group by k order by k", expected, ints(keys, values))
  }

  "a null key beside a dense run" should "match DuckDB" in {
    val keys = Array.tabulate(40)(identity) :+ 0
    val present = Array.fill(40)(true) :+ false
    val values = Array.fill(41)(9)
    val input = Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts("k", keys, present),
          WideInput.ints("v", values),
        ),
        1,
      ),
    )
    val expected =
      ((0 until 40).map(k => Vector(Cell.Int32(k), Cell.Int64(9L))) :+
        Vector(Cell.Null, Cell.Int64(9L))).toList
    agreePaths("select k, sum(v) from t group by k order by k", expected, input)
  }

  "consecutive long keys" should "match DuckDB" in {
    val keys = Array.tabulate(200)(_.toLong)
    val values = Array.tabulate(200)(_.toLong)
    val input = Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(WideInput.longs("k", keys), WideInput.longs("v", values)),
        1,
      ),
    )
    val expected =
      keys.zip(values).map((k, v) => Vector(Cell.Int64(k), Cell.Int64(v))).toList
    agreePaths("select k, sum(v) from t group by k order by k", expected, input)
  }
