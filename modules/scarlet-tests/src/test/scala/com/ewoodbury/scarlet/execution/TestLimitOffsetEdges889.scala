package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 889: `LIMIT 0`, `OFFSET` without `LIMIT`, and `OFFSET` past the row count match
 * DuckDB, with and without `ORDER BY`. Every query runs optimize on, optimize off, and the row
 * path, against the DuckDB oracle.
 */
class TestLimitOffsetEdges889 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "limit 0" should "return no rows" in {
    val (rows, _) = duckPaths("select k, s from w limit 0", tables)
    rows shouldBe List.empty[Vector[Cell]]
  }

  "limit 0 with order by" should "return no rows" in {
    val (rows, _) = duckPaths("select k, s from w order by k desc limit 0", tables)
    rows shouldBe List.empty[Vector[Cell]]
  }

  "offset without limit" should "drop the first rows" in {
    val (rows, _) = duckPaths("select k, s from w offset 2", tables)
    rows shouldBe List(
      Vector(Cell.Int32(3), Cell.Utf8("c")),
      Vector(Cell.Int32(4), Cell.Utf8("d")),
      Vector(Cell.Int32(5), Cell.Utf8("e")),
    )
  }

  "offset without limit and order by" should "drop rows after ordering" in {
    val (rows, _) = duckPaths("select k, s from w order by k desc offset 1", tables)
    rows shouldBe List(
      Vector(Cell.Int32(4), Cell.Utf8("d")),
      Vector(Cell.Int32(3), Cell.Utf8("c")),
      Vector(Cell.Int32(2), Cell.Utf8("b")),
      Vector(Cell.Int32(1), Cell.Utf8("a")),
    )
  }

  "limit with offset" should "take a window" in {
    val (rows, _) = duckPaths("select k, s from w order by k limit 2 offset 1", tables)
    rows shouldBe List(
      Vector(Cell.Int32(2), Cell.Utf8("b")),
      Vector(Cell.Int32(3), Cell.Utf8("c")),
    )
  }

  "offset past the end" should "return no rows" in {
    val (rows, _) = duckPaths("select k, s from w order by k offset 99", tables)
    rows shouldBe List.empty[Vector[Cell]]
  }

  "limit past the end" should "return every row" in {
    val (rows, _) = duckPaths("select k, s from w order by k limit 99", tables)
    rows shouldBe List(
      Vector(Cell.Int32(1), Cell.Utf8("a")),
      Vector(Cell.Int32(2), Cell.Utf8("b")),
      Vector(Cell.Int32(3), Cell.Utf8("c")),
      Vector(Cell.Int32(4), Cell.Utf8("d")),
      Vector(Cell.Int32(5), Cell.Utf8("e")),
    )
  }

  "offset equal to the row count" should "return no rows" in {
    val (rows, _) = duckPaths("select k, s from w order by k offset 5", tables)
    rows shouldBe List.empty[Vector[Cell]]
  }

  "a negative limit" should "be refused" in {
    refused("select k, s from w limit -1", "negative", tables)
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5)),
          WideInput.strings("s", Array("a", "b", "c", "d", "e")),
        ),
        1,
      ),
    )
