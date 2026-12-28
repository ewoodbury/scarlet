package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 857: `BETWEEN` / `NOT BETWEEN` widen mixed int/long and int/long/decimal sides before
 * comparing, as DuckDB does. Every query runs through [[SqlQueryCheck.agreePaths]] (optimize on
 * and off, the row path, and the DuckDB oracle).
 */
final class TestSqlBetweenMixedNumeric857 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "int left with a long bound column" should "compare in long" in {
    val _ = agreePaths(
      "select k from t where i between j and 10 order by k",
      List(Vector(Cell.Int32(3))),
      tables,
    )
    val _ = agreePaths(
      "select k from t where i not between j and 10 order by k",
      List(Vector(Cell.Int32(4))),
      tables,
    )
  }

  "long left with an int bound column" should "compare in long" in {
    val _ = agreePaths(
      "select k from t where j between i and 10 order by k",
      List(Vector(Cell.Int32(3))),
      tables,
    )
    val _ = agreePaths(
      "select k from t where j not between i and 10 order by k",
      List(Vector(Cell.Int32(4))),
      tables,
    )
  }

  "int left with a long literal bound" should "widen the column to long" in {
    val _ = agreePaths(
      "select k from t where i between 1 and 3000000000 order by k",
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(3)), Vector(Cell.Int32(4))),
      tables,
    )
    val _ = agreePaths(
      "select k from t where i between 3000000000 and 4000000000 order by k",
      List.empty[Vector[Cell]],
      tables,
    )
  }

  "int left with long and decimal bound columns" should "compare in decimal" in {
    val _ = agreePaths(
      "select k from t where i between j and d order by k",
      List.empty[Vector[Cell]],
      tables,
    )
    val _ = agreePaths(
      "select k from t where i not between j and d order by k",
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(3)), Vector(Cell.Int32(4))),
      tables,
    )
  }

  "decimal left with int and long bound columns" should "compare in decimal" in {
    val _ = agreePaths(
      "select k from t where d between i and j order by k",
      List.empty[Vector[Cell]],
      tables,
    )
    val _ = agreePaths(
      "select k from t where d not between i and j order by k",
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(3)), Vector(Cell.Int32(4))),
      tables,
    )
  }

  "int left with a decimal bound column" should "compare in decimal" in {
    val _ = agreePaths(
      "select k from t where i between 1 and d order by k",
      List.empty[Vector[Cell]],
      tables,
    )
    val _ = agreePaths(
      "select k from t where i not between 1 and d order by k",
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(3)), Vector(Cell.Int32(4))),
      tables,
    )
  }

  "decimal left with int literal bounds" should "keep both ends" in {
    val _ = agreePaths(
      "select k from t where d between 1 and 3 order by k",
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(3))),
      tables,
    )
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4)),
          WideInput.nullableInts("i", Array(5, 0, 7, 2), Array(true, false, true, true)),
          WideInput.nullableLongs(
            "j",
            Array(0L, 9L, 7L, 9007199254740993L),
            Array(false, true, true, true),
          ),
          WideInput.nullableDecimals(
            "d",
            10,
            2,
            Array(125L, 0L, 250L, 50L),
            Array(true, false, true, true),
          ),
        ),
        1,
      ),
    )
