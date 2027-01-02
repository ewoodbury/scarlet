package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row, ScarletUserFailure}
import com.ewoodbury.scarlet.sql.Sql

/**
 * Assignment 1616: kernel failures on bad data (integer overflow, divide by zero, cast overflow,
 * bad text casts) surface as the named `ScarletUserFailure`, in the FILTER, boolean, join and
 * HAVING paths as in the select path, instead of a raw `IllegalArgumentException`. Messages are
 * unchanged.
 */
final class TestRawExceptionsToRefusals1616 extends AnyFlatSpec:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        input("n", ColumnKind.Int32, Vector(Cell.Int32(3), Cell.Int32(0))),
        input("z", ColumnKind.Int32, Vector(Cell.Int32(0), Cell.Int32(2))),
        input("big", ColumnKind.Int64, Vector(Cell.Int64(Long.MaxValue), Cell.Int64(1L))),
        input("s", ColumnKind.Utf8, Vector(Cell.Utf8("abc"), Cell.Utf8("7"))),
      ),
    ),
    "u" -> DatasetPlans.ofColumns(
      Vector(
        input("n", ColumnKind.Int32, Vector(Cell.Int32(3), Cell.Int32(0))),
        input("big", ColumnKind.Int64, Vector(Cell.Int64(Long.MaxValue), Cell.Int64(1L))),
      ),
    ),
  )

  private def refuses(sql: String, message: String): Unit =
    val thrown = intercept[ScarletUserFailure] {
      Sql.run(sql, tables) match
        case com.ewoodbury.scarlet.sql.QueryResult.Rows(rows) => rows.collect()
        case com.ewoodbury.scarlet.sql.QueryResult.Value(_, _) => ()
    }
    assert(thrown.getMessage == message, s"$sql gave ${thrown.getMessage}, expected $message")

  it should "refuse an overflowing filter, not throw a raw exception" in {
    refuses(
      "select n from t where big * 1000000000 = 5",
      "integer overflow",
    )
  }

  it should "refuse a divide by zero in a boolean condition" in {
    refuses(
      "select n // z from t",
      "divide by zero",
    )
  }

  it should "refuse an overflowing join condition" in {
    refuses(
      "select t.n from t left join u on t.n = u.n and u.big * 1000000000 = 5",
      "integer overflow",
    )
  }

  it should "refuse an overflowing FILTER condition" in {
    refuses(
      "select count(*) filter (where big * 1000000000 = 5) from t",
      "integer overflow",
    )
  }

  it should "refuse a bad text cast in HAVING" in {
    refuses(
      "select n, count(*) as c from t group by n having cast(max(s) as integer) > 0",
      "abc is not a number",
    )
  }

  it should "refuse a cast overflow in the select path" in {
    refuses(
      "select cast(big as integer) from t",
      "CAST to INT overflows",
    )
  }
