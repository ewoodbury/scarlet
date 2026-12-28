package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * `NTH_VALUE(x, n)` with a literal positive `n`, under the default frame and explicit frames.
 * Every query runs through [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and the
 * DuckDB oracle on the same table. The result is the nth row of the frame, null when the frame has
 * fewer than `n` rows. The default frame is RANGE unbounded preceding to the current row, peers
 * included, so peer rows share one result.
 */
final class TestNthValueWindow864 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "id",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(1),
              Cell.Int32(2),
              Cell.Int32(3),
              Cell.Int32(4),
              Cell.Int32(5),
              Cell.Int32(6),
              Cell.Int32(7),
            ),
          ),
          input(
            "g",
            ColumnKind.Utf8,
            Vector(
              Cell.Utf8("a"),
              Cell.Utf8("a"),
              Cell.Utf8("a"),
              Cell.Utf8("b"),
              Cell.Utf8("c"),
              Cell.Utf8("c"),
              Cell.Utf8("c"),
            ),
          ),
          input(
            "k",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(1),
              Cell.Int32(2),
              Cell.Int32(2),
              Cell.Int32(3),
              Cell.Int32(4),
              Cell.Int32(4),
              Cell.Int32(5),
            ),
          ),
          input(
            "v",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(10),
              Cell.Int32(20),
              Cell.Int32(21),
              Cell.Int32(30),
              Cell.Int32(40),
              Cell.Null,
              Cell.Int32(50),
            ),
          ),
        ),
        2,
      ),
    )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "nth_value" should "share the peer group under the default frame" in {
    agree(
      "select id, k, v, nth_value(v, 2) over (order by k) as nv from w order by k, id",
    )
  }

  it should "read the first row of the frame with n = 1" in {
    agree(
      "select id, k, nth_value(v, 1) over (order by k) as nv from w order by k, id",
    )
  }

  it should "use an explicit ROWS frame" in {
    agree(
      "select id, k, nth_value(v, 2) over (order by k rows between 1 preceding and 1 following) as nv from w order by k, id",
    )
  }

  it should "restart in each partition, with and without ORDER BY" in {
    agree(
      "select id, g, k, nth_value(v, 2) over (partition by g order by k) as nv from w order by g, k, id",
    )
    agree(
      "select id, g, nth_value(v, 2) over (partition by g) as nv from w order by g, id",
    )
  }

  it should "return null when the frame has fewer than n rows" in {
    agree(
      "select id, nth_value(v, 3) over (order by k) as nv from w where k = 1",
    )
    agree(
      "select id, nth_value(v, 5) over (order by k) as nv from w order by id",
    )
  }

  "unsupported forms" should "be refused" in {
    refused("select nth_value(v, 0) over (order by k) from w", "not supported", tables)
    refused("select nth_value(v, -1) over (order by k) from w", "not supported", tables)
    refused("select nth_value(v, k) over (order by k) from w", "not supported", tables)
    refused("select nth_value(v) over (order by k) from w", "not supported", tables)
  }
