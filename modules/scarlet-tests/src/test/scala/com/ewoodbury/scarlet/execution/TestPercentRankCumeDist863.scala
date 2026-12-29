package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * `PERCENT_RANK()` and `CUME_DIST()`, double results from the rank peer logic. Every query runs
 * through [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and the DuckDB oracle on
 * the same table. `percent_rank` is `(rank - 1) / (partition size - 1)`, 0 for a single-row
 * partition; `cume_dist` is the rows up to and including the peer group over the partition size.
 */
final class TestPercentRankCumeDist863 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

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
            "v",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(10),
              Cell.Int32(20),
              Cell.Int32(20),
              Cell.Int32(40),
              Cell.Int32(5),
              Cell.Int32(7),
              Cell.Int32(7),
            ),
          ),
        ),
        2,
      ),
    )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "percent_rank and cume_dist" should "share the peer group on ties" in {
    agree(
      "select id, v, percent_rank() over (order by v) as pr, cume_dist() over (order by v) as cd from w order by v, id",
    )
  }

  it should "count peers from the high key descending" in {
    agree(
      "select id, v, percent_rank() over (order by v desc) as pr, cume_dist() over (order by v desc) as cd from w order by v desc, id",
    )
  }

  it should "restart in each partition, including a single-row partition" in {
    agree(
      "select id, g, v, percent_rank() over (partition by g order by v) as pr, cume_dist() over (partition by g order by v) as cd from w order by g, v, id",
    )
  }

  it should "give 0 and 1 with no ORDER BY" in {
    agree(
      "select id, percent_rank() over () as pr, cume_dist() over () as cd from w order by id",
    )
    agree(
      "select id, g, percent_rank() over (partition by g) as pr, cume_dist() over (partition by g) as cd from w order by g, id",
    )
  }

  it should "give 0 for a single row in the whole input" in {
    agree(
      "select percent_rank() over (order by v) as pr, cume_dist() over (order by v) as cd from w where v = 5",
    )
  }

  "unsupported forms" should "be refused" in {
    refused("select percent_rank(1) over (order by v) from w", "not supported", tables)
    refused(
      "select cume_dist() over (order by v rows between unbounded preceding and current row) from w",
      "not supported",
      tables,
    )
  }
