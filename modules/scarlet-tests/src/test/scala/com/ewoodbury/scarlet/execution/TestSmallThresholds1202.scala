package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1202: `DISTINCT`, `GROUP BY`, `UNION`, windows and `ORDER BY` over in-memory tables
 * of exactly 1,023, 1,024, 1,025, 4,095, 4,096, 4,097, 8,191, 8,192 and 8,193 rows (the engine
 * changes path at these sizes), with and without NULLs, through [[SqlQueryCheck.duckPaths]]
 * against the DuckDB oracle. Even sizes carry NULLs in `k` (every 17th row) and `v` (every 11th
 * row); odd sizes carry none. Every ordering is total (`i` is the unique row index).
 */
final class TestSmallThresholds1202 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private def make(n: Int, withNulls: Boolean): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        input("i", ColumnKind.Int32, Vector.range(0, n).map(Cell.Int32.apply)),
        input(
          "k",
          ColumnKind.Int32,
          Vector
            .range(0, n)
            .map(i => if (withNulls && i % 17 == 0) Cell.Null else Cell.Int32(i % 7)),
        ),
        input(
          "v",
          ColumnKind.Int32,
          Vector
            .range(0, n)
            .map(i => if (withNulls && i % 11 == 0) Cell.Null else Cell.Int32((i * 37) % 1000)),
        ),
        input("s", ColumnKind.Utf8, Vector.range(0, n).map(i => Cell.Utf8("s" + (i % 5).toString))),
      ),
      4,
    )

  private val sizes: List[Int] = List(1023, 1024, 1025, 4095, 4096, 4097, 8191, 8192, 8193)

  private val tables: Map[String, Dataset[Row]] =
    sizes.map(n => s"t$n" -> make(n, n % 2 == 0)).toMap

  private def duck(sql: String): Unit =
    val _ = duckPaths(sql, tables)

  "grouped count and sum at the thresholds" should "match DuckDB" in {
    for (n <- sizes) duck(s"select k, count(*) as c, sum(v) as tot from t$n group by k order by k")
  }

  "distinct keys at the thresholds" should "match DuckDB" in {
    for (n <- sizes) duck(s"select distinct k from t$n order by k")
    for (n <- sizes) duck(s"select distinct s from t$n order by s")
  }

  "union of a table with itself at the thresholds" should "match DuckDB" in {
    for (n <- sizes) duck(s"select k from t$n union select k from t$n order by k")
    for (n <- sizes) duck(s"select i, v from t$n union all select i, v from t$n order by v, i")
  }

  "window counts at the thresholds" should "match DuckDB" in {
    for (n <- sizes)
      duck(s"select k, v, i, count(*) over (partition by k) as c from t$n order by k, v, i")
  }

  "ordered limits at the thresholds" should "match DuckDB" in {
    for (n <- sizes) duck(s"select k, v, i from t$n order by v desc, i limit 10")
  }

  "filtered groups at the thresholds" should "match DuckDB" in {
    for (n <- sizes) duck(s"select k, count(*) as c from t$n where v > 500 group by k order by k")
  }
