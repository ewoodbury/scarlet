package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1205: LEFT JOIN queries selecting the right side's keys (NULL when no row matches),
 * with shared key names, `COALESCE` of keys, and grouping by the right key, through
 * [[SqlQueryCheck.agreePaths]] against the DuckDB oracle. One-key joins agree; two- and three-key
 * joins (an `AND` in the `ON` clause) are refused by name.
 */
final class TestLeftJoinRightKeys1205 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "a" -> DatasetPlans.ofColumns(
      Vector(
        input(
          "k1",
          ColumnKind.Int32,
          Vector(Cell.Int32(10), Cell.Int32(20), Cell.Int32(30), Cell.Null, Cell.Int32(20)),
        ),
        input(
          "k2",
          ColumnKind.Int32,
          Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(3), Cell.Int32(1), Cell.Null),
        ),
        input(
          "k3",
          ColumnKind.Int32,
          Vector(Cell.Int32(5), Cell.Int32(6), Cell.Int32(7), Cell.Int32(5), Cell.Int32(6)),
        ),
        input(
          "v",
          ColumnKind.Int32,
          Vector(
            Cell.Int32(100),
            Cell.Int32(200),
            Cell.Int32(300),
            Cell.Int32(400),
            Cell.Int32(500),
          ),
        ),
      ),
      2,
    ),
    "b" -> DatasetPlans.ofColumns(
      Vector(
        input("k1", ColumnKind.Int32, Vector(Cell.Int32(20), Cell.Int32(20), Cell.Int32(99))),
        input("k2", ColumnKind.Int32, Vector(Cell.Int32(2), Cell.Int32(2), Cell.Int32(1))),
        input("k3", ColumnKind.Int32, Vector(Cell.Int32(6), Cell.Int32(6), Cell.Int32(5))),
        input("v", ColumnKind.Int32, Vector(Cell.Int32(1000), Cell.Int32(2000), Cell.Int32(3000))),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        input("k1", ColumnKind.Int32, Vector.empty[Cell]),
        input("k2", ColumnKind.Int32, Vector.empty[Cell]),
        input("k3", ColumnKind.Int32, Vector.empty[Cell]),
        input("v", ColumnKind.Int32, Vector.empty[Cell]),
      ),
      1,
    ),
  )

  private def agree(sql: String, rows: List[Vector[Cell]]): Unit =
    val _ = agreePaths(sql, rows, tables)

  "right keys on a one-key left join" should "be NULL when unmatched" in {
    agree(
      "select a.k1, b.k1, b.v from a left join b on a.k1 = b.k1 order by a.k1, b.k1, b.v",
      List(
        Vector(Cell.Int32(10), Cell.Null, Cell.Null),
        Vector(Cell.Int32(20), Cell.Int32(20), Cell.Int32(1000)),
        Vector(Cell.Int32(20), Cell.Int32(20), Cell.Int32(1000)),
        Vector(Cell.Int32(20), Cell.Int32(20), Cell.Int32(2000)),
        Vector(Cell.Int32(20), Cell.Int32(20), Cell.Int32(2000)),
        Vector(Cell.Int32(30), Cell.Null, Cell.Null),
        Vector(Cell.Null, Cell.Null, Cell.Null),
      ),
    )
    agree(
      "select a.k1, b.k1 from a left join b on a.k1 = b.k1 order by a.k1 desc nulls last, b.k1 desc nulls last",
      List(
        Vector(Cell.Int32(30), Cell.Null),
        Vector(Cell.Int32(20), Cell.Int32(20)),
        Vector(Cell.Int32(20), Cell.Int32(20)),
        Vector(Cell.Int32(20), Cell.Int32(20)),
        Vector(Cell.Int32(20), Cell.Int32(20)),
        Vector(Cell.Int32(10), Cell.Null),
        Vector(Cell.Null, Cell.Null),
      ),
    )
    agree(
      "select x.k1, y.k1 from a x left join b y on x.k1 = y.k1 order by x.k1, y.k1",
      List(
        Vector(Cell.Int32(10), Cell.Null),
        Vector(Cell.Int32(20), Cell.Int32(20)),
        Vector(Cell.Int32(20), Cell.Int32(20)),
        Vector(Cell.Int32(20), Cell.Int32(20)),
        Vector(Cell.Int32(20), Cell.Int32(20)),
        Vector(Cell.Int32(30), Cell.Null),
        Vector(Cell.Null, Cell.Null),
      ),
    )
  }

  "COALESCE and filters on a right key" should "match DuckDB" in {
    agree(
      "select a.k1, coalesce(b.k1, -1) as bk from a left join b on a.k1 = b.k1 order by a.k1, bk",
      List(
        Vector(Cell.Int32(10), Cell.Int32(-1)),
        Vector(Cell.Int32(20), Cell.Int32(20)),
        Vector(Cell.Int32(20), Cell.Int32(20)),
        Vector(Cell.Int32(20), Cell.Int32(20)),
        Vector(Cell.Int32(20), Cell.Int32(20)),
        Vector(Cell.Int32(30), Cell.Int32(-1)),
        Vector(Cell.Null, Cell.Int32(-1)),
      ),
    )
    agree(
      "select a.k1, b.k1 from a left join b on a.k1 = b.k1 where b.k1 > 15 order by a.k1, b.k1",
      List(
        Vector(Cell.Int32(20), Cell.Int32(20)),
        Vector(Cell.Int32(20), Cell.Int32(20)),
        Vector(Cell.Int32(20), Cell.Int32(20)),
        Vector(Cell.Int32(20), Cell.Int32(20)),
      ),
    )
  }

  "grouping by a right key" should "match DuckDB" in {
    agree(
      "select b.k1, count(*) as c from a left join b on a.k1 = b.k1 group by b.k1 order by b.k1",
      List(Vector(Cell.Int32(20), Cell.Int64(4L)), Vector(Cell.Null, Cell.Int64(3L))),
    )
  }

  "left joins over an empty side" should "match DuckDB" in {
    agree("select e.k1, b.k1 from empty e left join b on e.k1 = b.k1 order by e.k1", List.empty)
    agree(
      "select a.k1, e.k1 from a left join empty e on a.k1 = e.k1 order by a.k1",
      List(
        Vector(Cell.Int32(10), Cell.Null),
        Vector(Cell.Int32(20), Cell.Null),
        Vector(Cell.Int32(20), Cell.Null),
        Vector(Cell.Int32(30), Cell.Null),
        Vector(Cell.Null, Cell.Null),
      ),
    )
  }

  "two- and three-key left joins" should "be refused by name" in {
    // DuckDB matches on all keys; Scarlet refuses an `AND` in the ON clause.
    refused(
      "select a.k1, a.k2, b.k1, b.k2, b.v from a left join b on a.k1 = b.k1 and a.k2 = b.k2 order by a.k1, a.k2, b.k1",
      "JOIN is not supported",
      tables,
    )
    refused(
      "select a.k1, b.k2 from a left join b on a.k1 = b.k1 and a.k2 = b.k2 order by a.k1, a.k2, b.k2",
      "JOIN is not supported",
      tables,
    )
    refused(
      "select a.k1, coalesce(b.k2, -1) as bk from a left join b on a.k1 = b.k1 and a.k2 = b.k2 order by a.k1, a.k2, bk",
      "JOIN is not supported",
      tables,
    )
    refused(
      "select b.k2, count(*) as c from a left join b on a.k1 = b.k1 and a.k2 = b.k2 group by b.k2 order by b.k2",
      "JOIN is not supported",
      tables,
    )
    refused(
      "select a.k1, a.k2 from a left join b on a.k1 = b.k1 and a.k2 = b.k2 where b.k1 is null order by a.k1, a.k2",
      "JOIN is not supported",
      tables,
    )
    refused(
      "select a.k1, a.k2, a.k3, b.k1, b.k2, b.k3, b.v from a left join b on a.k1 = b.k1 and a.k2 = b.k2 and a.k3 = b.k3 order by a.k1, a.k2, a.k3",
      "JOIN is not supported",
      tables,
    )
  }
