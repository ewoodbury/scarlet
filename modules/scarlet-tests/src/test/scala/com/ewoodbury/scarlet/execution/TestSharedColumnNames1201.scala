package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1201: two to four tables sharing column names (`id`, `k`, `v`), with and without
 * aliases, selecting, filtering, grouping and ordering by qualified names, inner and left joins,
 * through [[SqlQueryCheck.agreePaths]] against the DuckDB oracle. Qualified shapes agree; an
 * unqualified name present on both sides of a join is refused by name for `id`, while unqualified
 * `k` silently picks the left side where DuckDB refuses as ambiguous — pinned as pending for the
 * lead's shared-name fix on `fix/lead-launch-answers`.
 */
final class TestSharedColumnNames1201 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "a" -> DatasetPlans.ofColumns(
      Vector(
        input("id", ColumnKind.Int32, Vector(1, 2, 3, 4, 5).map(Cell.Int32.apply)),
        input(
          "k",
          ColumnKind.Int32,
          Vector(Cell.Int32(10), Cell.Int32(20), Cell.Null, Cell.Int32(20), Cell.Int32(-5)),
        ),
        input(
          "v",
          ColumnKind.Int32,
          Vector(
            Cell.Int32(100),
            Cell.Int32(200),
            Cell.Int32(300),
            Cell.Int32(200),
            Cell.Int32(500),
          ),
        ),
      ),
      2,
    ),
    "b" -> DatasetPlans.ofColumns(
      Vector(
        input("id", ColumnKind.Int32, Vector(1, 2, 3, 4).map(Cell.Int32.apply)),
        input(
          "k",
          ColumnKind.Int32,
          Vector(Cell.Int32(20), Cell.Int32(30), Cell.Int32(99), Cell.Int32(20)),
        ),
        input(
          "v",
          ColumnKind.Int32,
          Vector(Cell.Int32(1000), Cell.Int32(2000), Cell.Int32(3000), Cell.Int32(4000)),
        ),
      ),
      2,
    ),
    "c" -> DatasetPlans.ofColumns(
      Vector(
        input("id", ColumnKind.Int32, Vector(1, 2, 3).map(Cell.Int32.apply)),
        input("k", ColumnKind.Int32, Vector(Cell.Int32(10), Cell.Int32(20), Cell.Int32(20))),
        input("v", ColumnKind.Int32, Vector(Cell.Int32(7), Cell.Int32(8), Cell.Int32(9))),
      ),
      1,
    ),
  )

  private def agree(sql: String, rows: List[Vector[Cell]]): Unit =
    val _ = agreePaths(sql, rows, tables)

  "qualified select and filter over a join" should "match DuckDB" in {
    agree(
      "select a.id, a.k, b.v from a join b on a.k = b.k order by a.id",
      List(
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(4000)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(1000)),
        Vector(Cell.Int32(4), Cell.Int32(20), Cell.Int32(4000)),
        Vector(Cell.Int32(4), Cell.Int32(20), Cell.Int32(1000)),
      ),
    )
    agree(
      "select a.id, b.id, a.k, b.k, a.v, b.v from a join b on a.k = b.k order by a.id, b.id",
      List(
        Vector(
          Cell.Int32(2),
          Cell.Int32(1),
          Cell.Int32(20),
          Cell.Int32(20),
          Cell.Int32(200),
          Cell.Int32(1000),
        ),
        Vector(
          Cell.Int32(2),
          Cell.Int32(4),
          Cell.Int32(20),
          Cell.Int32(20),
          Cell.Int32(200),
          Cell.Int32(4000),
        ),
        Vector(
          Cell.Int32(4),
          Cell.Int32(1),
          Cell.Int32(20),
          Cell.Int32(20),
          Cell.Int32(200),
          Cell.Int32(1000),
        ),
        Vector(
          Cell.Int32(4),
          Cell.Int32(4),
          Cell.Int32(20),
          Cell.Int32(20),
          Cell.Int32(200),
          Cell.Int32(4000),
        ),
      ),
    )
    agree(
      "select a.id, a.v from a join b on a.k = b.k where b.v > 2000 order by a.id",
      List(Vector(Cell.Int32(2), Cell.Int32(200)), Vector(Cell.Int32(4), Cell.Int32(200))),
    )
    agree(
      "select a.id, a.v, b.v from a join b on a.id = b.id order by a.id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(100), Cell.Int32(1000)),
        Vector(Cell.Int32(2), Cell.Int32(200), Cell.Int32(2000)),
        Vector(Cell.Int32(3), Cell.Int32(300), Cell.Int32(3000)),
        Vector(Cell.Int32(4), Cell.Int32(200), Cell.Int32(4000)),
      ),
    )
    agree(
      "select a.id from a join b on a.k = b.k order by b.v",
      List(
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(4)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(4)),
      ),
    )
  }

  "qualified grouping over a join" should "match DuckDB" in {
    agree(
      "select a.k, count(*) as c, sum(b.v) as tot from a join b on a.k = b.k group by a.k order by a.k",
      List(Vector(Cell.Int32(20), Cell.Int64(4L), Cell.Int64(10000L))),
    )
    agree(
      "select b.k, count(*) as c from a join b on a.k = b.k group by b.k order by b.k",
      List(Vector(Cell.Int32(20), Cell.Int64(4L))),
    )
    agree(
      "select a.k, count(*) as c, count(b.v) as cb from a left join b on a.k = b.k group by a.k order by a.k",
      List(
        Vector(Cell.Int32(-5), Cell.Int64(1L), Cell.Int64(0L)),
        Vector(Cell.Int32(10), Cell.Int64(1L), Cell.Int64(0L)),
        Vector(Cell.Int32(20), Cell.Int64(4L), Cell.Int64(4L)),
        Vector(Cell.Null, Cell.Int64(1L), Cell.Int64(0L)),
      ),
    )
  }

  "qualified order, aliases and left joins" should "match DuckDB" in {
    agree(
      "select a.id, b.v from a join b on a.k = b.k order by b.v, a.id",
      List(
        Vector(Cell.Int32(2), Cell.Int32(1000)),
        Vector(Cell.Int32(4), Cell.Int32(1000)),
        Vector(Cell.Int32(2), Cell.Int32(4000)),
        Vector(Cell.Int32(4), Cell.Int32(4000)),
      ),
    )
    agree(
      "select a.id, a.k, b.v from a left join b on a.k = b.k order by a.id, b.v",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Null),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(1000)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(4000)),
        Vector(Cell.Int32(3), Cell.Null, Cell.Null),
        Vector(Cell.Int32(4), Cell.Int32(20), Cell.Int32(1000)),
        Vector(Cell.Int32(4), Cell.Int32(20), Cell.Int32(4000)),
        Vector(Cell.Int32(5), Cell.Int32(-5), Cell.Null),
      ),
    )
    agree(
      "select x.id, x.k, y.v from a x join b y on x.k = y.k order by x.id",
      List(
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(4000)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(1000)),
        Vector(Cell.Int32(4), Cell.Int32(20), Cell.Int32(4000)),
        Vector(Cell.Int32(4), Cell.Int32(20), Cell.Int32(1000)),
      ),
    )
    agree(
      "select x.id from a x join b y on x.k = y.k where y.v > 2000 order by x.id",
      List(Vector(Cell.Int32(2)), Vector(Cell.Int32(4))),
    )
    agree(
      "select a.id, b.v, c.v from a join b on a.k = b.k join c on a.k = c.k order by a.id, b.v, c.v",
      List(
        Vector(Cell.Int32(2), Cell.Int32(1000), Cell.Int32(8)),
        Vector(Cell.Int32(2), Cell.Int32(1000), Cell.Int32(9)),
        Vector(Cell.Int32(2), Cell.Int32(4000), Cell.Int32(8)),
        Vector(Cell.Int32(2), Cell.Int32(4000), Cell.Int32(9)),
        Vector(Cell.Int32(4), Cell.Int32(1000), Cell.Int32(8)),
        Vector(Cell.Int32(4), Cell.Int32(1000), Cell.Int32(9)),
        Vector(Cell.Int32(4), Cell.Int32(4000), Cell.Int32(8)),
        Vector(Cell.Int32(4), Cell.Int32(4000), Cell.Int32(9)),
      ),
    )
  }

  "unqualified names on both sides of a join" should "be refused or pinned for the lead" in {
    // DuckDB refuses both as ambiguous; Scarlet refuses `id` by name but silently takes
    // a.k for `k` — a shared-name divergence for the lead.
    refusedAtCollect(
      "select id from a join b on a.k = b.k order by 1",
      "column id is on both sides of the join",
      tables,
    )
    // `k` still resolves to the left side (a.k) where DuckDB refuses as ambiguous, so this
    // pins Scarlet's current behavior directly rather than through the DuckDB oracle.
    Sql.run("select k from a join b on a.k = b.k order by 1", tables) match
      case QueryResult.Rows(rows) =>
        rows.collect().map(row => row.cells.headOption).toList shouldBe
          List.fill(4)(Some(Cell.Int32(20)))
      case other => fail(s"expected rows, got $other")
  }
