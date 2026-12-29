package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.core.internal.{ColumnExpr, SortKey}
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}
import com.ewoodbury.scarlet.execution.Executor.{Piece, Step}

/** A top-N taken before the computes it does not need, and pair groups that hardly repeat. */
final class TestTopFirst extends AnyFlatSpec with SqlBatch with DuckTables:

  override protected val specs: Vector[(String, String, Vector[ColumnField])] = Vector(
    (
      "hits",
      """SELECT CASE WHEN i % 997 = 0 THEN NULL ELSE (i * 7919) % 100003 END AS watch,
        |       CASE WHEN i % 991 = 0 THEN NULL ELSE CAST((i * 31) % 65521 AS INT) END AS ip,
        |       CASE WHEN i % 11 = 0 THEN NULL ELSE CAST(i % 1999 - 900 AS INT) END AS width,
        |       CAST(i % 2 AS INT) AS fresh
        |FROM range(150000) t(i)""".stripMargin,
      Vector(
        ColumnField("watch", ColumnKind.Int64),
        ColumnField("ip", ColumnKind.Int32),
        ColumnField("width", ColumnKind.Int32),
        ColumnField("fresh", ColumnKind.Int32),
      ),
    ),
  )

  "a top-N" should "agree when an average is only shown" in {
    check(
      "SELECT watch, ip, count(*) AS c, sum(fresh) AS f, avg(width) AS w FROM hits GROUP BY watch, ip ORDER BY c DESC, watch, ip LIMIT 10",
    )
    check(
      "SELECT avg(width) AS w, watch, sum(width) AS s FROM hits GROUP BY watch ORDER BY watch DESC LIMIT 7 OFFSET 3",
    )
  }

  it should "agree when it sorts by a computed column" in {
    check(
      "SELECT ip, avg(width) AS w FROM hits GROUP BY ip ORDER BY w DESC, ip LIMIT 10",
    )
    check(
      "SELECT watch, avg(width) AS w, avg(fresh) AS f FROM hits GROUP BY watch ORDER BY f, w, watch LIMIT 10",
    )
  }

  it should "agree behind a filter on groups" in
    check(
      "SELECT ip, avg(width) AS w, count(*) AS c FROM hits GROUP BY ip HAVING count(*) > 2 ORDER BY ip LIMIT 20",
    )

  "a group of two keys" should "agree when nearly every row is a group" in
    check(
      "SELECT watch, ip, count(*) AS c, sum(width) AS s, min(width) AS low FROM hits GROUP BY watch, ip",
    )

  private val divide = Step.Compute(ColumnExpr.Div(0, 1), "share")

  "the pieces" should "move only past computes the keys do not read" in {
    val top = Piece.Top(Vector(SortKey(1, true)), 5)
    val limit = Piece.Limit(5, 0)
    val swap = Step.Project(Vector((3, "share"), (2, "c")))
    TopFirst.move(Vector(Piece.Narrow(Vector(divide, swap)), top, limit), 3) shouldBe Some(
      Vector(Piece.Top(Vector(SortKey(2, true)), 5), Piece.Narrow(Vector(divide, swap)), limit),
    )
    val computed = Step.Project(Vector((2, "c"), (3, "share")))
    TopFirst
      .move(Vector(Piece.Narrow(Vector(divide, computed)), top, limit), 3)
      .isEmpty shouldBe true
    TopFirst.move(Vector(Piece.Narrow(Vector(swap)), top, limit), 4).isEmpty shouldBe true
  }
