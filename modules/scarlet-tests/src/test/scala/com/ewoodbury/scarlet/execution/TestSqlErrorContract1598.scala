package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.Sql

/**
 * Assignment 1598, part 4: a bad query fails only with a public Scarlet error, never a raw
 * `IllegalArgumentException`, `IllegalStateException`, `ClassCastException`, `MatchError` or
 * `ArithmeticException`. The 15,000-seed RandomSweep1495 run on this branch (5,000 per area)
 * recorded 0 `Error` statuses; this pins the contract for the refused shapes found there.
 */
final class TestSqlErrorContract1598 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector(1, 2, 3).map(Cell.Int32.apply)),
        input("s", ColumnKind.Utf8, Vector(Cell.Utf8("a"), Cell.Utf8("b"), Cell.Null)),
        input("d", ColumnKind.Date, Vector(Cell.Date(19723), Cell.Date(19724), Cell.Null)),
        input(
          "ts",
          ColumnKind.Timestamp,
          Vector(Cell.Timestamp(1000L), Cell.Timestamp(2000L), Cell.Null),
        ),
      ),
      2,
    ),
  )

  "bad queries" should "fail only with a public Scarlet error" in {
    val bad: Vector[String] = Vector(
      "select count(distinct *) from t",
      "select sum(distinct k) from t",
      "select coalesce(k, 'x') from t",
      "select ifnull(k, 1, 2) from t",
      "select repeat(s) from t",
      "select date_trunc('hour', d) from t",
      "select date_trunc('day', k) from t",
      "select k % 5, count(*) from t group by k % 5",
      "select no_such_fn(k) from t",
      "select missing from t",
      "select k from missing_table",
      "select foo() over () from t",
      "delete from t",
      "this is not sql",
      "select k from t order by",
      "select k from t limit",
    )
    bad.foreach { sql =>
      withClue(sql) {
        val thrown = the[ScarletException] thrownBy { val _ = Sql.run(sql, tables) }
        (thrown.isInstanceOf[ScarletUserException] ||
          thrown.isInstanceOf[ScarletUnsupportedException]) shouldBe true
      }
    }
  }
