package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.Sql

/**
 * Assignment 1598, part 1: a refusal names the piece of SQL at fault and its line and column, not
 * only its kind. Each case below was refused on `main` with a bare phrase such as "that function
 * is not supported"; the message now carries the node's rendering.
 */
final class TestSqlErrorMessages1598 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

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
        input("f", ColumnKind.Float64, Vector(Cell.Float64(1.5), Cell.Float64(2.5), Cell.Null)),
        input("b", ColumnKind.Bool, Vector(Cell.Bool(true), Cell.Bool(false), Cell.Null)),
      ),
      2,
    ),
  )

  private def names(sql: String, piece: String): Unit =
    withClue(sql) {
      val thrown = the[IllegalArgumentException] thrownBy { val _ = Sql.run(sql, tables) }
      thrown.getMessage should include(s""""$piece"""")
      thrown.getMessage should include("(line 1, column")
    }

  "refusals" should "name the piece of SQL at fault, with its place" in {
    val cases: Vector[(String, String)] = Vector(
      "select count(distinct *) from t" -> "count(DISTINCT *)",
      "select sum(distinct k) from t" -> "sum(DISTINCT k)",
      "select min(distinct k) from t" -> "min(DISTINCT k)",
      "select count(distinct k, s) from t" -> "count(DISTINCT k, s)",
      "select coalesce(k, 'x') from t" -> "coalesce(k, 'x')",
      "select ifnull(k, 1, 2) from t" -> "ifnull(k, 1, 2)",
      "select repeat(s) from t" -> "repeat(s)",
      "select substring(s) from t" -> "substring(s)",
      "select lpad(s, k) from t" -> "lpad(s, k)",
      "select ascii(s, 1) from t" -> "ascii(s, 1)",
      "select left(s) from t" -> "left(s)",
      "select no_such_fn(k) from t" -> "no_such_fn(k)",
      "select date_trunc('hour', d) from t" -> "'hour'",
      "select date_trunc('fortnight', d) from t" -> "'fortnight'",
      "select date_trunc('fortnight', ts) from t" -> "'fortnight'",
      "select date_trunc('eon', ts) from t" -> "'eon'",
      "select date_trunc('decade', d) from t" -> "'decade'",
      "select date_trunc('second', ts) from t" -> "'second'",
      "select date_trunc('zork', d) from t" -> "'zork'",
      "select date_trunc('quux', ts) from t" -> "'quux'",
      "select date_trunc('foreshadow', d) from t" -> "'foreshadow'",
      "select date_trunc('glorp', ts) from t" -> "'glorp'",
      "select date_trunc('snizzle', ts) from t" -> "'snizzle'",
      "select interval 7 day from t" -> "INTERVAL 7 day",
      "select k % 5, count(*) from t group by k % 5" -> "k % 5",
      "select k % 3, count(*) from t group by k % 3" -> "k % 3",
      "select s || '!', count(*) from t group by s || '!'" -> "s || '!'",
      "select trim(s), count(*) from t group by trim(s)" -> "Trim( s )",
      "select k from t where s like 'a%' escape '\\'" -> "s LIKE 'a%' ESCAPE '\\'",
      "select k from t where b is true" -> "b IS TRUE",
      "select foo() over () from t" -> "foo() OVER ()",
      "select rank() over (partition by s) from t" -> "rank() OVER (PARTITION BY s )",
      "select k from t pivot (sum(k) for s in ('a'))" -> "PIVOT (sum(k) FOR s IN ('a'))",
      "select avg(distinct k) from t" -> "avg(DISTINCT k)",
      "select ifnull(k, 1, 2, 3) from t" -> "ifnull(k, 1, 2, 3)",
      "select date_trunc('hour', ts) from t" -> "'hour'",
      "select date_trunc('whizbang', ts) from t" -> "'whizbang'",
      "select date_trunc('whizbang', d) from t" -> "'whizbang'",
      "select date_trunc('premonition', ts) from t" -> "'premonition'",
      "select count(distinct *) from t where k > 1" -> "count(DISTINCT *)",
    )
    cases.size shouldBe 40
    cases.foreach { case (sql, piece) => names(sql, piece) }
  }

  "a DELETE" should "still refuse by name, without a parser class" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("delete from t", tables)
    }
    thrown.getMessage shouldBe "DELETE is not supported"
  }
