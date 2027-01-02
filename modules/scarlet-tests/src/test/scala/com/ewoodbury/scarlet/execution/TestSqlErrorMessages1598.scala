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
 * is not supported"; the message now carries the node's rendering. The cases pin SQL that is out
 * of scope for v0.1 (transactions, triggers, views, writes, QUALIFY, IS DISTINCT FROM, ANY/ALL,
 * list literals), so feature work on date_trunc, intervals, expression group keys and the like
 * does not break this contract again (assignment 1700).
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
      "commit" -> "COMMIT",
      "rollback" -> "ROLLBACK",
      "create trigger trg after insert on t begin select 1 end" -> "CREATE trigger trg after insert on t begin select 1 end",
      "create view v as select k from t" -> "CREATE VIEW v AS SELECT k FROM t",
      "insert into t values (1, 'a')" -> "INSERT INTO t VALUES (1, 'a')",
      "update t set k = 1" -> "UPDATE t SET k = 1",
      "grant select on t to bob" -> "GRANT SELECT ON t TO bob",
      "select k from t qualify row_number() over () = 1" -> "row_number() OVER () = 1",
      "select k from t order by all" -> "ALL",
      "select k from t where k is distinct from 1" -> "k IS DISTINCT FROM 1",
      "select k from t where s is not distinct from 'a'" -> "s IS NOT DISTINCT FROM 'a'",
      "analyze t" -> "ANALYZE t",
      "select k from t where s = any (select s from t)" -> "ANY(SELECT s FROM t)",
      "select k from t where k = all (select k from t)" -> "ALL(SELECT k FROM t)",
      "select [1, 2, 3] from t" -> "[1, 2, 3]",
      "explain select k from t" -> "explain SELECT k FROM t",
      "select k from t where s like 'a%' escape '\\'" -> "s LIKE 'a%' ESCAPE '\\'",
      "select k from t where b is true" -> "b IS TRUE",
      "select foo() over () from t" -> "foo() OVER ()",
      "select rank() over (partition by s) from t" -> "rank() OVER (PARTITION BY s )",
      "select k from t pivot (sum(k) for s in ('a'))" -> "PIVOT (sum(k) FOR s IN ('a'))",
      "select avg(distinct k) from t" -> "avg(DISTINCT k)",
      "select ifnull(k, 1, 2, 3) from t" -> "ifnull(k, 1, 2, 3)",
      "select k from t where k is distinct from 2" -> "k IS DISTINCT FROM 2",
      "select k from t where f is distinct from 1.5" -> "f IS DISTINCT FROM 1.5",
      "select k from t where b = any (select b from t)" -> "ANY(SELECT b FROM t)",
      "select k from t where s = all (select s from t)" -> "ALL(SELECT s FROM t)",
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
