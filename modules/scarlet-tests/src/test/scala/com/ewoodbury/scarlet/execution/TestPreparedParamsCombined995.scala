package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql, SqlParam}

/**
 * Prepared and parameterized SQL combined with the rest of the language against the DuckDB oracle:
 * the same prepared statement run repeatedly with different values, parameters inside a join
 * condition, a CTE, a derived table, an `IN` subquery and set-operation arms, typed `NULL`
 * parameters, numbered parameters, and a failed execution followed by a successful one. Each
 * parameterized query runs optimize on and off, on the row path, and through [[Sql.prepare]]; its
 * literal equivalent runs through DuckDB. `NULL`s, an empty input, and duplicates are included.
 */
final class TestPreparedParamsCombined995 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8)),
        WideInput.nullableInts(
          "v",
          Array(10, 20, 0, 40, 50, 60, 10, 0),
          Array(true, true, false, true, true, true, true, false),
        ),
        WideInput.nullableStrings(
          "s",
          Array("a", "b", "a", "c", "b", "c", "a", "d"),
          Array(true, true, true, true, true, false, true, true),
        ),
      ),
      2,
    ),
    "u" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2, 3)),
        WideInput.ints("w", Array(100, 200, 300)),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array.emptyIntArray),
        WideInput.nullableInts("v", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableStrings("s", Array.empty[String], Array.emptyBooleanArray),
      ),
      1,
    ),
  )

  private def ks(values: Int*): List[Vector[Cell]] =
    values.map(k => Vector(Cell.Int32(k))).toList

  private def collect(sql: String, params: Seq[SqlParam]): List[Vector[Cell]] =
    Sql.run(sql, tables, params, QueryOptions.default) match
      case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
      case QueryResult.Value(Some(_), _) => fail("expected rows")
      case QueryResult.Value(None, _) => fail("expected rows")

  /** Optimize on/off and the row path, through [[Sql.prepare]], then the DuckDB oracle. */
  private def paramPaths(
      sql: String,
      params: Seq[SqlParam],
      literal: String,
      expected: List[Vector[Cell]],
  ): Unit =
    for (optimize, columnar) <- Vector((true, true), (false, true), (true, false)) do
      EngineConfig.set(EngineConfig.get.copy(optimize = optimize, columnarExecution = columnar))
      collect(sql, params) shouldBe expected
    EngineConfig.set(EngineConfig.get.copy(optimize = true, columnarExecution = true))
    val prepared = Sql.prepare(sql).run(tables, params, QueryOptions.default) match
      case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
      case QueryResult.Value(Some(_), _) => fail("expected rows")
      case QueryResult.Value(None, _) => fail("expected rows")
    prepared shouldBe expected
    sameRows(expected, DuckConformance.query(literal, tables)) shouldBe true

  private def paramRefused(sql: String, params: Seq[SqlParam], node: String): Unit =
    val thrown = the[IllegalArgumentException] thrownBy collect(sql, params)
    thrown.getMessage should include(node)

  "one prepared statement" should "run repeatedly with different values" in {
    val prepared = Sql.prepare("select k from t where k = ? order by k")
    for (value, expected) <- Vector(
        (2, ks(2)),
        (4, ks(4)),
        (99, List.empty[Vector[Cell]]),
        (2, ks(2)),
      )
    do
      (prepared.run(tables, Seq(SqlParam.Int(value.toLong)), QueryOptions.default) match
        case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
        case QueryResult.Value(Some(_), _) => fail("expected rows")
        case QueryResult.Value(None, _) => fail("expected rows")
      ) shouldBe expected
    paramPaths(
      "select k from t where k = ? order by k",
      Seq(SqlParam.Int(2)),
      "select k from t where k = 2 order by k",
      ks(2),
    )
  }

  "a parameter in a JOIN ON" should "be refused by name" in {
    // DuckDB returns (2, 200). The join path takes one equi key plus one-sided filters, and a
    // second equality on the left is not one; that limit lives in SqlFrom, on a lead-owned file.
    // Recorded in Results.
    paramRefused(
      "select t.k, u.w from t join u on t.k = u.k and t.k = ? order by t.k",
      Seq(SqlParam.Int(2)),
      "JOIN is not supported",
    )
  }

  "a parameter inside a CTE" should "bind per run" in {
    paramPaths(
      "with a as (select * from t where k > ?) select k from a order by k",
      Seq(SqlParam.Int(5)),
      "with a as (select * from t where k > 5) select k from a order by k",
      ks(6, 7, 8),
    )
  }

  "a parameter inside a derived table" should "bind per run" in {
    paramPaths(
      "select d.x from (select k from t where k < ?) d(x) order by d.x",
      Seq(SqlParam.Int(4)),
      "select d.x from (select k from t where k < 4) d(x) order by d.x",
      ks(1, 2, 3),
    )
  }

  "a parameter inside an IN subquery" should "bind per run" in {
    paramPaths(
      "select k from t where k in (select k from u where w > ?) order by k",
      Seq(SqlParam.Int(150)),
      "select k from t where k in (select k from u where w > 150) order by k",
      ks(2, 3),
    )
  }

  "parameters in different set-operation arms" should "bind in order" in {
    paramPaths(
      "select k from t where k = ? union all select k from u where w = ?",
      Seq(SqlParam.Int(2), SqlParam.Int(200)),
      "select k from t where k = 2 union all select k from u where w = 200",
      ks(2, 2),
    )
  }

  "a typed NULL parameter" should "match nothing, as NULL does" in {
    paramPaths(
      "select k from t where v = ? order by k",
      Seq(SqlParam.Null),
      "select k from t where v = null order by k",
      List.empty,
    )
  }

  "numbered parameters" should "bind by index" in {
    paramPaths(
      "select k from t where k > ?1 and k < ?2 order by k",
      Seq(SqlParam.Int(1), SqlParam.Int(4)),
      "select k from t where k > 1 and k < 4 order by k",
      ks(2, 3),
    )
  }

  "a failed execution" should "not poison the next one" in {
    paramRefused(
      "select k from t where k = ?",
      Seq(SqlParam.Int(3000000000L)),
      "does not fit an int column",
    )
    collect("select k from t where k = ?", Seq(SqlParam.Int(3))) shouldBe ks(3)
  }

  "a string parameter" should "compare as data" in {
    paramPaths(
      "select k from t where s = ? order by k",
      Seq(SqlParam.Text("a")),
      "select k from t where s = 'a' order by k",
      ks(1, 3, 7),
    )
  }

  "the same placeholder twice" should "bind both" in {
    paramPaths(
      "select k from t where k = ? or k = ? order by k",
      Seq(SqlParam.Int(1), SqlParam.Int(2)),
      "select k from t where k = 1 or k = 2 order by k",
      ks(1, 2),
    )
  }

  "an aggregate with a parameter" should "return the scalar" in {
    Sql.run(
      "select sum(v) from t where k > ?",
      tables,
      Seq(SqlParam.Int(5)),
      QueryOptions.default,
    ) match
      case QueryResult.Value(Some(70), _) => ()
      case other => fail(s"expected sum 70, found $other")
    DuckConformance.query("select sum(v) from t where k > 5", tables) shouldBe
      List(Vector(Cell.Int64(70)))
  }

  "an empty input with a parameter" should "give no rows" in {
    paramPaths(
      "select k from empty where k = ?",
      Seq(SqlParam.Int(1)),
      "select k from empty where k = 1",
      List.empty,
    )
  }

  "a fractional parameter beside an int column" should "be refused by name" in {
    // DuckDB returns k 2, 4, 5, 6 for the > form and k 2, 4, 5 for BETWEEN. A fractional value
    // beside an integer kind has no literal of that kind; the
    // widening fallback lives in SqlExpr (open PR #1445) and SqlBetween. Recorded in Results.
    paramRefused(
      "select k from t where v > ? order by k",
      Seq(SqlParam.Fractional(15.5)),
      "Int32 is not supported",
    )
    paramRefused(
      "select k from t where v between ? and ? order by k",
      Seq(SqlParam.Fractional(15.5), SqlParam.Int(50)),
      "Int32 is not supported",
    )
  }

  "a parameter in LIMIT" should "bind" in {
    paramPaths(
      "select k from t order by k limit ?",
      Seq(SqlParam.Int(3)),
      "select k from t order by k limit 3",
      ks(1, 2, 3),
    )
  }

  "a parameter in the select list" should "bind as a constant" in {
    paramPaths(
      "select ?, k from t where k = 1 order by k",
      Seq(SqlParam.Int(42)),
      "select 42, k from t where k = 1 order by k",
      List(Vector(Cell.Int32(42), Cell.Int32(1))),
    )
  }
