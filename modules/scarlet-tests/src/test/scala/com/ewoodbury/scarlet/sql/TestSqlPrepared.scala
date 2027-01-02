package com.ewoodbury.scarlet.sql

import java.util.concurrent.{Executors, TimeUnit}

import com.example.MemoryTable
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.{DatasetPlans, ScarletEngineAccess}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.SqlBatch
import com.ewoodbury.scarlet.sql.internal.SqlParse

/**
 * Prepared SQL parses once. Later runs bind parameters without calling the parser, including from
 * several threads. Ad-hoc [[Sql.run]] reuses the same bounded cache. Refusals name the SQL
 * construct and do not name a parser class.
 */
class TestSqlPrepared extends AnyFlatSpec with Matchers with SqlBatch:

  private val items: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3)),
      WideInput.strings("name", Array("a", "b", "c")),
    ),
    2,
  )

  private val tables: Map[String, Dataset[Row]] = Map("items" -> items)

  private val banned = Vector(
    "EqualsTo",
    "PlainSelect",
    "ParenthesedSelect",
    "LongValue",
    "CaseExpression",
    "CastExpression",
    "AnalyticExpression",
    "InExpression",
    "LikeExpression",
    "LateralSubSelect",
    "AllColumns",
    "AllTableColumns",
    "IntervalExpression",
    "OrderByElement",
    "SignedExpression",
    "StringValue",
    "ExtractExpression",
    "Function",
    "Delete",
    "Join",
  )

  "prepare" should "parse once and bind later parameters without the parser" in {
    val before = SqlParse.parserCalls
    val prepared = Sql.prepare("select id from items where id = ?")
    val parsed = SqlParse.parserCalls
    (parsed - before) should be <= 1L
    runIds(prepared, 1) shouldBe List(Vector(Cell.Int32(1)))
    runIds(prepared, 3) shouldBe List(Vector(Cell.Int32(3)))
    SqlParse.parserCalls shouldBe parsed
  }

  it should "keep an engine-bound statement on that engine" in {
    val engine = ScarletEngineAccess(base)
    try
      val before = SqlParse.parserCalls
      val prepared = engine.prepare("select id from items where id = ? and name <> ''")
      val parsed = SqlParse.parserCalls
      parsed should be > before
      val found = prepared.run(tables, Seq(SqlParam.Int(2)), QueryOptions.default) match
        case QueryResult.Rows(rows) => engine.collect(rows).toList.map(_.cells)
        case QueryResult.Value(Some(_), _) => fail("expected rows")
        case QueryResult.Value(None, _) => fail("expected a scalar value")
      found shouldBe List(Vector(Cell.Int32(2)))
      SqlParse.parserCalls shouldBe parsed
    finally engine.close()
  }

  it should "run the same prepared statement from several threads" in {
    val engine = ScarletEngineAccess(base)
    val pool = Executors.newFixedThreadPool(4)
    try
      val prepared = engine.prepare("select id from items where id = ?")
      val before = SqlParse.parserCalls
      val futures = (0 until 4).map { worker =>
        val job: Runnable = () =>
          (0 until 3).foreach { round =>
            val id = (worker + round) % 3 + 1
            val found =
              prepared.run(tables, Seq(SqlParam.Int(id.toLong)), QueryOptions.default) match
                case QueryResult.Rows(rows) => engine.collect(rows).toList.map(_.cells)
                case QueryResult.Value(Some(_), _) => fail("expected rows")
                case QueryResult.Value(None, _) => fail("expected a scalar value")
            found shouldBe List(Vector(Cell.Int32(id)))
          }
        pool.submit(job)
      }
      futures.foreach { future =>
        val _ = future.get(60L, TimeUnit.SECONDS)
      }
      SqlParse.parserCalls shouldBe before
    finally
      pool.shutdownNow()
      engine.close()
  }

  it should "refuse empty SQL, syntax errors, and mixed placeholders before a run" in {
    val before = SqlParse.parserCalls
    val empty = the[ScarletUserFailure] thrownBy Sql.prepare("")
    empty.getMessage shouldBe "requirement failed: sql must not be empty"
    SqlParse.parserCalls shouldBe before

    val syntax = the[ScarletUserFailure] thrownBy Sql.prepare("this is not sql")
    syntax.getMessage.nonEmpty shouldBe true
    refuseLeaks(syntax.getMessage)
    val parsed = SqlParse.parserCalls
    parsed should be > before
    val again = the[ScarletUserFailure] thrownBy Sql.prepare("this is not sql")
    again.getMessage shouldBe syntax.getMessage
    SqlParse.parserCalls should be > parsed

    val mixedText = "select id from items where id = ? and id = ?1"
    val mixed = the[ScarletUserFailure] thrownBy Sql.prepare(mixedText)
    mixed.getMessage shouldBe "a sql statement cannot mix ? and ?n parameters"
    val mixedOnce = SqlParse.parserCalls
    val mixedAgain = the[ScarletUserFailure] thrownBy Sql.prepare(mixedText)
    mixedAgain.getMessage shouldBe mixed.getMessage
    SqlParse.parserCalls shouldBe mixedOnce
  }

  it should "explain a prepared statement without parsing again" in {
    val prepared = Sql.prepare("select id from items where id = ?")
    val before = SqlParse.parserCalls
    val described = prepared.explain(tables, Seq(SqlParam.Int(1)))
    described should include("plan:")
    described should include("path:")
    prepared.explain(tables, Seq(SqlParam.Int(2))) should include("plan:")
    SqlParse.parserCalls shouldBe before
  }

  it should "reuse a cached result only for the same table, parameters, and options" in {
    val prepared = Sql.prepare("select sum(v) from nums where k > ?")
    val first = DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", Array(1, 2, 3)), WideInput.ints("v", Array(10, 20, 30))),
      2,
    )
    val second = DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", Array(1, 2)), WideInput.ints("v", Array(50, 60))),
      2,
    )
    def total(table: Dataset[Row], bound: Long): Long =
      prepared.run(Map("nums" -> table), Seq(SqlParam.Int(bound)), QueryOptions.default) match
        case QueryResult.Value(Some(value), _) => value
        case QueryResult.Value(None, _) => fail("expected a scalar")
        case QueryResult.Rows(_) => fail("expected a scalar")
    total(first, 0L) shouldBe 60L
    total(first, 0L) shouldBe 60L
    total(first, 1L) shouldBe 50L
    total(second, 0L) shouldBe 110L
    total(first, 0L) shouldBe 60L
    val limited = the[RowLimitExceededException] thrownBy {
      val _ = prepared.run(
        Map("nums" -> first),
        Seq(SqlParam.Int(0L)),
        QueryOptions(maxInputRows = Some(1L)),
      )
    }
    limited.getMessage should include("input row limit exceeded")
    val rows = Sql.prepare("select k from nums where k > ?")
    def keys(table: Dataset[Row], bound: Long): List[Vector[Cell]] =
      rows.run(Map("nums" -> table), Seq(SqlParam.Int(bound)), QueryOptions.default) match
        case QueryResult.Rows(found) => found.collect().toList.map(_.cells)
        case QueryResult.Value(Some(_), _) => fail("expected rows")
        case QueryResult.Value(None, _) => fail("expected a scalar value")
    keys(first, 0L) shouldBe List(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
    )
    keys(first, 0L) shouldBe List(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
    )
    keys(first, 1L) shouldBe List(Vector(Cell.Int32(2)), Vector(Cell.Int32(3)))
  }

  it should "apply query options to a prepared run" in {
    val prepared = Sql.prepare("select id from items")
    val thrown = the[RowLimitExceededException] thrownBy {
      prepared.run(tables, Seq.empty, QueryOptions(maxResultRows = Some(1L))) match
        case QueryResult.Value(None, _) => fail("expected a scalar value")
        case QueryResult.Rows(rows) =>
          val _ = rows.collect()
        case QueryResult.Value(Some(_), _) => fail("expected rows")
    }
    thrown.getMessage should include("result row limit exceeded")
  }

  it should "run over a table source" in {
    val source = new MemoryTable(Vector((1, "a"), (2, "b")))
    val prepared = Sql.prepare("select a from t where a = ?")
    val before = SqlParse.parserCalls
    val found = prepared.run(
      Map("t" -> Dataset.fromSource(source)),
      Seq(SqlParam.Int(2)),
      QueryOptions.default,
    ) match
      case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
      case QueryResult.Value(Some(_), _) => fail("expected rows")
      case QueryResult.Value(None, _) => fail("expected a scalar value")
    found shouldBe List(Vector(Cell.Int32(2)))
    SqlParse.parserCalls shouldBe before
  }

  "an ad-hoc statement" should "hit the parse cache on the second run" in {
    val sql = "select id from items where id = ? and name = name"
    val before = SqlParse.parserCalls
    runAdHoc(sql, 1) shouldBe List(Vector(Cell.Int32(1)))
    val once = SqlParse.parserCalls
    once shouldBe before + 1
    runAdHoc(sql, 3) shouldBe List(Vector(Cell.Int32(3)))
    SqlParse.parserCalls shouldBe once
  }

  it should "drop the oldest entry after the cache fills" in {
    val first = "select 100000"
    val _ = Sql.prepare(first)
    val afterFirst = SqlParse.parserCalls
    (1 to SqlParse.Capacity).foreach { index =>
      val _ = Sql.prepare(s"select ${100000 + index}")
    }
    val filled = SqlParse.parserCalls
    filled shouldBe afterFirst + SqlParse.Capacity.toLong
    val _ = Sql.prepare(first)
    SqlParse.parserCalls shouldBe filled + 1
  }

  "a refused statement" should "name the construct and hide the parser class" in {
    val samples = Vector(
      "delete from items" -> "DELETE is not supported",
      "select cast(id as varchar(3)) from items" -> "CAST is not supported: \"cast(id AS varchar (3))\"",
      "select sum(distinct id) from items" -> "that function is not supported: \"sum(DISTINCT id)\"",
      "select id from (select id from items)" -> "a parenthesized query",
    )
    samples.foreach { (sql, expected) =>
      val thrown = the[ScarletUnsupportedFailure] thrownBy {
        val _ = Sql.run(sql, tables)
      }
      if expected == "a parenthesized query" then thrown.getMessage should include(expected)
      else thrown.getMessage should startWith(expected)
      refuseLeaks(thrown.getMessage)
    }
  }

  "a limited value" should "run" in {
    Sql.run("select count(*) from items limit 1", tables) match
      case QueryResult.Rows(rows) =>
        rows.collect().toList.map(_.cells) shouldBe List(Vector(Cell.Int64(3L)))
      case _ => fail("expected rows")
  }

  private def runIds(prepared: PreparedQuery, id: Int): List[Vector[Cell]] =
    prepared.run(tables, Seq(SqlParam.Int(id.toLong)), QueryOptions.default) match
      case QueryResult.Value(None, _) => fail("expected a scalar value")
      case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
      case QueryResult.Value(Some(_), _) => fail("expected rows")

  private def runAdHoc(sql: String, id: Int): List[Vector[Cell]] =
    Sql.run(sql, tables, Seq(SqlParam.Int(id.toLong)), QueryOptions.default) match
      case QueryResult.Value(None, _) => fail("expected a scalar value")
      case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
      case QueryResult.Value(Some(_), _) => fail("expected rows")

  private def refuseLeaks(message: String): Unit =
    banned.foreach { name =>
      withClue(s"$message contains $name") {
        message should not include name
      }
    }
