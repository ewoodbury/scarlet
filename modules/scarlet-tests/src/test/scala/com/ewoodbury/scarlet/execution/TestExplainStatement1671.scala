package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.api.{
  Column,
  Dataset,
}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{WideFields, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql, SqlParam}

/** Assignment 1671: SQL `EXPLAIN <query>` returns the plan text as rows and runs nothing. */
final class TestExplainStatement1671 extends AnyFlatSpec with SqlBatch with Matchers:

  private val tables: Map[String, Dataset[Row]] = table(2)(
    WideInput.ints("id", Array(1, 2, 3)),
    WideInput.ints("v", Array(10, 20, 30)),
  )

  private def explained(
      statement: String,
      input: Map[String, Dataset[Row]] = tables,
      params: Seq[SqlParam] = Seq.empty,
  ): (Vector[String], Vector[String]) =
    val result =
      if params.isEmpty then Sql.run(statement, input)
      else Sql.run(statement, input, params, QueryOptions.default)
    result match
      case QueryResult.Rows(rows) =>
        val names =
          WideFields.known(rows.plan).map(_.map(_.name)).getOrElse(Vector.empty[String])
        val lines = rows.collect().toList.map { row =>
          row.cells match
            case Vector(Cell.Utf8(text)) => text
            case other => fail(s"expected one text cell, got $other")
        }.toVector
        (names, lines)
      case other => fail(s"expected rows, got $other")

  private final class CountingSource extends TableSource:
    def schema: Vector[ColumnField] = Vector(
      ColumnField("id", ColumnKind.Int32),
      ColumnField("v", ColumnKind.Int32),
    )
    val scans = new AtomicInteger(0)

    def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
      scan(projection, limit, None)

    override def scan(
        projection: Option[Seq[String]],
        limit: Option[Long],
        predicate: Option[TablePredicate],
    ): ColumnarCursor =
      val _ = scans.incrementAndGet()
      val names = projection.map(_.toVector).getOrElse(schema.map(_.name))
      val columns = names.map {
        case "id" => Column.int32("id", Array(1, 2, 3))
        case "v" => Column.int32("v", Array(10, 20, 30))
        case other => throw new IllegalArgumentException(s"column $other is not in the table")
      }
      ColumnarCursor.of(Vector(Column.batch(columns)))

  "EXPLAIN" should "return the same plan text as Sql.explain, one row per line" in {
    val query = "select id, v from t where v >= 20 order by id"
    val expected = Sql.explain(query, tables)
    val (names, lines) = explained(s"EXPLAIN $query")
    names shouldBe Vector("plan")
    lines shouldBe expected.split("\n", -1).toVector
    lines.mkString("\n") shouldBe expected
  }

  it should "describe a scalar aggregate's rows without computing the scalar" in {
    val query = "select count(*) from t"
    val (_, lines) = explained(s"EXPLAIN $query")
    lines.mkString("\n") shouldBe Sql.explain(query, tables)
  }

  it should "execute no scan" in {
    val source = new CountingSource
    val input = Map("t" -> Dataset.fromSource(source))
    val (_, lines) = explained("EXPLAIN select id from t where v >= 20", input)
    lines.nonEmpty shouldBe true
    source.scans.get() shouldBe 0
    Sql.run("select id from t where v >= 20", input) match
      case QueryResult.Rows(rows) => rows.collect().toList.size shouldBe 2
      case other => fail(s"expected rows, got $other")
    source.scans.get() should be > 0
  }

  it should "bind parameters in the described query" in {
    val query = "select id from t where v >= ?"
    val params = Seq(SqlParam.Int(20))
    val (_, lines) = explained(s"EXPLAIN $query", params = params)
    lines.mkString("\n") shouldBe Sql.explain(query, tables, params)
  }

  it should "work through a prepared statement" in {
    val prepared = Sql.prepare("EXPLAIN select id from t where v >= ?")
    val result = prepared.run(tables, Seq(SqlParam.Int(20)), QueryOptions.default)
    result match
      case QueryResult.Rows(rows) =>
        val lines = rows.collect().toList.map { row =>
          row.cells match
            case Vector(Cell.Utf8(text)) => text
            case other => fail(s"expected one text cell, got $other")
        }
        lines.mkString("\n") shouldBe Sql.explain(
          "select id from t where v >= ?",
          tables,
          Seq(SqlParam.Int(20)),
        )
      case other => fail(s"expected rows, got $other")
  }

  "EXPLAIN ANALYZE" should "stay refused by name" in {
    val failed = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("EXPLAIN ANALYZE select count(*) from t", tables)
    }
    failed.getMessage should include("EXPLAIN ANALYZE is not supported")
  }

  "EXPLAIN with options" should "be refused by name" in {
    val failed = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("EXPLAIN VERBOSE select id from t", tables)
    }
    failed.getMessage should include("EXPLAIN VERBOSE is not supported")
  }

  "EXPLAIN of an unsupported query" should "refuse it by name" in {
    val failed = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("EXPLAIN select id from t tablesample bernoulli (10)", tables)
    }
    failed.getMessage should include("SAMPLE is not supported")
  }
