package com.ewoodbury.scarlet.sql

import java.util.concurrent.atomic.AtomicInteger

import net.sf.jsqlparser.parser.CCJSqlParserUtil
import net.sf.jsqlparser.statement.select.PlainSelect
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.ColumnPlans
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.SqlBatch
import com.ewoodbury.scarlet.sql.internal.{SqlMentions, SqlShared}

/**
 * Assignment 768: the shared subquery result cache counts its retained row results against
 * `memoryLimitBytes`. With no limit, reuse is unchanged; with a limit the retained total would
 * pass, the entry is skipped and the next occurrence converts again, so results stay the same and
 * only the reuse is lost.
 *
 * These tests drive [[SqlShared.rows]] directly, with a rendering that shows each select twice, so
 * the cache's occurrence gate opens and no join, group, or sort reservation can mask the estimate
 * under test: a plain source scan reserves nothing.
 */
class TestSharedSubqueryCacheMemoryLimit768 extends AnyFlatSpec with Matchers with SqlBatch:

  private val tableSchema = Vector(
    ColumnField("k", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int32),
  )

  private final class CountingSource(data: Vector[Vector[Cell]]) extends TableSource:
    def schema: Vector[ColumnField] = tableSchema
    val scans = new AtomicInteger(0)
    def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
      scan(projection, limit, None)
    override def scan(
        projection: Option[Seq[String]],
        limit: Option[Long],
        predicate: Option[TablePredicate],
    ): ColumnarCursor =
      val _ = scans.incrementAndGet()
      val names = projection.map(_.toVector).getOrElse(tableSchema.map(_.name))
      val fields = tableSchema.toArray
      val rowsData = data.map(_.toArray).toArray
      val columns = names.map { name =>
        val ordinal = tableSchema.indexWhere(_.name == name)
        ColumnPlans.ofCells(fields(ordinal), rowsData.map(row => row(ordinal)).toVector)
      }
      ColumnarCursor.of(Vector(Column.batch(columns)))

  private val data = Vector(
    Vector(Cell.Int32(1), Cell.Int32(10)),
    Vector(Cell.Int32(1), Cell.Int32(20)),
    Vector(Cell.Int32(2), Cell.Int32(30)),
    Vector(Cell.Int32(3), Cell.Int32(40)),
  )

  private val expected = data.toList

  private def parseSelect(sql: String): PlainSelect =
    CCJSqlParserUtil.parse(sql) match
      case select: PlainSelect => select
      case other => fail(s"expected a plain select, got $other")

  /** Runs `select` through [[SqlShared.rows]] twice under `options`, counting source scans. */
  private def runTwice(
      sql: String,
      statementSql: String,
      options: QueryOptions = QueryOptions.default,
  ): (List[Vector[Cell]], List[Vector[Cell]], Int) =
    val source = new CountingSource(data)
    val tables = Map("t" -> Dataset.fromSource(source))
    val select = parseSelect(sql)
    QueryOptions.using(options) {
      val mentions = SqlMentions.of(CCJSqlParserUtil.parse(statementSql))
      SqlShared.cache.withValue(Option(new SqlShared.Cache(mentions))) {
        def convert(): QueryResult = QueryResult.Rows(Dataset.fromSource(source))
        val first = SqlShared.rows(select, tables, explainOnly = false)(convert())
        val second = SqlShared.rows(select, tables, explainOnly = false)(convert())
        def collected(result: QueryResult): List[Vector[Cell]] =
          result match
            case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
            case other => fail(s"expected rows, got $other")
        (collected(first), collected(second), source.scans.get())
      }
    }

  private val twiceSql = "(select k, v from t) union all (select k, v from t)"

  "a repeated subquery" should "scan once with no limit" in {
    val (first, second, scans) = runTwice("select k, v from t", twiceSql)
    first shouldBe expected
    second shouldBe expected
    scans shouldBe 1
  }

  it should "scan once under a generous limit" in {
    val (first, second, scans) =
      runTwice(
        "select k, v from t",
        twiceSql,
        QueryOptions(memoryLimitBytes = Some(1L << 40)),
      )
    first shouldBe expected
    second shouldBe expected
    scans shouldBe 1
  }

  it should "recompute instead of caching under a tiny limit, with the same rows" in {
    val (first, second, scans) =
      runTwice("select k, v from t", twiceSql, QueryOptions(memoryLimitBytes = Some(1L)))
    first shouldBe expected
    second shouldBe expected
    scans shouldBe 2
  }

  it should "count results already held by the cache" in {
    val bothTwice = SqlMentions.of(
      CCJSqlParserUtil.parse(
        "(select k, v from t) union all (select k, v from t) union all " +
          "(select k, v as w from t) union all (select k, v as w from t)",
      ),
    )
    val source = new CountingSource(data)
    val tables = Map("t" -> Dataset.fromSource(source))
    val firstSelect = parseSelect("select k, v from t")
    val secondSelect = parseSelect("select k, v as w from t")
    val scans = QueryOptions.using(QueryOptions(memoryLimitBytes = Some(129L))) {
      SqlShared.cache.withValue(
        Option(new SqlShared.Cache(bothTwice)),
      ) {
        def convert(): QueryResult = QueryResult.Rows(Dataset.fromSource(source))
        def collected(result: QueryResult): List[Vector[Cell]] =
          result match
            case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
            case other => fail(s"expected rows, got $other")
        val first = collected(SqlShared.rows(firstSelect, tables, explainOnly = false)(convert()))
        val again = collected(SqlShared.rows(firstSelect, tables, explainOnly = false)(convert()))
        val second =
          collected(SqlShared.rows(secondSelect, tables, explainOnly = false)(convert()))
        val repeated =
          collected(SqlShared.rows(secondSelect, tables, explainOnly = false)(convert()))
        first shouldBe expected
        again shouldBe expected
        second shouldBe expected
        repeated shouldBe expected
        source.scans.get()
      }
    }
    // Each materialized projection is 4 rows x 2 fields = 128 bytes by the cache's estimate.
    // The first entry fits in 129, so the repeat of the first select is served from the cache;
    // the second entry would take the total to 256, so it is skipped and its repeat converts
    // again: 3 scans instead of 2.
    scans shouldBe 3
  }
