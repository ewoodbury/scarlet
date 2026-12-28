package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.internal.ColumnPlans
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 740: a query-scoped cache of decoded scan batches. Two scans of one source with the
 * same projection and pushed predicate decode once; different projections decode separately, and a
 * memory limit drops the cache instead of failing.
 */
class TestScanDecodeReuse740 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private final class CountingSource(
      val schema: Vector[ColumnField],
      data: Vector[Vector[Cell]],
  ) extends TableSource:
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
      val fields = schema.toArray
      val rowsData = data.map(_.toArray).toArray
      val columns = names.map { name =>
        val ordinal = schema.indexWhere(_.name == name)
        ColumnPlans.ofCells(fields(ordinal), rowsData.map(row => row(ordinal)).toVector)
      }
      ColumnarCursor.of(Vector(Column.batch(columns)))

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("name", ColumnKind.Utf8),
    ColumnField("amt", ColumnKind.Int32),
  )
  private val data = Vector(
    Vector(Cell.Int32(1), Cell.Utf8("a"), Cell.Int32(10)),
    Vector(Cell.Int32(2), Cell.Utf8("b"), Cell.Int32(20)),
    Vector(Cell.Int32(3), Cell.Null, Cell.Int32(30)),
    Vector(Cell.Int32(4), Cell.Utf8("a"), Cell.Int32(40)),
  )

  private def tables(source: CountingSource): Map[String, Dataset[Row]] =
    Map("t" -> Dataset.fromSource(source))

  private val selfJoin =
    "select a.id, a.name, b.name, a.amt, b.amt from t a join t b on a.id = b.id order by a.id"

  "self-join" should "agree with DuckDB" in {
    duckPaths(selfJoin, tables(new CountingSource(schema, data)))._1 shouldBe List(
      Vector(Cell.Int32(1), Cell.Utf8("a"), Cell.Utf8("a"), Cell.Int32(10), Cell.Int32(10)),
      Vector(Cell.Int32(2), Cell.Utf8("b"), Cell.Utf8("b"), Cell.Int32(20), Cell.Int32(20)),
      Vector(Cell.Int32(3), Cell.Null, Cell.Null, Cell.Int32(30), Cell.Int32(30)),
      Vector(Cell.Int32(4), Cell.Utf8("a"), Cell.Utf8("a"), Cell.Int32(40), Cell.Int32(40)),
    )
  }

  "union of identical scans" should "decode the source once for both scans" in {
    val sql =
      "select id, name, amt from t union all select id, name, amt from t order by id, name, amt"
    val source = new CountingSource(schema, data)
    val result = rows(sql, tables(source), optimize = true)._1
    result shouldBe List(
      Vector(Cell.Int32(1), Cell.Utf8("a"), Cell.Int32(10)),
      Vector(Cell.Int32(1), Cell.Utf8("a"), Cell.Int32(10)),
      Vector(Cell.Int32(2), Cell.Utf8("b"), Cell.Int32(20)),
      Vector(Cell.Int32(2), Cell.Utf8("b"), Cell.Int32(20)),
      Vector(Cell.Int32(3), Cell.Null, Cell.Int32(30)),
      Vector(Cell.Int32(3), Cell.Null, Cell.Int32(30)),
      Vector(Cell.Int32(4), Cell.Utf8("a"), Cell.Int32(40)),
      Vector(Cell.Int32(4), Cell.Utf8("a"), Cell.Int32(40)),
    )
    source.scans.get() shouldBe 1
    duckPaths(sql, tables(new CountingSource(schema, data)))._1 shouldBe result
  }

  "different projections" should "decode separately and agree with DuckDB" in {
    val sql = "select id, (select max(amt) from t) as peak from t order by id"
    val source = new CountingSource(schema, data)
    val result = rows(sql, tables(source), optimize = true)._1
    result shouldBe List(
      Vector(Cell.Int32(1), Cell.Int64(40L)),
      Vector(Cell.Int32(2), Cell.Int64(40L)),
      Vector(Cell.Int32(3), Cell.Int64(40L)),
      Vector(Cell.Int32(4), Cell.Int64(40L)),
    )
    source.scans.get() shouldBe 2
    duckPaths(sql, tables(new CountingSource(schema, data)))._1 shouldBe result
  }

  "different filters" should "keep residual filters separate and agree with DuckDB" in {
    val sql =
      "select sum(amt) as s from t where id > 1 union all select sum(amt) from t where id > 2"
    duckPaths(sql, tables(new CountingSource(schema, data)))._1 shouldBe List(
      Vector(Cell.Int64(90L)),
      Vector(Cell.Int64(70L)),
    )
  }

  "scalar subquery plus outer read" should "agree with DuckDB" in {
    val sql = "select id, amt, (select avg(amt) from t where amt > 15) as hi from t order by id"
    duckPaths(sql, tables(new CountingSource(schema, data)))._1 shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Float64(30.0)),
      Vector(Cell.Int32(2), Cell.Int32(20), Cell.Float64(30.0)),
      Vector(Cell.Int32(3), Cell.Int32(30), Cell.Float64(30.0)),
      Vector(Cell.Int32(4), Cell.Int32(40), Cell.Float64(30.0)),
    )
  }

  "a memory limit" should "drop the cache and still return correct rows" in {
    val source = new CountingSource(schema, data)
    val sql = "select count(*) as n from t union all select count(*) from t"
    val result = Sql.run(sql, tables(source)) match
      case QueryResult.Rows(rows) =>
        rows.collect(QueryOptions(memoryLimitBytes = Some(120L))).toList
      case QueryResult.Value(_, _) => fail("expected rows")
    result.map(_.cells) shouldBe List(Vector(Cell.Int64(4L)), Vector(Cell.Int64(4L)))
    source.scans.get() shouldBe 2
  }

  "EXPLAIN" should "execute no scan" in {
    val source = new CountingSource(schema, data)
    val _ = Sql.explain(selfJoin, tables(source))
    source.scans.get() shouldBe 0
  }
