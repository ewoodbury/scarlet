package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.internal.ColumnPlans
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.Sql

/**
 * The correlated average in TPC-H Q17 is computed from the outer frame `MinMatch.joined` already
 * holds, so `lineitem` is scanned once. The path keeps the old inner scan when the inner side has
 * its own predicate, when an outer filter touches an inner column, or when the aggregate is a sum
 * (duplicating an outer row would change it).
 */
class TestQ17OuterFrame707 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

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

  private val partSchema = Vector(
    ColumnField("p_partkey", ColumnKind.Int32),
    ColumnField("p_brand", ColumnKind.Utf8),
    ColumnField("p_container", ColumnKind.Utf8),
  )
  private val partData = Vector(
    Vector(Cell.Int32(1), Cell.Utf8("Brand#23"), Cell.Utf8("MED BOX")),
    Vector(Cell.Int32(2), Cell.Utf8("Brand#12"), Cell.Utf8("SM BOX")),
    Vector(Cell.Int32(3), Cell.Utf8("Brand#23"), Cell.Utf8("MED BOX")),
  )
  private val lineitemSchema = Vector(
    ColumnField("l_partkey", ColumnKind.Int32),
    ColumnField("l_quantity", ColumnKind.Decimal(15, 2)),
    ColumnField("l_extendedprice", ColumnKind.Decimal(15, 2)),
  )
  private val lineitemData = Vector(
    Vector(Cell.Int32(1), Cell.Decimal(15, 2, 1000L), Cell.Decimal(15, 2, 7000L)),
    Vector(Cell.Int32(1), Cell.Decimal(15, 2, 10000L), Cell.Decimal(15, 2, 8000L)),
    Vector(Cell.Int32(1), Cell.Null, Cell.Decimal(15, 2, 7000L)),
    Vector(Cell.Int32(2), Cell.Decimal(15, 2, 100000L), Cell.Decimal(15, 2, 9990L)),
  )

  private def counted(sql: String, sources: Map[String, CountingSource]): List[Vector[Cell]] =
    val tables = sources.map { case (name, source) => name -> Dataset.fromSource(source) }
    rows(sql, tables, optimize = true)._1

  private val q17 =
    """select sum(l_extendedprice) / 7.0 as avg_yearly
      |from lineitem, part
      |where p_partkey = l_partkey
      |and p_brand = 'Brand#23'
      |and p_container = 'MED BOX'
      |and l_quantity < (
      |  select 0.2 * avg(l_quantity)
      |  from lineitem
      |  where l_partkey = p_partkey)""".stripMargin

  "query 17 from the held outer frame" should "read each table once, with a null measure and a part with no lineitem rows" in {
    val part = new CountingSource(partSchema, partData)
    val lineitem = new CountingSource(lineitemSchema, lineitemData)
    val result = counted(q17, Map("part" -> part, "lineitem" -> lineitem))
    result.shouldBe(List(Vector(Cell.Float64(10.0))))
    part.scans.get().shouldBe(1)
    lineitem.scans.get().shouldBe(1)
  }

  "query 17 with an inner predicate" should "keep the old inner scan" in {
    val part = new CountingSource(partSchema, partData)
    val lineitem = new CountingSource(lineitemSchema, lineitemData)
    val result = counted(
      """select sum(l_extendedprice) / 7.0 as avg_yearly
        |from lineitem, part
        |where p_partkey = l_partkey
        |and p_brand = 'Brand#23'
        |and p_container = 'MED BOX'
        |and l_quantity < (
        |  select 0.2 * avg(l_quantity)
        |  from lineitem
        |  where l_partkey = p_partkey
        |  and l_quantity > 0)""".stripMargin,
      Map("part" -> part, "lineitem" -> lineitem),
    )
    result.shouldBe(List(Vector(Cell.Float64(10.0))))
    part.scans.get().shouldBe(1)
    lineitem.scans.get().shouldBe(2)
  }

  "query 17 with an outer filter on an inner column" should "keep the old inner scan" in {
    val part = new CountingSource(partSchema, partData)
    val lineitem = new CountingSource(lineitemSchema, lineitemData)
    val result = counted(
      """select sum(l_extendedprice) / 7.0 as avg_yearly
        |from lineitem, part
        |where p_partkey = l_partkey
        |and p_brand = 'Brand#23'
        |and p_container = 'MED BOX'
        |and l_extendedprice > 75
        |and l_quantity < (
        |  select 0.2 * avg(l_quantity)
        |  from lineitem
        |  where l_partkey = p_partkey)""".stripMargin,
      Map("part" -> part, "lineitem" -> lineitem),
    )
    result.shouldBe(List(Vector(Cell.Null)))
    part.scans.get().shouldBe(1)
    lineitem.scans.get().shouldBe(2)
  }

  "query 17 with a sum" should "keep the old inner scan" in {
    val part = new CountingSource(partSchema, partData)
    val lineitem = new CountingSource(lineitemSchema, lineitemData)
    val result = counted(
      """select sum(l_extendedprice) / 7.0 as avg_yearly
        |from lineitem, part
        |where p_partkey = l_partkey
        |and p_brand = 'Brand#23'
        |and p_container = 'MED BOX'
        |and l_quantity < (
        |  select 0.2 * sum(l_quantity)
        |  from lineitem
        |  where l_partkey = p_partkey)""".stripMargin,
      Map("part" -> part, "lineitem" -> lineitem),
    )
    result.shouldBe(List(Vector(Cell.Float64(10.0))))
    part.scans.get().shouldBe(1)
    lineitem.scans.get().shouldBe(2)
  }

  "EXPLAIN of query 17" should "execute no scan" in {
    val part = new CountingSource(partSchema, partData)
    val lineitem = new CountingSource(lineitemSchema, lineitemData)
    val _ = Sql.explain(
      q17,
      Map("part" -> Dataset.fromSource(part), "lineitem" -> Dataset.fromSource(lineitem)),
    )
    part.scans.get().shouldBe(0)
    lineitem.scans.get().shouldBe(0)
  }
