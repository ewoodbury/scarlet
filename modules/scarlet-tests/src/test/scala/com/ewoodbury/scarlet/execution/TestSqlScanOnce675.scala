package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.internal.ColumnPlans
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.SuiteFixtures.dayOf
import com.ewoodbury.scarlet.sql.Sql

/**
 * A table is scanned once per distinct consumer plan, and a correlated aggregate over a joined
 * outer frame holds the outer frame once instead of evaluating the join for the distinct keys and
 * again for the join back. Q15's identical derived tables share through [[SqlShared]]; Q17's
 * `0.2 * avg(l_quantity)` threshold aggregates `lineitem` once and reads `part` once.
 */
class TestSqlScanOnce675 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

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

  private val supplierSchema = Vector(
    ColumnField("s_suppkey", ColumnKind.Int32),
    ColumnField("s_name", ColumnKind.Utf8),
    ColumnField("s_address", ColumnKind.Utf8),
    ColumnField("s_phone", ColumnKind.Utf8),
  )
  private val supplierData = Vector(
    Vector(Cell.Int32(10), Cell.Utf8("A"), Cell.Utf8("ADDR"), Cell.Utf8("PHONE")),
    Vector(Cell.Int32(11), Cell.Utf8("B"), Cell.Utf8("ADDR2"), Cell.Utf8("PHONE2")),
    Vector(Cell.Int32(12), Cell.Utf8("C"), Cell.Utf8("ADDR3"), Cell.Utf8("PHONE3")),
  )
  private val lineitem15Schema = Vector(
    ColumnField("l_suppkey", ColumnKind.Int32),
    ColumnField("l_shipdate", ColumnKind.Int32),
    ColumnField("l_extendedprice", ColumnKind.Int32),
    ColumnField("l_discount", ColumnKind.Int32),
  )
  private val lineitem15Data = Vector(
    Vector(Cell.Int32(10), Cell.Int32(dayOf("1996-01-15")), Cell.Int32(40), Cell.Int32(0)),
    Vector(Cell.Int32(10), Cell.Int32(dayOf("1996-02-01")), Cell.Int32(10), Cell.Int32(0)),
    Vector(Cell.Int32(11), Cell.Int32(dayOf("1996-01-20")), Cell.Int32(20), Cell.Int32(0)),
    Vector(Cell.Int32(10), Cell.Int32(dayOf("1996-04-01")), Cell.Int32(99), Cell.Int32(0)),
    Vector(Cell.Int32(12), Cell.Int32(dayOf("1995-12-01")), Cell.Int32(80), Cell.Int32(0)),
  )
  private val partSchema = Vector(
    ColumnField("p_partkey", ColumnKind.Int32),
    ColumnField("p_brand", ColumnKind.Utf8),
    ColumnField("p_container", ColumnKind.Utf8),
  )
  private val partData = Vector(
    Vector(Cell.Int32(1), Cell.Utf8("Brand#23"), Cell.Utf8("MED BOX")),
    Vector(Cell.Int32(2), Cell.Utf8("Brand#12"), Cell.Utf8("SM BOX")),
  )
  private val lineitem17Schema = Vector(
    ColumnField("l_partkey", ColumnKind.Int32),
    ColumnField("l_quantity", ColumnKind.Decimal(15, 2)),
    ColumnField("l_extendedprice", ColumnKind.Decimal(15, 2)),
  )
  private val lineitem17Data = Vector(
    Vector(Cell.Int32(1), Cell.Decimal(15, 2, 100L), Cell.Decimal(15, 2, 7000L)),
    Vector(Cell.Int32(1), Cell.Decimal(15, 2, 10000L), Cell.Decimal(15, 2, 8000L)),
    Vector(Cell.Int32(2), Cell.Decimal(15, 2, 1000000L), Cell.Decimal(15, 2, 99900L)),
  )

  private def counted(
      sql: String,
      sources: Map[String, CountingSource],
  ): List[Vector[Cell]] =
    val tables = sources.map { case (name, source) => name -> Dataset.fromSource(source) }
    rows(sql, tables, optimize = true)._1

  "query 15" should "scan lineitem once for its two identical derived tables" in {
    val supplier = new CountingSource(supplierSchema, supplierData)
    val lineitem = new CountingSource(lineitem15Schema, lineitem15Data)
    val result = counted(
      """select s_suppkey, s_name, s_address, s_phone, total_revenue
        |from supplier, (
        |  select l_suppkey as supplier_no,
        |  sum(l_extendedprice * (1 - l_discount)) as total_revenue
        |  from lineitem
        |  where l_shipdate >= date '1996-01-01'
        |  and l_shipdate < date '1996-01-01' + interval '3' month
        |  group by l_suppkey
        |) as revenue0
        |where s_suppkey = supplier_no
        |and total_revenue = (
        |  select max(total_revenue)
        |  from (
        |    select l_suppkey as supplier_no,
        |    sum(l_extendedprice * (1 - l_discount)) as total_revenue
        |    from lineitem
        |    where l_shipdate >= date '1996-01-01'
        |    and l_shipdate < date '1996-01-01' + interval '3' month
        |    group by l_suppkey
        |  ) as revenue0
        |)
        |order by s_suppkey""".stripMargin,
      Map("supplier" -> supplier, "lineitem" -> lineitem),
    )
    result.shouldBe(
      List(
        Vector(
          Cell.Int32(10),
          Cell.Utf8("A"),
          Cell.Utf8("ADDR"),
          Cell.Utf8("PHONE"),
          Cell.Int64(50L),
        ),
      ),
    )
    lineitem.scans.get().shouldBe(1)
    supplier.scans.get().shouldBe(1)
  }

  it should "scan lineitem once when a WITH name is used again inside a comparison" in {
    val supplier = new CountingSource(supplierSchema, supplierData)
    val lineitem = new CountingSource(lineitem15Schema, lineitem15Data)
    val result = counted(
      """with revenue as (
        |  select l_suppkey as supplier_no,
        |  sum(l_extendedprice * (1 - l_discount)) as total_revenue
        |  from lineitem
        |  where l_shipdate >= date '1996-01-01'
        |  and l_shipdate < date '1996-01-01' + interval '3' month
        |  group by l_suppkey
        |)
        |select s_suppkey, total_revenue from supplier, revenue
        |where s_suppkey = supplier_no
        |and total_revenue = (select max(total_revenue) from revenue)
        |order by s_suppkey""".stripMargin,
      Map("supplier" -> supplier, "lineitem" -> lineitem),
    )
    result.shouldBe(List(Vector(Cell.Int32(10), Cell.Int64(50L))))
    lineitem.scans.get().shouldBe(1)
  }

  "query 17" should "read part once and lineitem once, aggregating from the held outer frame" in {
    val part = new CountingSource(partSchema, partData)
    val lineitem = new CountingSource(lineitem17Schema, lineitem17Data)
    val result = counted(
      """select sum(l_extendedprice) / 7.0 as avg_yearly
        |from lineitem, part
        |where p_partkey = l_partkey
        |and p_brand = 'Brand#23'
        |and p_container = 'MED BOX'
        |and l_quantity < (
        |  select 0.2 * avg(l_quantity)
        |  from lineitem
        |  where l_partkey = p_partkey)""".stripMargin,
      Map("part" -> part, "lineitem" -> lineitem),
    )
    result.shouldBe(List(Vector(Cell.Float64(10.0))))
    part.scans.get().shouldBe(1)
    lineitem.scans.get().shouldBe(1)
  }

  "EXPLAIN of query 17" should "execute no scan" in {
    val part = new CountingSource(partSchema, partData)
    val lineitem = new CountingSource(lineitem17Schema, lineitem17Data)
    val _ = Sql.explain(
      """select sum(l_extendedprice) / 7.0 as avg_yearly
        |from lineitem, part
        |where p_partkey = l_partkey
        |and p_brand = 'Brand#23'
        |and p_container = 'MED BOX'
        |and l_quantity < (
        |  select 0.2 * avg(l_quantity)
        |  from lineitem
        |  where l_partkey = p_partkey)""".stripMargin,
      Map("part" -> Dataset.fromSource(part), "lineitem" -> Dataset.fromSource(lineitem)),
    )
    part.scans.get().shouldBe(0)
    lineitem.scans.get().shouldBe(0)
  }
