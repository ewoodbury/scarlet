package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.internal.ColumnPlans
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.SqlFixtures.columns
import com.ewoodbury.scarlet.execution.SuiteFixtures.dayOf
import com.ewoodbury.scarlet.sql.Sql

/**
 * Correlated min and sum comparisons (assignment 736). A minimum whose inner joins and filters are
 * already in the outer frame is aggregated from that frame, so those tables are scanned once. A
 * sum the outer frame does not hold still restricts the inner scan to the outer keys, and that
 * restriction reads the outer plan again instead of copying every outer column. `EXPLAIN` runs no
 * scan. Results match DuckDB, including null keys, duplicate keys, an empty inner input, a
 * coefficient, a decimal measure, and an inner filter.
 */
class TestCorrelatedMinMatch736 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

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
      val built = names.map { name =>
        val ordinal = schema.indexWhere(_.name == name)
        ColumnPlans.ofCells(fields(ordinal), rowsData.map(row => row(ordinal)).toVector)
      }
      ColumnarCursor.of(Vector(Column.batch(built)))

  private val q2 =
    """select s_acctbal, n_name, s_name, p_partkey
      |from part, supplier, partsupp, nation, region
      |where p_partkey = ps_partkey
      |and s_suppkey = ps_suppkey
      |and p_size = 15
      |and p_type = 'BRASS'
      |and s_nationkey = n_nationkey
      |and n_regionkey = r_regionkey
      |and r_name = 'EUROPE'
      |and ps_supplycost = (
      |  select min(ps_supplycost)
      |  from partsupp, supplier, nation, region
      |  where p_partkey = ps_partkey
      |  and s_suppkey = ps_suppkey
      |  and s_nationkey = n_nationkey
      |  and n_regionkey = r_regionkey
      |  and r_name = 'EUROPE')
      |order by s_acctbal desc, n_name, s_name, p_partkey""".stripMargin

  private val q20 =
    """select s_name, s_address
      |from supplier, nation
      |where s_suppkey in (
      |  select ps_suppkey from partsupp
      |  where ps_partkey in (
      |    select p_partkey from part where p_name like 'forest%')
      |  and ps_availqty > (
      |    select 0.5 * sum(l_quantity) from lineitem
      |    where l_partkey = ps_partkey
      |    and l_suppkey = ps_suppkey
      |    and l_shipdate >= date '1994-01-01'
      |    and l_shipdate < date '1995-01-01'))
      |and s_nationkey = n_nationkey
      |and n_name = 'CANADA'
      |order by s_name""".stripMargin

  "query 2" should "scan each joined table once and match DuckDB" in {
    val part = partSource
    val supplier = supplierSource
    val partsupp = partsuppSource
    val nation = nationSource
    val region = regionSource
    val tables = Map(
      "part" -> Dataset.fromSource(part),
      "supplier" -> Dataset.fromSource(supplier),
      "partsupp" -> Dataset.fromSource(partsupp),
      "nation" -> Dataset.fromSource(nation),
      "region" -> Dataset.fromSource(region),
    )
    val result = rows(q2, tables, optimize = true)._1
    result.shouldBe(duckPaths(q2, q2Tables)._1)
    part.scans.get().shouldBe(1)
    supplier.scans.get().shouldBe(1)
    partsupp.scans.get().shouldBe(1)
    nation.scans.get().shouldBe(1)
    region.scans.get().shouldBe(1)
    val explained = Sql.explain(q2, tables)
    part.scans.get().shouldBe(1)
    supplier.scans.get().shouldBe(1)
    partsupp.scans.get().shouldBe(1)
    nation.scans.get().shouldBe(1)
    region.scans.get().shouldBe(1)
    explained.should(include("plan:"))
  }

  "query 20" should "read lineitem once and read the partsupp side again for the key restriction" in {
    val inside = dayOf("1994-06-01")
    val outside = dayOf("1995-01-01")
    val supplier = new CountingSource(
      Vector(
        ColumnField("s_suppkey", ColumnKind.Int32),
        ColumnField("s_name", ColumnKind.Utf8),
        ColumnField("s_address", ColumnKind.Utf8),
        ColumnField("s_nationkey", ColumnKind.Int32),
      ),
      Vector(
        Vector(Cell.Int32(1), Cell.Utf8("A"), Cell.Utf8("ADDR1"), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Utf8("B"), Cell.Utf8("ADDR2"), Cell.Int32(1)),
        Vector(Cell.Int32(3), Cell.Utf8("C"), Cell.Utf8("ADDR3"), Cell.Int32(2)),
      ),
    )
    val nation = new CountingSource(
      Vector(
        ColumnField("n_nationkey", ColumnKind.Int32),
        ColumnField("n_name", ColumnKind.Utf8),
      ),
      Vector(
        Vector(Cell.Int32(1), Cell.Utf8("CANADA")),
        Vector(Cell.Int32(2), Cell.Utf8("FRANCE")),
      ),
    )
    val part = new CountingSource(
      Vector(
        ColumnField("p_partkey", ColumnKind.Int32),
        ColumnField("p_name", ColumnKind.Utf8),
      ),
      Vector(
        Vector(Cell.Int32(1), Cell.Utf8("forest")),
        Vector(Cell.Int32(2), Cell.Utf8("brass")),
      ),
    )
    val partsupp = new CountingSource(
      Vector(
        ColumnField("ps_partkey", ColumnKind.Int32),
        ColumnField("ps_suppkey", ColumnKind.Int32),
        ColumnField("ps_availqty", ColumnKind.Int32),
      ),
      Vector(
        Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int32(100)),
        Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(10)),
        Vector(Cell.Int32(2), Cell.Int32(1), Cell.Int32(100)),
      ),
    )
    val lineitem = new CountingSource(
      Vector(
        ColumnField("l_partkey", ColumnKind.Int32),
        ColumnField("l_suppkey", ColumnKind.Int32),
        ColumnField("l_quantity", ColumnKind.Decimal(15, 2)),
        ColumnField("l_shipdate", ColumnKind.Date),
      ),
      Vector(
        Vector(Cell.Int32(1), Cell.Int32(1), Cell.Decimal(15, 2, 10000L), Cell.Date(inside)),
        Vector(Cell.Int32(1), Cell.Int32(1), Cell.Decimal(15, 2, 10000L), Cell.Date(outside)),
        Vector(Cell.Int32(1), Cell.Int32(2), Cell.Decimal(15, 2, 30000L), Cell.Date(inside)),
        Vector(Cell.Int32(2), Cell.Int32(1), Cell.Decimal(15, 2, 1000L), Cell.Date(inside)),
      ),
    )
    val tables = Map(
      "supplier" -> Dataset.fromSource(supplier),
      "nation" -> Dataset.fromSource(nation),
      "part" -> Dataset.fromSource(part),
      "partsupp" -> Dataset.fromSource(partsupp),
      "lineitem" -> Dataset.fromSource(lineitem),
    )
    val result = rows(q20, tables, optimize = true, columnar = true)._1
    val input = q20Tables(inside, outside)
    result.shouldBe(duckPaths(q20, input, dates = Set("l_shipdate"))._1)
    supplier.scans.get().shouldBe(1)
    nation.scans.get().shouldBe(1)
    lineitem.scans.get().shouldBe(1)
    part.scans.get().shouldBe(2)
    partsupp.scans.get().shouldBe(2)
    val _ = Sql.explain(q20, tables)
    supplier.scans.get().shouldBe(1)
    nation.scans.get().shouldBe(1)
    lineitem.scans.get().shouldBe(1)
    part.scans.get().shouldBe(2)
    partsupp.scans.get().shouldBe(2)
  }

  "a correlated minimum" should "ignore a null key, a null measure, and a duplicate key" in {
    val input = Map(
      "part" -> columns(
        WideInput.nullableInts("pk", Array(1, 1, 2, 3), Array(true, true, true, false)),
        WideInput.strings("kind", Array("BRASS", "BRASS", "BRASS", "BRASS")),
      ),
      "partsupp" -> columns(
        WideInput.nullableInts("pk", Array(1, 1, 1, 2), Array(true, true, false, true)),
        WideInput.nullableInts("cost", Array(5, 9, 1, 4), Array(true, false, true, true)),
      ),
    )
    val sql =
      """select part.pk, partsupp.cost from part, partsupp
        |where part.pk = partsupp.pk and part.kind = 'BRASS'
        |and partsupp.cost = (
        |  select min(cost) from partsupp where part.pk = partsupp.pk)
        |order by part.pk, partsupp.cost""".stripMargin
    duckPaths(sql, input)
  }

  "a correlated sum" should "scale by a coefficient and drop an empty inner side" in {
    val input = Map(
      "partsupp" -> columns(
        WideInput.ints("pk", Array(1, 1, 2)),
        WideInput.ints("sk", Array(10, 11, 10)),
        WideInput.ints("qty", Array(100, 10, 50)),
      ),
      "lineitem" -> columns(
        WideInput.ints("pk", Array(1, 1, 1)),
        WideInput.ints("sk", Array(10, 10, 11)),
        WideInput.ints("q", Array(30, 20, 100)),
      ),
    )
    val sql =
      """select pk, sk, qty from partsupp
        |where qty > (
        |  select 0.5 * sum(q) from lineitem
        |  where lineitem.pk = partsupp.pk and lineitem.sk = partsupp.sk)
        |order by pk, sk""".stripMargin
    duckPaths(sql, input)
    val empty = input.updated(
      "lineitem",
      columns(
        WideInput.ints("pk", Array.empty[Int]),
        WideInput.ints("sk", Array.empty[Int]),
        WideInput.ints("q", Array.empty[Int]),
      ),
    )
    val none =
      """select pk from partsupp
        |where qty > (select sum(q) from lineitem where lineitem.pk = partsupp.pk)""".stripMargin
    duckPaths(none, empty)
  }

  "a decimal minimum" should "keep the european minimum when the outer already joined that side" in {
    val input = Map(
      "part" -> columns(
        WideInput.ints("pk", Array(1, 2)),
        WideInput.strings("kind", Array("BRASS", "TIN")),
      ),
      "partsupp" -> columns(
        WideInput.ints("pk", Array(1, 1, 1, 2)),
        WideInput.ints("sk", Array(10, 11, 12, 10)),
        WideInput.decimals("cost", 15, 2, Array(500L, 400L, 100L, 100L)),
      ),
      "supplier" -> columns(
        WideInput.ints("sk", Array(10, 11, 12)),
        WideInput.ints("rk", Array(1, 1, 2)),
        WideInput.ints("bal", Array(10, -1, 10)),
      ),
      "region" -> columns(
        WideInput.ints("rk", Array(1, 2)),
        WideInput.strings("name", Array("EUROPE", "ASIA")),
      ),
    )
    val shared =
      """select part.pk, partsupp.cost from part, partsupp, supplier, region
        |where part.pk = partsupp.pk and partsupp.sk = supplier.sk
        |and supplier.rk = region.rk and region.name = 'EUROPE' and part.kind = 'BRASS'
        |and partsupp.cost = (
        |  select min(cost) from partsupp, supplier, region
        |  where part.pk = partsupp.pk and partsupp.sk = supplier.sk
        |  and supplier.rk = region.rk and region.name = 'EUROPE')
        |order by part.pk, partsupp.cost""".stripMargin
    duckPaths(shared, input)
    val stricter =
      """select part.pk, partsupp.cost from part, partsupp, supplier, region
        |where part.pk = partsupp.pk and partsupp.sk = supplier.sk
        |and supplier.rk = region.rk and region.name = 'EUROPE' and part.kind = 'BRASS'
        |and supplier.bal > 0
        |and partsupp.cost = (
        |  select min(cost) from partsupp, supplier, region
        |  where part.pk = partsupp.pk and partsupp.sk = supplier.sk
        |  and supplier.rk = region.rk and region.name = 'EUROPE')
        |order by part.pk""".stripMargin
    duckPaths(stricter, input)
  }

  "an inner filter" should "remove rows the outer frame still returns" in {
    val input = Map(
      "partsupp" -> columns(
        WideInput.ints("pk", Array(1, 1)),
        WideInput.ints("qty", Array(10, 112)),
      ),
      "lineitem" -> columns(
        WideInput.ints("pk", Array(1, 1, 1)),
        WideInput.ints("q", Array(10, 100, 4)),
        WideInput.ints("flag", Array(1, 1, 0)),
      ),
    )
    val sql =
      """select qty from partsupp
        |where qty > (
        |  select sum(q) from lineitem
        |  where lineitem.pk = partsupp.pk and lineitem.flag = 1)
        |order by qty""".stripMargin
    duckPaths(sql, input)
  }

  private def partSource: CountingSource = new CountingSource(
    Vector(
      ColumnField("p_partkey", ColumnKind.Int32),
      ColumnField("p_size", ColumnKind.Int32),
      ColumnField("p_type", ColumnKind.Utf8),
    ),
    Vector(
      Vector(Cell.Int32(1), Cell.Int32(15), Cell.Utf8("BRASS")),
      Vector(Cell.Int32(2), Cell.Int32(15), Cell.Utf8("TIN")),
      Vector(Cell.Int32(3), Cell.Int32(20), Cell.Utf8("BRASS")),
    ),
  )

  private def supplierSource: CountingSource = new CountingSource(
    Vector(
      ColumnField("s_suppkey", ColumnKind.Int32),
      ColumnField("s_nationkey", ColumnKind.Int32),
      ColumnField("s_name", ColumnKind.Utf8),
      ColumnField("s_acctbal", ColumnKind.Decimal(15, 2)),
    ),
    Vector(
      Vector(Cell.Int32(10), Cell.Int32(1), Cell.Utf8("A"), Cell.Decimal(15, 2, 10050L)),
      Vector(Cell.Int32(11), Cell.Int32(1), Cell.Utf8("B"), Cell.Decimal(15, 2, 5025L)),
      Vector(Cell.Int32(12), Cell.Int32(2), Cell.Utf8("C"), Cell.Decimal(15, 2, 8010L)),
    ),
  )

  private def partsuppSource: CountingSource = new CountingSource(
    Vector(
      ColumnField("ps_partkey", ColumnKind.Int32),
      ColumnField("ps_suppkey", ColumnKind.Int32),
      ColumnField("ps_supplycost", ColumnKind.Int32),
    ),
    Vector(
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(5)),
      Vector(Cell.Int32(1), Cell.Int32(11), Cell.Int32(9)),
      Vector(Cell.Int32(1), Cell.Int32(12), Cell.Int32(4)),
      Vector(Cell.Int32(2), Cell.Int32(10), Cell.Int32(1)),
    ),
  )

  private def nationSource: CountingSource = new CountingSource(
    Vector(
      ColumnField("n_nationkey", ColumnKind.Int32),
      ColumnField("n_regionkey", ColumnKind.Int32),
      ColumnField("n_name", ColumnKind.Utf8),
    ),
    Vector(
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Utf8("FRANCE")),
      Vector(Cell.Int32(2), Cell.Int32(20), Cell.Utf8("CHINA")),
    ),
  )

  private def regionSource: CountingSource = new CountingSource(
    Vector(
      ColumnField("r_regionkey", ColumnKind.Int32),
      ColumnField("r_name", ColumnKind.Utf8),
    ),
    Vector(
      Vector(Cell.Int32(10), Cell.Utf8("EUROPE")),
      Vector(Cell.Int32(20), Cell.Utf8("ASIA")),
    ),
  )

  private def q2Tables: Map[String, Dataset[Row]] = Map(
    "part" -> columns(
      WideInput.ints("p_partkey", Array(1, 2, 3)),
      WideInput.ints("p_size", Array(15, 15, 20)),
      WideInput.strings("p_type", Array("BRASS", "TIN", "BRASS")),
    ),
    "supplier" -> columns(
      WideInput.ints("s_suppkey", Array(10, 11, 12)),
      WideInput.ints("s_nationkey", Array(1, 1, 2)),
      WideInput.strings("s_name", Array("A", "B", "C")),
      WideInput.decimals("s_acctbal", 15, 2, Array(10050L, 5025L, 8010L)),
    ),
    "partsupp" -> columns(
      WideInput.ints("ps_partkey", Array(1, 1, 1, 2)),
      WideInput.ints("ps_suppkey", Array(10, 11, 12, 10)),
      WideInput.ints("ps_supplycost", Array(5, 9, 4, 1)),
    ),
    "nation" -> columns(
      WideInput.ints("n_nationkey", Array(1, 2)),
      WideInput.ints("n_regionkey", Array(10, 20)),
      WideInput.strings("n_name", Array("FRANCE", "CHINA")),
    ),
    "region" -> columns(
      WideInput.ints("r_regionkey", Array(10, 20)),
      WideInput.strings("r_name", Array("EUROPE", "ASIA")),
    ),
  )

  private def q20Tables(inside: Int, outside: Int): Map[String, Dataset[Row]] = Map(
    "supplier" -> columns(
      WideInput.ints("s_suppkey", Array(1, 2, 3)),
      WideInput.strings("s_name", Array("A", "B", "C")),
      WideInput.strings("s_address", Array("ADDR1", "ADDR2", "ADDR3")),
      WideInput.ints("s_nationkey", Array(1, 1, 2)),
    ),
    "nation" -> columns(
      WideInput.ints("n_nationkey", Array(1, 2)),
      WideInput.strings("n_name", Array("CANADA", "FRANCE")),
    ),
    "part" -> columns(
      WideInput.ints("p_partkey", Array(1, 2)),
      WideInput.strings("p_name", Array("forest", "brass")),
    ),
    "partsupp" -> columns(
      WideInput.ints("ps_partkey", Array(1, 1, 2)),
      WideInput.ints("ps_suppkey", Array(1, 2, 1)),
      WideInput.ints("ps_availqty", Array(100, 10, 100)),
    ),
    "lineitem" -> columns(
      WideInput.ints("l_partkey", Array(1, 1, 1, 2)),
      WideInput.ints("l_suppkey", Array(1, 1, 2, 1)),
      WideInput.decimals("l_quantity", 15, 2, Array(10000L, 10000L, 30000L, 1000L)),
      WideInput.dates("l_shipdate", Array(inside, outside, inside, inside)),
    ),
  )
