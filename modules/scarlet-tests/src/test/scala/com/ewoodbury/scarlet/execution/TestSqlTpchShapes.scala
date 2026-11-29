package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * Official TPC-H shapes on a few generated rows.
 *
 * Query 4 is an exists of one late line. Query 5 joins in written order across a year. Query 7
 * names nation twice. Query 18 keeps orders whose quantity sum exceeds 300.
 */
class TestSqlTpchShapes extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = ScarletConf.get
  private val base = original.copy(
    columnarExecution = true,
    columnarBatchSize = 4,
    threadPoolSize = 2,
    defaultShufflePartitions = 2,
    spillEnabled = false,
  )

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(base)

  override def afterEach(): Unit =
    ScarletConf.set(original)
    ()

  "query 4" should "count orders that have a late line" in {
    run(query4, tables4) shouldBe List(
      Vector(Cell.Utf8("1-URGENT"), Cell.Int64(2L)),
      Vector(Cell.Utf8("2-HIGH"), Cell.Int64(1L)),
    )
  }

  "query 5" should "sum Asian revenue inside the year" in {
    run(query5, tables5) shouldBe List(
      Vector(Cell.Utf8("FRANCE"), Cell.Int64(20L)),
      Vector(Cell.Utf8("INDIA"), Cell.Int64(10L)),
    )
  }

  "query 7" should "sum volume between the two nations" in {
    run(query7, tables7) shouldBe List(
      Vector(Cell.Utf8("FRANCE"), Cell.Utf8("GERMANY"), Cell.Int32(1995), Cell.Int64(10L)),
      Vector(Cell.Utf8("GERMANY"), Cell.Utf8("FRANCE"), Cell.Int32(1995), Cell.Int64(4L)),
    )
  }

  "query 18" should "keep the order whose quantity exceeds 300" in {
    run(query18, tables18) shouldBe List(
      Vector(
        Cell.Utf8("ANN"),
        Cell.Int32(1),
        Cell.Int32(10),
        Cell.Int32(dayOf("1996-01-01")),
        Cell.Int32(50),
        Cell.Int64(350L),
      ),
    )
  }

  private def run(sql: String, tables: Map[String, DistCollection[WideRow]]): List[Vector[Cell]] =
    val columnar = cells(sql, tables, columnar = true)
    val plain = cells(sql, tables, columnar = false)
    columnar shouldBe plain
    columnar

  private def cells(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
      columnar: Boolean,
  ): List[Vector[Cell]] =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Rows(result) => result.collect().toList.map(_.cells)
      case SqlResult.Value(_, _) => fail(s"expected rows: $sql")

  private def dayOf(text: String): Int = DateRule.parseDay(text) match
    case Some(day) => day
    case None => fail(s"$text is not a date")

  private def query4: String =
    """select o_orderpriority, count(*) as order_count
      |from orders
      |where o_orderdate >= date '1993-07-01'
      |and o_orderdate < date '1993-07-01' + interval '3' month
      |and exists (
      |  select * from lineitem
      |  where l_orderkey = o_orderkey
      |  and l_commitdate < l_receiptdate
      |)
      |group by o_orderpriority
      |order by o_orderpriority""".stripMargin

  private def tables4: Map[String, DistCollection[WideRow]] =
    val july = dayOf("1993-07-01")
    val august = dayOf("1993-08-01")
    val september = dayOf("1993-09-30")
    val october = dayOf("1993-10-01")
    Map(
      "orders" -> columns(
        WideInput.ints("o_orderkey", Array(2, 1, 5, 3, 4)),
        WideInput.strings(
          "o_orderpriority",
          Array("2-HIGH", "1-URGENT", "2-HIGH", "1-URGENT", "1-URGENT"),
        ),
        WideInput.ints("o_orderdate", Array(july, july, august, september, october)),
      ),
      "lineitem" -> columns(
        WideInput.ints("l_orderkey", Array(2, 1, 5, 3, 4)),
        WideInput.ints("l_commitdate", Array(5, 1, 1, 1, 1)),
        WideInput.ints("l_receiptdate", Array(4, 2, 3, 3, 2)),
      ),
    )

  private def query5: String =
    """select n_name, sum(l_extendedprice * (1 - l_discount)) as revenue
      |from customer, orders, lineitem, supplier, nation, region
      |where c_custkey = o_custkey
      |and l_orderkey = o_orderkey
      |and l_suppkey = s_suppkey
      |and c_nationkey = s_nationkey
      |and s_nationkey = n_nationkey
      |and n_regionkey = r_regionkey
      |and r_name = 'ASIA'
      |and o_orderdate >= date '1994-01-01'
      |and o_orderdate < date '1994-01-01' + interval '1' year
      |group by n_name
      |order by revenue desc""".stripMargin

  private def tables5: Map[String, DistCollection[WideRow]] =
    Map(
      "customer" -> columns(
        WideInput.ints("c_custkey", Array(1, 2)),
        WideInput.ints("c_nationkey", Array(10, 20)),
      ),
      "orders" -> columns(
        WideInput.ints("o_orderkey", Array(1, 2, 3)),
        WideInput.ints("o_custkey", Array(1, 2, 1)),
        WideInput.ints(
          "o_orderdate",
          Array(dayOf("1994-01-01"), dayOf("1994-06-01"), dayOf("1995-01-01")),
        ),
      ),
      "lineitem" -> columns(
        WideInput.ints("l_orderkey", Array(1, 2, 3)),
        WideInput.ints("l_suppkey", Array(100, 200, 100)),
        WideInput.ints("l_extendedprice", Array(10, 20, 99)),
        WideInput.ints("l_discount", Array(0, 0, 0)),
      ),
      "supplier" -> columns(
        WideInput.ints("s_suppkey", Array(100, 200)),
        WideInput.ints("s_nationkey", Array(10, 20)),
      ),
      "nation" -> columns(
        WideInput.ints("n_nationkey", Array(10, 20)),
        WideInput.ints("n_regionkey", Array(1, 1)),
        WideInput.strings("n_name", Array("INDIA", "FRANCE")),
      ),
      "region" -> columns(
        WideInput.ints("r_regionkey", Array(1, 2)),
        WideInput.strings("r_name", Array("ASIA", "EUROPE")),
      ),
    )

  private def query7: String =
    """select supp_nation, cust_nation, l_year, sum(volume) as revenue
      |from (
      |  select n1.n_name as supp_nation, n2.n_name as cust_nation,
      |  extract(year from l_shipdate) as l_year,
      |  l_extendedprice * (1 - l_discount) as volume
      |  from supplier, lineitem, orders, customer, nation n1, nation n2
      |  where s_suppkey = l_suppkey
      |  and o_orderkey = l_orderkey
      |  and c_custkey = o_custkey
      |  and s_nationkey = n1.n_nationkey
      |  and c_nationkey = n2.n_nationkey
      |  and (
      |    (n1.n_name = 'FRANCE' and n2.n_name = 'GERMANY')
      |    or (n1.n_name = 'GERMANY' and n2.n_name = 'FRANCE')
      |  )
      |  and l_shipdate between date '1995-01-01' and date '1996-12-31'
      |) as shipping
      |group by supp_nation, cust_nation, l_year
      |order by supp_nation, cust_nation, l_year""".stripMargin

  private def tables7: Map[String, DistCollection[WideRow]] =
    Map(
      "supplier" -> columns(
        WideInput.ints("s_suppkey", Array(10, 20)),
        WideInput.ints("s_nationkey", Array(1, 2)),
      ),
      "lineitem" -> columns(
        WideInput.ints("l_orderkey", Array(1, 2, 1)),
        WideInput.ints("l_suppkey", Array(10, 20, 10)),
        WideInput.ints(
          "l_shipdate",
          Array(dayOf("1995-06-01"), dayOf("1995-06-01"), dayOf("1994-01-01")),
        ),
        WideInput.ints("l_extendedprice", Array(10, 4, 99)),
        WideInput.ints("l_discount", Array(0, 0, 0)),
      ),
      "orders" -> columns(
        WideInput.ints("o_orderkey", Array(1, 2)),
        WideInput.ints("o_custkey", Array(100, 200)),
      ),
      "customer" -> columns(
        WideInput.ints("c_custkey", Array(100, 200)),
        WideInput.ints("c_nationkey", Array(2, 1)),
      ),
      "nation" -> columns(
        WideInput.ints("n_nationkey", Array(1, 2)),
        WideInput.strings("n_name", Array("FRANCE", "GERMANY")),
      ),
    )

  private def query18: String =
    """select c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice,
      |sum(l_quantity) as qty
      |from customer, orders, lineitem
      |where c_custkey = o_custkey
      |and o_orderkey = l_orderkey
      |and o_orderkey in (
      |  select l_orderkey from lineitem
      |  group by l_orderkey
      |  having sum(l_quantity) > 300
      |)
      |group by c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice
      |order by o_totalprice desc, o_orderdate""".stripMargin

  private def tables18: Map[String, DistCollection[WideRow]] =
    Map(
      "customer" -> columns(
        WideInput.ints("c_custkey", Array(1)),
        WideInput.strings("c_name", Array("ANN")),
      ),
      "orders" -> columns(
        WideInput.ints("o_orderkey", Array(10, 11)),
        WideInput.ints("o_custkey", Array(1, 1)),
        WideInput.ints("o_orderdate", Array(dayOf("1996-01-01"), dayOf("1996-02-01"))),
        WideInput.ints("o_totalprice", Array(50, 80)),
      ),
      "lineitem" -> columns(
        WideInput.ints("l_orderkey", Array(10, 10, 11)),
        WideInput.ints("l_quantity", Array(200, 150, 10)),
      ),
    )

  private def columns(inputs: WideInput*): DistCollection[WideRow] =
    DistCollection.ofColumns(inputs.toVector, 1)
