package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * TPC-H 8 market share. Supplier waits behind lineitem. America keeps Brazil 10 of 40 in 1995, and
 * the only 1996 row. Asia, brass, and 1994 stay out.
 */
class TestSqlQ8 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "query 8" should "divide Brazil volume by the year" in {
    val columnar = cells(columnar = true)
    val plain = cells(columnar = false)
    columnar shouldBe plain
    columnar shouldBe List(
      Vector(Cell.Int32(1995), Cell.Float64(0.25)),
      Vector(Cell.Int32(1996), Cell.Float64(1.0)),
    )
  }

  private def cells(columnar: Boolean): List[Vector[Cell]] =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Rows(result) => result.collect().toList.map(_.cells)
      case SqlResult.Value(_, _) => fail("expected rows")

  private def sql: String =
    """select o_year,
      |sum(case when nation = 'BRAZIL' then volume else 0 end) / sum(volume) as mkt_share
      |from (
      |  select extract(year from o_orderdate) as o_year,
      |  l_extendedprice * (1 - l_discount) as volume,
      |  n2.n_name as nation
      |  from part, supplier, lineitem, orders, customer, nation n1, nation n2, region
      |  where p_partkey = l_partkey
      |  and s_suppkey = l_suppkey
      |  and l_orderkey = o_orderkey
      |  and o_custkey = c_custkey
      |  and c_nationkey = n1.n_nationkey
      |  and n1.n_regionkey = r_regionkey
      |  and r_name = 'AMERICA'
      |  and s_nationkey = n2.n_nationkey
      |  and o_orderdate between date '1995-01-01' and date '1996-12-31'
      |  and p_type = 'ECONOMY ANODIZED STEEL'
      |) as all_nations
      |group by o_year
      |order by o_year""".stripMargin

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "part" -> columns(
        WideInput.ints("p_partkey", Array(1, 2)),
        WideInput.strings("p_type", Array("ECONOMY ANODIZED STEEL", "BRASS")),
      ),
      "supplier" -> columns(
        WideInput.ints("s_suppkey", Array(10, 20)),
        WideInput.ints("s_nationkey", Array(2, 3)),
      ),
      "lineitem" -> columns(
        WideInput.ints("l_orderkey", Array(1, 2, 3, 4, 5, 6)),
        WideInput.ints("l_partkey", Array(1, 1, 2, 1, 1, 1)),
        WideInput.ints("l_suppkey", Array(10, 20, 10, 10, 10, 10)),
        WideInput.ints("l_extendedprice", Array(10, 30, 99, 8, 100, 50)),
        WideInput.ints("l_discount", Array(0, 0, 0, 0, 0, 0)),
      ),
      "orders" -> columns(
        WideInput.ints("o_orderkey", Array(1, 2, 3, 4, 5, 6)),
        WideInput.ints("o_custkey", Array(100, 200, 100, 100, 100, 300)),
        WideInput.ints(
          "o_orderdate",
          Array(
            dayOf("1995-06-01"),
            dayOf("1995-06-01"),
            dayOf("1995-06-01"),
            dayOf("1996-03-01"),
            dayOf("1994-06-01"),
            dayOf("1995-06-01"),
          ),
        ),
      ),
      "customer" -> columns(
        WideInput.ints("c_custkey", Array(100, 200, 300)),
        WideInput.ints("c_nationkey", Array(1, 1, 4)),
      ),
      "nation" -> columns(
        WideInput.ints("n_nationkey", Array(1, 2, 3, 4)),
        WideInput.ints("n_regionkey", Array(10, 20, 20, 20)),
        WideInput.strings("n_name", Array("CANADA", "BRAZIL", "FRANCE", "CHINA")),
      ),
      "region" -> columns(
        WideInput.ints("r_regionkey", Array(10, 20)),
        WideInput.strings("r_name", Array("AMERICA", "ASIA")),
      ),
    )

  private def dayOf(text: String): Int = DateRule.parseDay(text) match
    case Some(day) => day
    case None => fail(s"$text is not a date")

  private def columns(inputs: WideInput*): DistCollection[WideRow] =
    DistCollection.ofColumns(inputs.toVector, 1)
