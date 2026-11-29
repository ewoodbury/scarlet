package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * TPC-H 9 joins supplier before lineitem. The green part's profit is price minus cost times
 * quantity, grouped by nation and year, with the later year first.
 */
class TestSqlQ9 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "query 9" should "profit the green part by nation and year" in {
    val columnar = cells(columnar = true)
    val plain = cells(columnar = false)
    columnar shouldBe plain
    columnar shouldBe List(
      Vector(Cell.Utf8("BRAZIL"), Cell.Int32(1995), Cell.Int64(4L)),
      Vector(Cell.Utf8("BRAZIL"), Cell.Int32(1994), Cell.Int64(7L)),
    )
  }

  private def cells(columnar: Boolean): List[Vector[Cell]] =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Rows(result) => result.collect().toList.map(_.cells)
      case SqlResult.Value(_, _) => fail("expected rows")

  private def sql: String =
    """select nation, o_year, sum(amount) as sum_profit
      |from (
      |  select n_name as nation,
      |  extract(year from o_orderdate) as o_year,
      |  l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity as amount
      |  from part, supplier, lineitem, partsupp, orders, nation
      |  where s_suppkey = l_suppkey
      |  and ps_suppkey = l_suppkey
      |  and ps_partkey = l_partkey
      |  and p_partkey = l_partkey
      |  and o_orderkey = l_orderkey
      |  and s_nationkey = n_nationkey
      |  and p_name like '%green%'
      |) as profit
      |group by nation, o_year
      |order by nation, o_year desc""".stripMargin

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "part" -> columns(
        WideInput.ints("p_partkey", Array(1, 2)),
        WideInput.strings("p_name", Array("green widget", "red box")),
      ),
      "supplier" -> columns(
        WideInput.ints("s_suppkey", Array(10)),
        WideInput.ints("s_nationkey", Array(1)),
      ),
      "lineitem" -> columns(
        WideInput.ints("l_orderkey", Array(1, 2, 1)),
        WideInput.ints("l_partkey", Array(1, 1, 2)),
        WideInput.ints("l_suppkey", Array(10, 10, 10)),
        WideInput.ints("l_extendedprice", Array(10, 10, 50)),
        WideInput.ints("l_discount", Array(0, 0, 0)),
        WideInput.ints("l_quantity", Array(2, 1, 4)),
      ),
      "partsupp" -> columns(
        WideInput.ints("ps_partkey", Array(1, 2)),
        WideInput.ints("ps_suppkey", Array(10, 10)),
        WideInput.ints("ps_supplycost", Array(3, 1)),
      ),
      "orders" -> columns(
        WideInput.ints("o_orderkey", Array(1, 2)),
        WideInput.ints("o_orderdate", Array(dayOf("1995-06-01"), dayOf("1994-03-01"))),
      ),
      "nation" -> columns(
        WideInput.ints("n_nationkey", Array(1)),
        WideInput.strings("n_name", Array("BRAZIL")),
      ),
    )

  private def dayOf(text: String): Int = DateRule.parseDay(text) match
    case Some(day) => day
    case None => fail(s"$text is not a date")

  private def columns(inputs: WideInput*): DistCollection[WideRow] =
    DistCollection.ofColumns(inputs.toVector, 1)
