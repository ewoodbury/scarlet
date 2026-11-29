package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * TPC-H 3 groups by the lineitem order key after the comma join drops that right key. Revenue sits
 * between the order key and the order date. Building orders before the cutoff, shipped after it.
 */
class TestSqlQ3 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "query 3" should "rank building orders by revenue" in {
    val columnar = cells(columnar = true)
    val plain = cells(columnar = false)
    columnar shouldBe plain
    columnar shouldBe List(
      Vector(Cell.Int32(10), Cell.Int64(40L), Cell.Int32(dayOf("1995-03-01")), Cell.Int32(0)),
      Vector(Cell.Int32(13), Cell.Int64(15L), Cell.Int32(dayOf("1995-02-01")), Cell.Int32(1)),
    )
  }

  private def cells(columnar: Boolean): List[Vector[Cell]] =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Rows(result) => result.collect().toList.map(_.cells)
      case SqlResult.Value(_, _) => fail("expected rows")

  private def sql: String =
    """select l_orderkey,
      |sum(l_extendedprice * (1 - l_discount)) as revenue,
      |o_orderdate, o_shippriority
      |from customer, orders, lineitem
      |where c_mktsegment = 'BUILDING'
      |and c_custkey = o_custkey
      |and l_orderkey = o_orderkey
      |and o_orderdate < date '1995-03-15'
      |and l_shipdate > date '1995-03-15'
      |group by l_orderkey, o_orderdate, o_shippriority
      |order by revenue desc, o_orderdate
      |limit 10""".stripMargin

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "customer" -> columns(
        WideInput.ints("c_custkey", Array(1, 2)),
        WideInput.strings("c_mktsegment", Array("BUILDING", "AUTOMOBILE")),
      ),
      "orders" -> columns(
        WideInput.ints("o_orderkey", Array(10, 11, 12, 13)),
        WideInput.ints("o_custkey", Array(1, 1, 2, 1)),
        WideInput.ints(
          "o_orderdate",
          Array(
            dayOf("1995-03-01"),
            dayOf("1995-03-20"),
            dayOf("1995-03-01"),
            dayOf("1995-02-01"),
          ),
        ),
        WideInput.ints("o_shippriority", Array(0, 0, 0, 1)),
      ),
      "lineitem" -> columns(
        WideInput.ints("l_orderkey", Array(10, 10, 11, 12, 13, 13)),
        WideInput.ints(
          "l_shipdate",
          Array(
            dayOf("1995-03-20"),
            dayOf("1995-03-10"),
            dayOf("1995-04-01"),
            dayOf("1995-04-01"),
            dayOf("1995-04-01"),
            dayOf("1995-04-02"),
          ),
        ),
        WideInput.ints("l_extendedprice", Array(40, 99, 50, 7, 10, 5)),
        WideInput.ints("l_discount", Array(0, 0, 0, 0, 0, 0)),
      ),
    )

  private def dayOf(text: String): Int = DateRule.parseDay(text) match
    case Some(day) => day
    case None => fail(s"$text is not a date")

  private def columns(inputs: WideInput*): DistCollection[WideRow] =
    DistCollection.ofColumns(inputs.toVector, 1)
