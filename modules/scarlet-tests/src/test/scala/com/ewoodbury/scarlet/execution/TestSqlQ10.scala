package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * TPC-H 10 returns the revenue of returned parts in one quarter. The sum sits between group keys.
 */
class TestSqlQ10 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "query 10" should "rank returned revenue inside the quarter" in {
    val columnar = cells(columnar = true)
    val plain = cells(columnar = false)
    columnar shouldBe plain
    columnar shouldBe List(
      Vector(
        Cell.Int32(1),
        Cell.Utf8("ANN"),
        Cell.Int64(40L),
        Cell.Int32(100),
        Cell.Utf8("FRANCE"),
        Cell.Utf8("A"),
        Cell.Utf8("P1"),
        Cell.Utf8("C1"),
      ),
      Vector(
        Cell.Int32(2),
        Cell.Utf8("BOB"),
        Cell.Int64(7L),
        Cell.Int32(50),
        Cell.Utf8("FRANCE"),
        Cell.Utf8("B"),
        Cell.Utf8("P2"),
        Cell.Utf8("C2"),
      ),
    )
  }

  private def cells(columnar: Boolean): List[Vector[Cell]] =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Rows(result) => result.collect().toList.map(_.cells)
      case SqlResult.Value(_, _) => fail("expected rows")

  private def sql: String =
    """select c_custkey, c_name,
      |sum(l_extendedprice * (1 - l_discount)) as revenue,
      |c_acctbal, n_name, c_address, c_phone, c_comment
      |from customer, orders, lineitem, nation
      |where c_custkey = o_custkey
      |and l_orderkey = o_orderkey
      |and o_orderdate >= date '1993-10-01'
      |and o_orderdate < date '1994-01-01'
      |and l_returnflag = 'R'
      |and c_nationkey = n_nationkey
      |group by c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment
      |order by revenue desc
      |limit 20""".stripMargin

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "customer" -> columns(
        WideInput.ints("c_custkey", Array(1, 2)),
        WideInput.strings("c_name", Array("ANN", "BOB")),
        WideInput.ints("c_acctbal", Array(100, 50)),
        WideInput.strings("c_address", Array("A", "B")),
        WideInput.strings("c_phone", Array("P1", "P2")),
        WideInput.strings("c_comment", Array("C1", "C2")),
        WideInput.strings("c_mktsegment", Array("BUILDING", "AUTOMOBILE")),
        WideInput.ints("c_nationkey", Array(1, 1)),
      ),
      "orders" -> columns(
        WideInput.ints("o_orderkey", Array(10, 11, 12, 13)),
        WideInput.ints("o_custkey", Array(1, 1, 2, 1)),
        WideInput.ints(
          "o_orderdate",
          Array(
            dayOf("1993-10-15"),
            dayOf("1993-09-01"),
            dayOf("1993-12-01"),
            dayOf("1994-01-01"),
          ),
        ),
      ),
      "lineitem" -> columns(
        WideInput.ints("l_orderkey", Array(10, 10, 11, 12, 13)),
        WideInput.ints("l_extendedprice", Array(40, 10, 99, 7, 80)),
        WideInput.ints("l_discount", Array(0, 0, 0, 0, 0)),
        WideInput.strings("l_returnflag", Array("R", "N", "R", "R", "R")),
      ),
      "nation" -> columns(
        WideInput.ints("n_nationkey", Array(1)),
        WideInput.strings("n_name", Array("FRANCE")),
      ),
    )

  private def dayOf(text: String): Int = DateRule.parseDay(text) match
    case Some(day) => day
    case None => fail(s"$text is not a date")

  private def columns(inputs: WideInput*): DistCollection[WideRow] =
    DistCollection.ofColumns(inputs.toVector, 1)
