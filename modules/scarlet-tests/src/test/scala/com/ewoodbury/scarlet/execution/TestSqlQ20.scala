package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * TPC-H 20. A Canadian supplier of a forest part whose available quantity exceeds half the year's
 * shipments. The half is per part and supplier. France, brass, a short stock, and a 1995 shipment
 * stay out.
 */
class TestSqlQ20 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "query 20" should "list the Canadian forest suppliers" in {
    val (columnar, plain, shape) = both(sql, tables)
    val expected = List(
      Vector(Cell.Utf8("A"), Cell.Utf8("ADDR1")),
      Vector(Cell.Utf8("B"), Cell.Utf8("ADDR2")),
    )
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe expected
    shape should not be "none"
  }

  private def both(
      statement: String,
      input: Map[String, DistCollection[WideRow]],
  ): (List[WideRow], List[WideRow], String) =
    def read(columnar: Boolean): (List[WideRow], String) =
      ScarletConf.set(base.copy(columnarExecution = columnar))
      Sql.run(statement, input) match
        case SqlResult.Rows(rows) =>
          val lowered = ColumnarPlanner.lower(rows.plan).map(_.shape).getOrElse("none")
          (rows.collect().toList, lowered)
        case SqlResult.Value(_, _) => fail("expected rows")
    val columnar = read(true)
    val plain = read(false)
    (columnar._1, plain._1, columnar._2)

  private def sql: String =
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
      |    and l_shipdate < date '1994-01-01' + interval '1' year))
      |and s_nationkey = n_nationkey
      |and n_name = 'CANADA'
      |order by s_name""".stripMargin

  private def tables: Map[String, DistCollection[WideRow]] =
    val inside = dayOf("1994-06-01")
    val outside = dayOf("1995-01-01")
    Map(
      "nation" -> columns(
        WideInput.ints("n_nationkey", Array(1, 2)),
        WideInput.strings("n_name", Array("CANADA", "FRANCE")),
      ),
      "supplier" -> columns(
        WideInput.ints("s_suppkey", Array(1, 2, 3, 4, 5)),
        WideInput.strings("s_name", Array("A", "B", "C", "D", "E")),
        WideInput.strings("s_address", Array("ADDR1", "ADDR2", "ADDR3", "ADDR4", "ADDR5")),
        WideInput.ints("s_nationkey", Array(1, 1, 2, 1, 1)),
      ),
      "part" -> columns(
        WideInput.ints("p_partkey", Array(1, 2)),
        WideInput.strings("p_name", Array("forest", "brass")),
      ),
      "partsupp" -> columns(
        WideInput.ints("ps_partkey", Array(1, 1, 1, 2, 1)),
        WideInput.ints("ps_suppkey", Array(1, 2, 3, 4, 5)),
        WideInput.ints("ps_availqty", Array(100, 1000, 100, 100, 1)),
      ),
      "lineitem" -> columns(
        WideInput.ints("l_partkey", Array(1, 1, 1, 1, 2, 1)),
        WideInput.ints("l_suppkey", Array(1, 1, 2, 3, 4, 5)),
        WideInput.decimals(
          "l_quantity",
          15,
          2,
          Array(1000L, 100000L, 30000L, 1000L, 1000L, 1000L),
        ),
        WideInput.ints("l_shipdate", Array(inside, outside, inside, inside, inside, inside)),
      ),
    )

  private def columns(inputs: WideInput*): DistCollection[WideRow] =
    DistCollection.ofColumns(inputs.toVector, 1)

  private def dayOf(text: String): Int = DateRule.parseDay(text) match
    case Some(day) => day
    case None => fail(s"$text is not a date")
