package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * TPC-H 15, with the view written out twice. The quarter is three months from the first of
 * January. Supplier 10's revenue is 50, which is the maximum. April and the previous December stay
 * out.
 */
class TestSqlQ15 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "query 15" should "keep the supplier with the greatest quarter revenue" in {
    val columnar = cells(columnar = true)
    val plain = cells(columnar = false)
    columnar shouldBe plain
    columnar shouldBe List(
      Vector(
        Cell.Int32(10),
        Cell.Utf8("A"),
        Cell.Utf8("ADDR"),
        Cell.Utf8("PHONE"),
        Cell.Int64(50L),
      ),
    )
  }

  private def cells(columnar: Boolean): List[Vector[Cell]] =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Rows(result) => result.collect().toList.map(_.cells)
      case SqlResult.Value(_, _) => fail("expected rows")

  private def sql: String =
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
      |order by s_suppkey""".stripMargin

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "supplier" -> columns(
        WideInput.ints("s_suppkey", Array(10, 11, 12)),
        WideInput.strings("s_name", Array("A", "B", "C")),
        WideInput.strings("s_address", Array("ADDR", "ADDR2", "ADDR3")),
        WideInput.strings("s_phone", Array("PHONE", "PHONE2", "PHONE3")),
      ),
      "lineitem" -> columns(
        WideInput.ints("l_suppkey", Array(10, 10, 11, 10, 12)),
        WideInput.ints(
          "l_shipdate",
          Array(
            dayOf("1996-01-15"),
            dayOf("1996-02-01"),
            dayOf("1996-01-20"),
            dayOf("1996-04-01"),
            dayOf("1995-12-01"),
          ),
        ),
        WideInput.ints("l_extendedprice", Array(40, 10, 20, 99, 80)),
        WideInput.ints("l_discount", Array(0, 0, 0, 0, 0)),
      ),
    )

  private def dayOf(text: String): Int = DateRule.parseDay(text) match
    case Some(day) => day
    case None => fail(s"$text is not a date")

  private def columns(inputs: WideInput*): DistCollection[WideRow] =
    DistCollection.ofColumns(inputs.toVector, 1)
