package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * TPC-H 1 pricing summary. Discount is zero on the kept rows, so the price sums match. The ship
 * past the 90-day cutoff stays out.
 */
class TestSqlQ1 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "query 1" should "summarize price inside the ship window" in {
    val columnar = cells(columnar = true)
    val plain = cells(columnar = false)
    columnar shouldBe plain
    columnar shouldBe List(
      Vector(
        Cell.Utf8("A"),
        Cell.Utf8("F"),
        Cell.Int64(8L),
        Cell.Int64(40L),
        Cell.Int64(40L),
        Cell.Int64(50L),
        Cell.Float64(4.0),
        Cell.Float64(20.0),
        Cell.Float64(0.0),
        Cell.Int64(2L),
      ),
      Vector(
        Cell.Utf8("R"),
        Cell.Utf8("O"),
        Cell.Int64(1L),
        Cell.Int64(4L),
        Cell.Int64(4L),
        Cell.Int64(8L),
        Cell.Float64(1.0),
        Cell.Float64(4.0),
        Cell.Float64(0.0),
        Cell.Int64(1L),
      ),
    )
  }

  private def cells(columnar: Boolean): List[Vector[Cell]] =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Rows(result) => result.collect().toList.map(_.cells)
      case SqlResult.Value(_, _) => fail("expected rows")

  private def sql: String =
    """select l_returnflag, l_linestatus,
      |sum(l_quantity) as sum_qty,
      |sum(l_extendedprice) as sum_base_price,
      |sum(l_extendedprice * (1 - l_discount)) as sum_disc_price,
      |sum(l_extendedprice * (1 - l_discount) * (1 + l_tax)) as sum_charge,
      |avg(l_quantity) as avg_qty,
      |avg(l_extendedprice) as avg_price,
      |avg(l_discount) as avg_disc,
      |count(*) as count_order
      |from lineitem
      |where l_shipdate <= date '1998-12-01' - interval '90' day
      |group by l_returnflag, l_linestatus
      |order by l_returnflag, l_linestatus""".stripMargin

  private def tables: Map[String, DistCollection[WideRow]] =
    val cutoff = DateRule.minusDays(dayOf("1998-12-01"), 90)
    Map(
      "lineitem" -> columns(
        WideInput.strings("l_returnflag", Array("A", "A", "R", "A")),
        WideInput.strings("l_linestatus", Array("F", "F", "O", "F")),
        WideInput.ints("l_quantity", Array(3, 5, 1, 9)),
        WideInput.longs("l_extendedprice", Array(10L, 30L, 4L, 100L)),
        WideInput.longs("l_discount", Array(0L, 0L, 0L, 5L)),
        WideInput.longs("l_tax", Array(1L, 0L, 1L, 9L)),
        WideInput.ints("l_shipdate", Array(cutoff, cutoff - 1, cutoff, cutoff + 1)),
      ),
    )

  private def dayOf(text: String): Int = DateRule.parseDay(text) match
    case Some(day) => day
    case None => fail(s"$text is not a date")

  private def columns(inputs: WideInput*): DistCollection[WideRow] =
    DistCollection.ofColumns(inputs.toVector, 1)
