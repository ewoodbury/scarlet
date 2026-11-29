package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * TPC-H 6 revenue. Discount and price are scaled longs. The window is 1994, and the discount band
 * is 0.05 through 0.07. A quantity of 24 stays out.
 */
class TestSqlQ6 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "query 6" should "sum price times discount inside the band" in {
    val (columnar, plain, shape) = both(sql, tables)
    shape should not be "none"
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe List(Vector(Cell.Decimal(18, 4, 85000L)))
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
          if columnar then lowered should not be "none"
          (rows.collect().toList, lowered)
        case SqlResult.Value(_, _) => fail("expected rows")
    val columnar = read(true)
    val plain = read(false)
    (columnar._1, plain._1, columnar._2)

  private def sql: String =
    """select sum(l_extendedprice * l_discount) as revenue
      |from lineitem
      |where l_shipdate >= date '1994-01-01'
      |and l_shipdate < date '1994-01-01' + interval '1' year
      |and l_discount between 0.06 - 0.01 and 0.06 + 0.01
      |and l_quantity < 24""".stripMargin

  private def tables: Map[String, DistCollection[WideRow]] =
    val inside = dayOf("1994-06-01")
    val edge = dayOf("1995-01-01")
    Map(
      "lineitem" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("l_shipdate", Array(inside, inside, inside, edge)),
          WideInput.decimals("l_discount", 12, 2, Array(6L, 5L, 7L, 6L)),
          WideInput.decimals("l_quantity", 15, 2, Array(1000L, 2000L, 2400L, 1000L)),
          WideInput.decimals("l_extendedprice", 15, 2, Array(10000L, 5000L, 1000L, 1000L)),
        ),
        2,
      ),
    )

  private def dayOf(text: String): Int = DateRule.parseDay(text) match
    case Some(day) => day
    case None => fail(s"$text is not a date")
