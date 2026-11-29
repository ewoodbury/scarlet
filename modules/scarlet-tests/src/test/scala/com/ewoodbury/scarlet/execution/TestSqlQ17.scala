package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * TPC-H 17. Yearly average is the small-quantity price divided by 7. The cutoff is 0.2 times the
 * average quantity of that part. A large line of the same part, and another brand, stay out.
 */
class TestSqlQ17 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "query 17" should "divide the small brand price by seven" in {
    val (columnar, plain, shape) = both(sql, tables)
    val expected = List(Vector(Cell.Decimal(18, 4, 100000L)))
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
    """select sum(l_extendedprice) / 7.0 as avg_yearly
      |from lineitem, part
      |where p_partkey = l_partkey
      |and p_brand = 'Brand#23'
      |and p_container = 'MED BOX'
      |and l_quantity < (
      |  select 0.2 * avg(l_quantity)
      |  from lineitem
      |  where l_partkey = p_partkey)""".stripMargin

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "part" -> columns(
        WideInput.ints("p_partkey", Array(1, 2)),
        WideInput.strings("p_brand", Array("Brand#23", "Brand#12")),
        WideInput.strings("p_container", Array("MED BOX", "SM BOX")),
      ),
      "lineitem" -> columns(
        WideInput.ints("l_partkey", Array(1, 1, 2)),
        WideInput.decimals("l_quantity", 15, 2, Array(100L, 10000L, 1000000L)),
        WideInput.decimals("l_extendedprice", 15, 2, Array(7000L, 8000L, 99900L)),
      ),
    )

  private def columns(inputs: WideInput*): DistCollection[WideRow] =
    DistCollection.ofColumns(inputs.toVector, 1)
