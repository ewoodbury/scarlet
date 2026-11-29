package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * TPC-H 19 sums three brand branches. The part equality sits in every arm of the OR, so the comma
 * join uses it and the arms stay the filter. A truck shipment stays out. The revenue is 57.
 */
class TestSqlQ19 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "query 19" should "sum the three delivered branches" in {
    value(sql) shouldBe 57L
  }

  "a split or" should "still refuse a comma join" in {
    val failed = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(split, tables)
    }
    failed.getMessage should include("Join")
  }

  private def value(text: String): Long =
    val columnar = once(text, columnar = true)
    val plain = once(text, columnar = false)
    columnar shouldBe plain
    columnar

  private def once(text: String, columnar: Boolean): Long =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(text, tables) match
      case SqlResult.Value(result, _) => result
      case SqlResult.Rows(_) => fail("expected a value")

  private def sql: String =
    """select sum(l_extendedprice * (1 - l_discount)) as revenue
      |from lineitem, part
      |where (
      |  p_partkey = l_partkey
      |  and p_brand = 'Brand#12'
      |  and p_container in ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
      |  and l_quantity >= 1 and l_quantity <= 1 + 10
      |  and p_size between 1 and 5
      |  and l_shipmode in ('AIR', 'AIR REG')
      |  and l_shipinstruct = 'DELIVER IN PERSON'
      |)
      |or (
      |  p_partkey = l_partkey
      |  and p_brand = 'Brand#23'
      |  and p_container in ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK')
      |  and l_quantity >= 10 and l_quantity <= 10 + 10
      |  and p_size between 1 and 10
      |  and l_shipmode in ('AIR', 'AIR REG')
      |  and l_shipinstruct = 'DELIVER IN PERSON'
      |)
      |or (
      |  p_partkey = l_partkey
      |  and p_brand = 'Brand#34'
      |  and p_container in ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG')
      |  and l_quantity >= 20 and l_quantity <= 20 + 10
      |  and p_size between 1 and 15
      |  and l_shipmode in ('AIR', 'AIR REG')
      |  and l_shipinstruct = 'DELIVER IN PERSON'
      |)""".stripMargin

  private def split: String =
    """select l_partkey
      |from lineitem, part
      |where (p_partkey = l_partkey and p_brand = 'Brand#12')
      |or (p_size = 1 and p_brand = 'Brand#23')""".stripMargin

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "part" -> columns(
        WideInput.ints("p_partkey", Array(1, 2, 3)),
        WideInput.strings("p_brand", Array("Brand#12", "Brand#23", "Brand#34")),
        WideInput.strings("p_container", Array("SM CASE", "MED BAG", "LG CASE")),
        WideInput.ints("p_size", Array(3, 8, 12)),
      ),
      "lineitem" -> columns(
        WideInput.ints("l_partkey", Array(1, 2, 3, 1)),
        WideInput.ints("l_quantity", Array(5, 12, 25, 5)),
        WideInput.ints("l_extendedprice", Array(40, 10, 7, 99)),
        WideInput.ints("l_discount", Array(0, 0, 0, 0)),
        WideInput.strings("l_shipmode", Array("AIR", "AIR", "AIR", "TRUCK")),
        WideInput.strings(
          "l_shipinstruct",
          Array(
            "DELIVER IN PERSON",
            "DELIVER IN PERSON",
            "DELIVER IN PERSON",
            "DELIVER IN PERSON",
          ),
        ),
      ),
    )

  private def columns(inputs: WideInput*): DistCollection[WideRow] =
    DistCollection.ofColumns(inputs.toVector, 1)
