package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.execution.SqlFixtures.columns
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * TPC-H 19 sums three brand branches. The part equality sits in every arm of the OR, so the comma
 * join uses it and the arms stay the filter. A truck shipment stays out. The revenue is 57.
 */
class TestSqlQ19 extends AnyFlatSpec with Matchers with TpchQuerySuite:

  "query 19" should "sum the three delivered branches" in {
    value(sql) shouldBe 57L
  }

  "a split or" should "still refuse a comma join" in {
    val failed = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(split, tables)
    }
    failed.getMessage should include("JOIN")
  }

  "a Q19-shaped disjunction" should "match the row path with null decimals and strings" in {
    val query =
      """select sum(l_partkey) as total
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
    val present = Array(true, true, true, true, true, true)
    val nullTables = Map(
      "part" -> columns(
        WideInput.ints("p_partkey", Array(1, 2, 3, 4)),
        WideInput.nullableStrings(
          "p_brand",
          Array("Brand#12", "Brand#23", "Brand#34", "Brand#12"),
          Array(true, true, true, false),
        ),
        WideInput.nullableStrings(
          "p_container",
          Array("SM CASE", "MED BAG", "LG CASE", "SM BOX"),
          Array(true, true, true, false),
        ),
        WideInput.nullableInts("p_size", Array(3, 8, 12, 3), Array(true, true, true, false)),
      ),
      "lineitem" -> columns(
        WideInput.ints("l_partkey", Array(1, 2, 3, 1, 1, 2)),
        WideInput.nullableDecimals(
          "l_quantity",
          15,
          2,
          Array(500L, 1200L, 2500L, 500L, 500L, 0L),
          Array(true, true, true, true, true, false),
        ),
        WideInput.nullableInts(
          "l_extendedprice",
          Array(40, 10, 7, 99, 40, 10),
          Array(true, true, true, true, true, true),
        ),
        WideInput.nullableInts("l_discount", Array(0, 0, 0, 0, 0, 0), present),
        WideInput.nullableStrings(
          "l_shipmode",
          Array("AIR", "AIR", "AIR", "TRUCK", "", "AIR"),
          Array(true, true, true, true, false, true),
        ),
        WideInput.nullableStrings(
          "l_shipinstruct",
          Array(
            "DELIVER IN PERSON",
            "DELIVER IN PERSON",
            "DELIVER IN PERSON",
            "DELIVER IN PERSON",
            "DELIVER IN PERSON",
            "",
          ),
          Array(true, true, true, true, true, false),
        ),
      ),
    )
    def run(columnar: Boolean): Long =
      EngineConfig.set(base.copy(columnarExecution = columnar))
      Sql.run(query, nullTables) match
        case QueryResult.Value(Some(result), _) => result
        case QueryResult.Value(None, _) => fail("expected a value")
        case QueryResult.Rows(_) => fail("expected a value")
    val columnar = run(true)
    val row = run(false)
    columnar shouldBe row
    columnar shouldBe 6L
  }

  private def value(text: String): Long =
    val columnar = once(text, columnar = true)
    val plain = once(text, columnar = false)
    columnar shouldBe plain
    columnar

  private def once(text: String, columnar: Boolean): Long =
    EngineConfig.set(base.copy(columnarExecution = columnar))
    Sql.run(text, tables) match
      case QueryResult.Value(Some(result), _) => result
      case QueryResult.Value(None, _) => fail("expected a value")
      case QueryResult.Rows(_) => fail("expected a value")

  protected def sql: String =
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

  protected def tables: Map[String, Dataset[Row]] =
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
