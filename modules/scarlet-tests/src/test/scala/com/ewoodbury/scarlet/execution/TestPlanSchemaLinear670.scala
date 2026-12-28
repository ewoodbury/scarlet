package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideFields, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Binding a projection of many computed columns derives each plan node's schema a bounded number
 * of times, not once per earlier step (assignment 670, ClickBench Q29).
 */
class TestPlanSchemaLinear670 extends AnyFlatSpec with Matchers with SqlBatch:

  private def hits: Map[String, Dataset[Row]] =
    table(1)(WideInput.ints("w", Array(1, 2, 3, 4)))

  private def derivedFor(count: Int): Long =
    val sums = (0 until count).map(n => s"sum(w + $n)").mkString(", ")
    val sql = s"select $sums from t"
    EngineConfig.set(base.copy(columnarExecution = true))
    val before = WideFields.derivedSchemasForTest
    Sql.run(sql, hits) match
      case QueryResult.Rows(result) =>
        result.collect().headOption.map(_.cells.size) shouldBe Some(count)
      case QueryResult.Value(_, _) => fail("expected rows")
    WideFields.derivedSchemasForTest - before

  "binding 90 computed columns" should "derive schemas linearly" in {
    val small = derivedFor(20)
    val large = derivedFor(90)
    info(s"derived schemas: 20 columns -> $small, 90 columns -> $large")
    large should be < (small * 6 + 40)
    large should be < 90L * 12
  }

  "explaining TPC-H Q19" should "derive a bounded number of schemas" in {
    val tables = Map(
      "part" -> SqlFixtures.columns(
        WideInput.ints("p_partkey", Array(1, 2, 3)),
        WideInput.strings("p_brand", Array("Brand#12", "Brand#23", "Brand#34")),
        WideInput.strings("p_container", Array("SM CASE", "MED BAG", "LG CASE")),
        WideInput.ints("p_size", Array(3, 8, 12)),
      ),
      "lineitem" -> SqlFixtures.columns(
        WideInput.ints("l_partkey", Array(1, 2, 3, 1)),
        WideInput.ints("l_quantity", Array(5, 12, 25, 5)),
        WideInput.ints("l_extendedprice", Array(40, 10, 7, 99)),
        WideInput.ints("l_discount", Array(0, 0, 0, 0)),
        WideInput.strings("l_shipmode", Array("AIR", "AIR", "AIR", "TRUCK")),
        WideInput.strings(
          "l_shipinstruct",
          Array("DELIVER IN PERSON", "DELIVER IN PERSON", "DELIVER IN PERSON", "DELIVER IN PERSON"),
        ),
      ),
    )
    val q19 =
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
    EngineConfig.set(base.copy(columnarExecution = true))
    val before = WideFields.derivedSchemasForTest
    val plan = Sql.explain(q19, tables)
    val count = WideFields.derivedSchemasForTest - before
    info(s"Q19 explain derived schemas: $count")
    plan.nonEmpty shouldBe true
    count should be < 40L
  }
