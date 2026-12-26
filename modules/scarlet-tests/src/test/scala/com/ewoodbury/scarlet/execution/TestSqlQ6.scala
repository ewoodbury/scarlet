package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.execution.SuiteFixtures.dayOf
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * TPC-H 6 revenue. Discount and price are scaled longs. The window is 1994, and the discount band
 * is 0.05 through 0.07. A quantity of 24 stays out.
 */
class TestSqlQ6 extends AnyFlatSpec with Matchers with TpchQuerySuite:

  "query 6" should "sum price times discount inside the band" in {
    val (columnar, plain, shape) = both(sql, tables)
    shape should not be "none"
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe List(Vector(Cell.Decimal(18, 4, 85000L)))
  }

  protected override def both(
      statement: String,
      input: Map[String, Dataset[Row]],
  ): (List[Row], List[Row], String) =
    def read(columnar: Boolean): (List[Row], String) =
      EngineConfig.set(base.copy(columnarExecution = columnar))
      Sql.run(statement, input) match
        case QueryResult.Rows(rows) =>
          val lowered = PhysicalPlanner.lower(rows.plan).map(_.shape).getOrElse("none")
          if columnar then lowered should not be "none"
          (rows.collect().toList, lowered)
        case QueryResult.Value(Some(_), _) => fail("expected rows")
        case QueryResult.Value(None, _) => fail("expected a scalar value")
    val columnar = read(true)
    val plain = read(false)
    (columnar._1, plain._1, columnar._2)

  protected def sql: String =
    """select sum(l_extendedprice * l_discount) as revenue
      |from lineitem
      |where l_shipdate >= date '1994-01-01'
      |and l_shipdate < date '1994-01-01' + interval '1' year
      |and l_discount between 0.06 - 0.01 and 0.06 + 0.01
      |and l_quantity < 24""".stripMargin

  protected def tables: Map[String, Dataset[Row]] =
    val inside = dayOf("1994-06-01")
    val edge = dayOf("1995-01-01")
    Map(
      "lineitem" -> SqlTables.q6(inside, edge),
    )
