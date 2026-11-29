package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/** A parenthesized FROM item is its own select. The alias is the table name. */
class TestSqlDerived extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "a derived table" should "filter before the outer query" in {
    run(
      """select c_custkey from (select c_custkey from customer where c_custkey > 1) c
        |order by c_custkey""".stripMargin,
    ) shouldBe List(
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
    )
  }

  "a column list" should "rename the inner output" in {
    run(
      """select k from (select c_custkey from customer) as renamed (k)
        |order by k""".stripMargin,
    ) shouldBe List(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
    )
  }

  "a missing alias" should "name the node" in {
    val failed = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("select c_custkey from (select c_custkey from customer)", tables)
    }
    failed.getMessage should include("ParenthesedSelect")
  }

  "a set operation" should "name the node" in {
    val failed = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(
        """select c_custkey from (
          |select c_custkey from customer
          |union
          |select c_custkey from customer) u""".stripMargin,
        tables,
      )
    }
    failed.getMessage should include("ParenthesedSelect")
  }

  "a different width" should "name the width" in {
    val failed = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(
        "select a from (select c_custkey from customer) as t (a, b)",
        tables,
      )
    }
    failed.getMessage should include("width")
  }

  "a derived join" should "count the orders of each customer" in {
    run(
      """select c_count, count(*) as custdist
        |from (
        |  select c_custkey, count(o_orderkey) as c_count
        |  from customer left outer join orders on c_custkey = o_custkey
        |  group by c_custkey
        |) as c_orders (c_custkey, c_count)
        |group by c_count
        |order by c_count""".stripMargin,
    ) shouldBe List(
      Vector(Cell.Int64(0L), Cell.Int64(1L)),
      Vector(Cell.Int64(1L), Cell.Int64(1L)),
      Vector(Cell.Int64(2L), Cell.Int64(1L)),
    )
  }

  /** Columnar and row. The statement's order is the assertion. */
  private def run(sql: String): List[Vector[Cell]] =
    val columnar = cells(sql, columnar = true)
    val plain = cells(sql, columnar = false)
    columnar shouldBe plain
    columnar

  private def cells(sql: String, columnar: Boolean): List[Vector[Cell]] =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Rows(result) =>
        val shape = ColumnarPlanner.lower(result.plan).map(_.shape).getOrElse("none")
        if columnar then shape should not be "none"
        result.collect().toList.map(_.cells)
      case SqlResult.Value(_, _) => fail(s"expected rows: $sql")

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "customer" -> DistCollection.ofColumns(
        Vector(WideInput.ints("c_custkey", Array(1, 2, 3))),
        1,
      ),
      "orders" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("o_orderkey", Array(10, 11, 12)),
          WideInput.ints("o_custkey", Array(1, 1, 2)),
        ),
        1,
      ),
    )
