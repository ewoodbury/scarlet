package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/** A one-sided join conjunct filters that side before the join. */
class TestSqlOn extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "a right filter" should "keep an unmatched left row" in {
    run(
      """select customer.id, orders.oid from customer
        |left outer join orders on customer.id = orders.cid
        |and orders.note not like '%special%'
        |order by customer.id""".stripMargin,
    ) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(10)),
      Vector(Cell.Int32(2), Cell.Int32(13)),
      Vector(Cell.Int32(3), Cell.Null),
    )
  }

  "an inner right filter" should "drop the unmatched left row" in {
    run(
      """select customer.id, orders.oid from customer
        |join orders on customer.id = orders.cid
        |and orders.note not like '%special%'
        |order by customer.id""".stripMargin,
    ) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(10)),
      Vector(Cell.Int32(2), Cell.Int32(13)),
    )
  }

  "two right filters" should "apply both before the join" in {
    run(
      """select customer.id, orders.oid from customer
        |left outer join orders on customer.id = orders.cid
        |and orders.note not like '%special%'
        |and orders.note not like '%hello%'
        |order by customer.id""".stripMargin,
    ) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(10)),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Null),
    )
  }

  "an inner left filter" should "drop the left row first" in {
    run(
      """select customer.id, orders.oid from customer
        |join orders on customer.id = orders.cid
        |and customer.id > 1
        |and orders.note not like '%special%'""".stripMargin,
    ) shouldBe List(
      Vector(Cell.Int32(2), Cell.Int32(13)),
    )
  }

  "a left filter on an outer join" should "name the right side" in {
    val failed = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(
        """select customer.id from customer
          |left join orders on customer.id = orders.cid
          |and customer.id > 1""".stripMargin,
        tables,
      )
    }
    failed.getMessage should include("right side")
  }

  "a filter on both sides" should "name the join" in {
    val failed = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(
        """select customer.id from customer
          |join orders on customer.id = orders.cid
          |and customer.id > orders.oid""".stripMargin,
        tables,
      )
    }
    failed.getMessage should include("Join")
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
        Vector(WideInput.ints("id", Array(1, 2, 3))),
        1,
      ),
      "orders" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("oid", Array(10, 11, 12, 13)),
          WideInput.ints("cid", Array(1, 1, 1, 2)),
          WideInput.nullableStrings(
            "note",
            Array("ok", "special requests", "gone", "hello"),
            Array(true, true, false, true),
          ),
        ),
        1,
      ),
    )
