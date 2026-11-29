package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/** TPC-H 3 and 10 put a measure between group keys. The output follows that select list. */
class TestSqlGroupOrder extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "a measure between keys" should "keep the select order" in {
    val columnar = cells(ordered, columnar = true)
    val plain = cells(ordered, columnar = false)
    columnar shouldBe plain
    columnar shouldBe List(
      Vector(Cell.Int32(1), Cell.Int64(12L), Cell.Int32(10)),
      Vector(Cell.Int32(2), Cell.Int64(4L), Cell.Int32(3)),
    )
  }

  "a column that is not grouped" should "stay refused" in {
    val failed = the[IllegalArgumentException] thrownBy {
      val _ = cells(ungrouped, columnar = false)
    }
    failed.getMessage should include("grouped select")
  }

  private def cells(sql: String, columnar: Boolean): List[Vector[Cell]] =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Rows(result) => result.collect().toList.map(_.cells)
      case SqlResult.Value(_, _) => fail(s"expected rows: $sql")

  private def ordered: String =
    """select id, sum(price) as revenue, day
      |from sale
      |group by id, day
      |order by revenue desc, day""".stripMargin

  private def ungrouped: String =
    "select id, day, sum(price) as revenue from sale group by id"

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "sale" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("id", Array(2, 1, 1)),
          WideInput.ints("day", Array(3, 10, 10)),
          WideInput.ints("price", Array(4, 5, 7)),
        ),
        1,
      ),
    )
