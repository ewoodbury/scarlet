package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/** A comma join uses one where-clause equality and drops that right key. */
class TestSqlComma extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "a comma join" should "keep the European parts" in {
    run(
      """select part.partkey from part, region
        |where region.regionkey = part.regionkey
        |and region.name = 'EU'
        |order by part.partkey""".stripMargin,
    ) shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)))
  }

  "three comma tables" should "follow both equalities" in {
    run(
      """select part.partkey, partsupp.cost
        |from part, partsupp, region
        |where part.partkey = partsupp.partkey
        |and region.name = 'EU'
        |and partsupp.regionkey = region.regionkey
        |order by part.partkey, partsupp.cost""".stripMargin,
    ) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(4)),
      Vector(Cell.Int32(2), Cell.Int32(7)),
    )
  }

  "a later comma table" should "join before an unconnected neighbor" in {
    run(
      """select part.partkey, partsupp.cost
        |from part, region, partsupp
        |where part.partkey = partsupp.partkey
        |and region.name = 'EU'
        |and partsupp.regionkey = region.regionkey
        |order by part.partkey, partsupp.cost""".stripMargin,
    ) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(4)),
      Vector(Cell.Int32(2), Cell.Int32(7)),
    )
  }

  "an explicit join" should "keep its on clause" in {
    run(
      """select part.partkey from part
        |join region on part.regionkey = region.regionkey
        |where region.name = 'EU'
        |order by part.partkey""".stripMargin,
    ) shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)))
  }

  "a comma join without an equality" should "name the join" in {
    val failed = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(
        "select part.partkey from part, region where region.name = 'EU'",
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
      "part" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("partkey", Array(1, 2, 3)),
          WideInput.ints("regionkey", Array(1, 1, 2)),
        ),
        1,
      ),
      "partsupp" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("partkey", Array(1, 1, 2, 3)),
          WideInput.ints("cost", Array(4, 9, 7, 5)),
          WideInput.ints("regionkey", Array(1, 2, 1, 2)),
        ),
        1,
      ),
      "region" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("regionkey", Array(1, 2)),
          WideInput.strings("name", Array("EU", "AS")),
        ),
        1,
      ),
    )
