package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/** A correlated min may join. A shared table name stays on the inner side. */
class TestSqlMinJoin extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "a joined min" should "keep each outer row at the inner minimum" in {
    run(minSql) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(4)),
      Vector(Cell.Int32(1), Cell.Int32(4)),
      Vector(Cell.Int32(2), Cell.Int32(7)),
    )
  }

  "a comma join inside the min" should "keep the same european costs" in {
    run(commaSql) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(4)),
      Vector(Cell.Int32(1), Cell.Int32(4)),
      Vector(Cell.Int32(2), Cell.Int32(7)),
    )
  }

  "a second outer column" should "stay unsupported" in {
    val failed = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(extraSql, tables)
    }
    failed.getMessage should include("correlated subquery")
  }

  private def minSql: String =
    """select part.partkey, partsupp.cost
      |from part
      |join partsupp on part.partkey = partsupp.partkey
      |join region on partsupp.regionkey = region.regionkey
      |where region.name = 'EU'
      |and partsupp.cost = (
      |  select min(partsupp.cost)
      |  from partsupp
      |  join region on partsupp.regionkey = region.regionkey
      |  where partsupp.partkey = part.partkey
      |  and region.name = 'EU'
      |)
      |order by part.partkey, partsupp.cost""".stripMargin

  private def commaSql: String =
    """select part.partkey, partsupp.cost
      |from part
      |join partsupp on part.partkey = partsupp.partkey
      |join region on partsupp.regionkey = region.regionkey
      |where region.name = 'EU'
      |and partsupp.cost = (
      |  select min(partsupp.cost)
      |  from partsupp, region
      |  where partsupp.partkey = part.partkey
      |  and partsupp.regionkey = region.regionkey
      |  and region.name = 'EU'
      |)
      |order by part.partkey, partsupp.cost""".stripMargin

  private def extraSql: String =
    """select part.partkey
      |from part
      |join partsupp on part.partkey = partsupp.partkey
      |where partsupp.cost = (
      |  select min(partsupp.cost)
      |  from partsupp
      |  join region on partsupp.regionkey = region.regionkey
      |  where partsupp.partkey = part.partkey
      |  and part.partkey > 0
      |)""".stripMargin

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
        Vector(WideInput.ints("partkey", Array(1, 2))),
        1,
      ),
      "partsupp" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("partkey", Array(1, 1, 1, 1, 2)),
          WideInput.ints("suppkey", Array(10, 11, 12, 13, 10)),
          WideInput.ints("cost", Array(5, 1, 4, 4, 7)),
          WideInput.ints("regionkey", Array(1, 2, 1, 1, 1)),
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
