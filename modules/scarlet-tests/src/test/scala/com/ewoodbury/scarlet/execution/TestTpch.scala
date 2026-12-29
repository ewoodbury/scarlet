package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * TPC-H queries 6, 1, and 3 on generated rows. A checksum that matches only the row path fails.
 */
class TestTpch extends AnyFlatSpec with Matchers with BeforeAndAfterEach with ConfLifecycle:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = 8192,
        threadPoolSize = 2,
        defaultPartitions = TpchSlice.partitions,
        spillEnabled = false,
      ),
    )
    ScarletRuntime.get.shuffle.clear()

  "the scale" should "be generated and named" in {
    TpchSlice.lineitemScale shouldBe "rows-4096"
    TpchSlice.ordersScale shouldBe "orders-256"
    TpchSlice.lineitemRows shouldBe 4096
    TpchSlice.orderRows shouldBe 256
  }

  "the note" should "name every TPC-H query" in {
    val lines = TpchSlice.note
    lines.length shouldBe 22
    lines.zipWithIndex.foreach { (line, offset) =>
      line.startsWith(s"${offset + 1} ") shouldBe true
    }
  }

  "query 6" should "sum the product on the columnar path" in {
    val planned = TpchSlice.revenuePlan()
    val shape =
      "WideCompute(WideFilter2(WideFilter1(WideFilter1(WideFilter0(WideFilter0(Scan))))))"
    PhysicalPlanner.lower(planned.plan).map(_.shape) shouldBe Some(shape)
    TypedActs.tryCount(planned.plan) shouldBe Some(TpchSlice.revenueRows)
    WideSum.longColumn(planned.plan, 4, QueryContext.compatibility) shouldBe Some(
      TpchSlice.revenue,
    )
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    planned.sumLongColumn(4) shouldBe TpchSlice.revenue
  }

  "query 1" should "group one column after a long date filter" in {
    val planned = TpchSlice.pricingPlan()
    TypedActs.tryCount(planned.plan) shouldBe Some(TpchSlice.pricingGroups)
    val columnar = planned.collect().toSeq
    cellsOf(columnar, 0) shouldBe Vector(
      Cell.Int32(0),
      Cell.Int64(1001L),
      Cell.Int64(25501L),
      Cell.Int32(1),
      Cell.Int32(50),
    )
    TpchSlice.pricingChecksum(columnar) shouldBe TpchSlice.pricingMix
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    TpchSlice.pricingChecksum(planned.collect()) shouldBe TpchSlice.pricingMix
  }

  "query 3" should "join and then group on the columnar path" in {
    val planned = TpchSlice.shippingPlan()
    // 74: the build now runs Optimize, which restructures the group under the join; the counts and
    // checksums below are the same.
    PhysicalPlanner.lower(planned.plan).map(_.shape) shouldBe Some(
      "WideCompute(WideHashJoin(WideGroupList(WideProject(WideHashJoin(WideProject(WideFilter1(Scan)),WideProject(WideFilter2(Scan))))),WideGroup(WideCompute(WideFilter1(Scan)))))",
    )
    TypedActs.tryCount(planned.plan) shouldBe Some(TpchSlice.shippingGroups)
    val columnar = planned.collect().toSeq
    columnar.length shouldBe 64
    cellsOf(columnar, 0) shouldBe Vector(
      Cell.Int32(0),
      Cell.Int64(1L),
      Cell.Int64(30L),
      Cell.Int64(30L),
      Cell.Int64(30L),
    )
    TpchSlice.shippingChecksum(columnar) shouldBe TpchSlice.shippingMix
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    TpchSlice.shippingChecksum(planned.collect()) shouldBe TpchSlice.shippingMix
  }

  "query 13" should "keep a customer that matches nothing" in {
    val planned = TpchSlice.custOrderPlan()
    TypedActs.tryCount(planned.plan) shouldBe Some(TpchSlice.outerRows)
    val columnar = planned.collect().toSeq
    columnar.length shouldBe 5
    columnar.collectFirst {
      case row if row.cells.headOption.contains(Cell.Null) => row.cells
    } shouldBe Some(Vector(Cell.Null, Cell.Int64(99L), Cell.Null, Cell.Null))
    columnar.collectFirst {
      case row if row.cells.headOption.contains(Cell.Int32(1)) => row.cells
    } shouldBe Some(Vector(Cell.Int32(1), Cell.Int64(20L), Cell.Null, Cell.Null))
    columnar.collectFirst {
      case row if row.cells.headOption.contains(Cell.Int32(2)) => row.cells
    } shouldBe Some(Vector(Cell.Int32(2), Cell.Int64(30L), Cell.Int32(101), Cell.Int64(0L)))
    columnar.exists { row =>
      row.cells.headOption.contains(Cell.Int32(0)) &&
      row.cells.drop(1).headOption.contains(Cell.Int64(0L))
    } shouldBe true
    TpchSlice.outerChecksum(columnar) shouldBe TpchSlice.outerMix
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    TpchSlice.outerChecksum(planned.collect()) shouldBe TpchSlice.outerMix
  }

  "query 4" should "keep an order that has a late line" in {
    val planned = TpchSlice.priorityPlan()
    // 74: the build now runs Optimize, which keeps the projects around the join sides; the
    // checksums below are the same.
    val shape =
      "WideGroup(WideProject(WideHashJoin(WideProject(WideFilter1(WideFilter1(Scan))),WideProject(WideGroupList(WideFilter3(WideCompute(Scan)))))))"
    PhysicalPlanner.lower(planned.plan).map(_.shape) shouldBe Some(shape)
    TypedActs.tryCount(planned.plan) shouldBe Some(TpchSlice.priorityGroups)
    TpchSlice.priorityChecksum(planned.collect()) shouldBe TpchSlice.priorityMix
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    TpchSlice.priorityChecksum(planned.collect()) shouldBe TpchSlice.priorityMix
  }

  "query 2" should "keep a cost equal to the minimum offer" in {
    val planned = TpchSlice.minCostPlan()
    val shape =
      "WideFilter3(WideCompute(WideHashJoin(Scan,WideProject(WideGroupList(WideFilter1(Scan))))))"
    PhysicalPlanner.lower(planned.plan).map(_.shape) shouldBe Some(shape)
    TypedActs.tryCount(planned.plan) shouldBe Some(TpchSlice.minCostRows)
    TpchSlice.minCostChecksum(planned.collect()) shouldBe TpchSlice.minCostMix
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    TpchSlice.minCostChecksum(planned.collect()) shouldBe TpchSlice.minCostMix
  }

  "query 15" should "keep the greatest total" in {
    val planned = TpchSlice.topPlan()
    PhysicalPlanner.lower(planned.plan).map(_.shape) shouldBe Some("WideFilter1(Scan)")
    TypedActs.tryCount(planned.plan) shouldBe Some(TpchSlice.topRows)
    planned.collect().toSeq.headOption.map(_.cells) shouldBe Some(
      Vector(Cell.Int32(2), Cell.Int64(40L)),
    )
    TpchSlice.topChecksum(planned.collect()) shouldBe TpchSlice.topMix
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    TpchSlice.topChecksum(planned.collect()) shouldBe TpchSlice.topMix
  }

  "the slice" should "agree with the row path" in {
    TpchSlice.failures() shouldBe Nil
  }

  private def cellsOf(rows: Seq[Row], key: Int): Vector[Cell] =
    rows
      .collectFirst {
        case row if row.cells.headOption.contains(Cell.Int32(key)) => row.cells
      }
      .getOrElse(fail(s"missing group $key"))
