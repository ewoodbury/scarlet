package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import java.util.concurrent.{Executors, TimeUnit}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.SpillStore
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.Sql

/**
 * Pins the public introspection surface: `explain` on typed, wide, SQL, and row-fallback plans —
 * including that it runs nothing — and the measured actions, whose metrics come from the action's
 * own sink: rows, batches, spill counters, peak accounted memory, and the planner's path. Each
 * spill test uses a dedicated temp directory and turns spill on only inside the test.
 */
class TestQueryIntrospection extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val originalConf = EngineConfig.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  override def afterEach(): Unit =
    EngineConfig.set(originalConf)
    ()

  "explain of a typed columnar plan" should "render the plan and the physical tree" in {
    typedChain.explain() shouldBe
      """plan:
        |RelOp
        |  FilterOpaque
        |    Project
        |      ElemScan
        |        None
        |      <Vector1>
        |      None
        |    <function>
        |    None
        |  Source
        |    ::
        |      Partition
        |        <Vector1>
        |      ::
        |        Partition
        |          <Vector1>
        |        Nil
        |    Unknown
        |path: columnar
        |physical:
        |Pipeline2(Scan)""".stripMargin
  }

  "explain of a wide columnar plan" should "render the plan and the physical tree" in {
    wideGroup.explain() shouldBe
      """plan:
        |RelOp
        |  Aggregate
        |    Scan
        |      Schema
        |        <Vector1>
        |      Some
        |        4
        |    <Vector1>
        |    <Vector1>
        |    None
        |  Source
        |    ::
        |      Partition
        |        <WideColumns>
        |      ::
        |        Partition
        |          <WideColumns>
        |        Nil
        |    Columns
        |cardinality:
        |  Aggregate: ~1 rows
        |path: columnar
        |physical:
        |WideGroup(Scan)""".stripMargin
  }

  "explain of a row-fallback plan" should "name the node and the refusal" in {
    rowFallback.explain() shouldBe
      """plan:
        |MapPartitionsOp
        |  Source
        |    ::
        |      Partition
        |        <Vector1>
        |      ::
        |        Partition
        |          <Vector1>
        |        Nil
        |    Unknown
        |  <function>
        |path: row fallback
        |reason: lowering refused node=MapPartitionsOp kind=none lowering=PhysicalPlanner""".stripMargin
  }

  "Sql.explain" should "describe a SQL row select, a grouped select, and a scalar" in {
    val tables = salesTables
    Sql.explain("select id, amount from sales where amount > 5", tables) shouldBe
      """plan:
        |RelOp
        |  Filter
        |    Scan
        |      Schema
        |        <Vector1>
        |      Some
        |        3
        |    1
        |    ColumnCompare
        |      Gt
        |      Int32
        |        5
        |  Source
        |    ::
        |      Partition
        |        <WideColumns>
        |      ::
        |        Partition
        |          <WideColumns>
        |        Nil
        |    Columns
        |cardinality:
        |  Filter: ~1 rows
        |path: columnar
        |physical:
        |WideFilter1(Scan)""".stripMargin
    Sql.explain("select id, sum(amount) from sales group by id", tables) should
      include("WideProject(WideGroupList(Scan))")
    // A scalar describes the rows its aggregate reads; the fold is an action on them.
    Sql.explain("select count(*) from sales", tables) shouldBe
      """plan:
        |RelOp
        |  Scan
        |    Schema
        |      <Vector1>
        |    Some
        |      3
        |  Source
        |    ::
        |      Partition
        |        <WideColumns>
        |      ::
        |        Partition
        |          <WideColumns>
        |        Nil
        |    Columns
        |cardinality:
        |  Scan: ~3 rows
        |path: columnar
        |physical:
        |Scan""".stripMargin
  }

  "explain" should "run no user function, be deterministic, and honor columnar off" in {
    val ran = AtomicInteger(0)
    val planned = DatasetPlans.fromIterable(Seq(1, 2, 3), 2).map { value =>
      val _ = ran.incrementAndGet()
      value + 1
    }
    planned.explain() should include("path:")
    ran.get() shouldBe 0
    wideGroup.explain() shouldBe wideGroup.explain()
    EngineConfig.set(originalConf.copy(columnarExecution = false))
    try wideGroup.explain() should include("path: row fallback")
    finally EngineConfig.set(originalConf)
  }

  "a measured collect" should "match the plain collect and report rows, batches, and the path" in {
    val planned = typedChain
    val measured = planned.collectMeasured()
    measured.result.toSeq shouldBe planned.collect().toSeq
    measured.metrics.outputRows shouldBe Some(5L)
    measured.metrics.publishedBatches should be > 0L
    measured.metrics.spillFileCount shouldBe 0L
    measured.metrics.spillByteCount shouldBe 0L
    measured.metrics.columnarPath shouldBe true
    measured.metrics.wallTime.toNanos should be > 0L
  }

  "a measured count" should "match the plain count and report no output rows" in {
    val planned = typedChain
    val measured = planned.countMeasured()
    measured.result shouldBe planned.count()
    measured.metrics.outputRows.isEmpty shouldBe true
    measured.metrics.columnarPath shouldBe true
  }

  "the metrics path flag" should "match the planner's decision on every representative plan" in {
    val planned = rowFallback
    val measured = planned.collectMeasured()
    measured.metrics.columnarPath shouldBe PhysicalPlanner.lower(planned.plan).isDefined
    measured.metrics.columnarPath shouldBe false
    typedChain.collectMeasured().metrics.columnarPath shouldBe
      PhysicalPlanner.lower(typedChain.plan).isDefined
    wideGroup.collectMeasured().metrics.columnarPath shouldBe
      PhysicalPlanner.lower(wideGroup.plan).isDefined
  }

  "a measured collect of a group query" should "report peak accounted memory" in {
    wideGroup.collectMeasured().metrics.peakAccountedBytes should be > 0L
  }

  "a measured collect of a spilling query" should "report the spill counters and release the job" in {
    withTempDir { dir =>
      withSpillConf(dir) {
        val measured = wideGroup.collectMeasured()
        measured.metrics.spillFileCount should be > 0L
        measured.metrics.spillByteCount should be > 0L
        // Spilling trades the reservation for files: the spill path does not reserve, so
        // nothing is accounted and the peak stays zero. The non-spill test pins peak > 0.
        measured.metrics.peakAccountedBytes shouldBe 0L
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }
  }

  "concurrent measured actions" should "keep their metrics separate" in {
    withTempDir { dir =>
      withSpillConf(dir) {
        val spilled = AtomicReference(-1L)
        val plain = AtomicReference(-1L)
        val pool = Executors.newFixedThreadPool(2)
        try
          val wide = wideGroup
          val typed = typedChain
          val jobA: Runnable = () => spilled.set(wide.collectMeasured().metrics.spillFileCount)
          val jobB: Runnable = () => plain.set(typed.collectMeasured().metrics.spillFileCount)
          val futureA = pool.submit(jobA)
          val futureB = pool.submit(jobB)
          val _ = futureA.get(30L, TimeUnit.SECONDS)
          val _ = futureB.get(30L, TimeUnit.SECONDS)
          spilled.get() should be > 0L
          plain.get() shouldBe 0L
        finally
          pool.shutdown()
          ()
      }
    }
  }

  private def typedChain: Dataset[Int] =
    DatasetPlans.fromIterable(Seq(1, 2, 3, 4, 5, 6), 2).map(_ + 1).filter(_ > 2)

  private def rowFallback: Dataset[Int] =
    DatasetPlans.fromIterable(Seq(1, 2, 3), 2).mapPartitions(rows => rows.map(_ * 2))

  private def wideGroup: Dataset[com.ewoodbury.scarlet.core.Row] =
    DatasetPlans
      .ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 1, 2, 2)),
          WideInput.ints("v", Array(10, 20, 30, 40)),
        ),
        2,
      )
      .groupColumns(0, 1)

  private def salesTables: Map[String, Dataset[com.ewoodbury.scarlet.core.Row]] =
    Map(
      "sales" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 2, 3)),
          WideInput.ints("amount", Array(10, 20, 30)),
        ),
        2,
      ),
    )

  private def withTempDir(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-introspection")
    try body(dir)
    finally
      SpillStore.listForTest(dir).foreach(path => Files.deleteIfExists(path))
      Files.deleteIfExists(dir)

  private def withSpillConf(dir: Path)(body: => Unit): Unit =
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = 1024,
        threadPoolSize = 2,
        defaultPartitions = 4,
        spillEnabled = true,
        spillBudgetBytes = 1L,
        spillDirectory = dir.toString,
        spillMaxFiles = SpillStore.DefaultMaxFiles,
        spillMaxBytes = SpillStore.DefaultMaxBytes,
        spillFanIn = 8,
      ),
    )
    try body
    finally EngineConfig.set(originalConf)
