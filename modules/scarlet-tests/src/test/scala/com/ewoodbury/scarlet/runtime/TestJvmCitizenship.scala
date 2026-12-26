package com.ewoodbury.scarlet.runtime

import java.util.concurrent.locks.LockSupport
import java.util.concurrent.{
  ConcurrentLinkedQueue,
  Executors,
  RejectedExecutionException,
  TimeUnit,
}

import scala.jdk.CollectionConverters.*

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.columnar.internal.MorselScheduler
import com.ewoodbury.scarlet.core.internal.{EngineConfig, MorselExecutors, Partition}
import com.ewoodbury.scarlet.execution.{ExecutionModuleSupport, SuiteFixtures}
import com.ewoodbury.scarlet.runtime.api.RunnableTask
import com.ewoodbury.scarlet.runtime.local.LocalTaskScheduler
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * JVM good-citizen pins: every Scarlet worker thread is a daemon, a runtime that owns its pools
 * closes both of them, and a runtime that shares the process defaults leaves them running. A
 * scheduler wrapped around a caller-provided pool never shuts that pool down.
 */
class TestJvmCitizenship extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val originalConf = EngineConfig.get
  private val originalRuntime = ScarletRuntime.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  override def afterEach(): Unit =
    ScarletRuntime.clearThreadLocal()
    ScarletRuntime.set(originalRuntime)
    EngineConfig.set(originalConf)
    ()

  it should "leave every scarlet worker a daemon after typed, wide, and SQL queries" in {
    val seen = new ConcurrentLinkedQueue[String]()

    // Typed query: a shuffle reduce runs its op on the row pool.
    EngineConfig.set(originalConf.copy(columnarExecution = false))
    val typed = DatasetPlans
      .fromIterable(Vector.range(1, 65), 8)
      .map(value => (value % 4, value))
      .reduceByKey { (left, right) =>
        val _ = seen.add(Thread.currentThread.getName)
        left + right
      }
    typed.collect().toSeq.length shouldBe 4

    // Wide query: the columnar kernel dispatches on the morsel pool.
    EngineConfig.set(originalConf.copy(columnarExecution = true))
    val wide = DatasetPlans.fromIterable(Vector.range(1, 65), 8).map { value =>
      val _ = seen.add(Thread.currentThread.getName)
      value + 2
    }
    wide.collect().toSeq shouldBe (3 to 66)

    // SQL query: the group-by runs on the same two pools.
    Sql.run("select id, count(*) from tiny group by id", Map("tiny" -> SuiteFixtures.tiny())) match
      case QueryResult.Rows(rows) => rows.collect().size shouldBe 4
      case QueryResult.Value(Some(_), _) => fail("expected rows")

      case QueryResult.Value(None, _) => fail("expected a scalar value")
    val scarlet = liveThreads.filter { thread =>
      thread.getName.startsWith("scarlet-task-") || thread.getName.startsWith("scarlet-morsel-")
    }
    scarlet.foreach(thread => thread.isDaemon shouldBe true)
    // Not vacuous: the row pool ran the typed reduce and the morsel pool ran a worker.
    seen.asScala.toSeq.exists(_.startsWith("scarlet-task-")) shouldBe true
    scarlet.exists(_.getName.startsWith("scarlet-morsel-")) shouldBe true
  }

  it should "close both pools of a runtime that owns them" in {
    val scheduler = new LocalTaskScheduler(2, daemon = true, namePrefix = "scarlet-task-citizen-")
    val morsels = new MorselScheduler(2, daemon = true, namePrefix = "scarlet-morsel-citizen-")
    val runtime = originalRuntime.copy(scheduler = scheduler, morsels = morsels)
    runtime.close()
    an[RejectedExecutionException] should be thrownBy scheduler.submit(Seq(constTask(1)))
    an[RejectedExecutionException] should be thrownBy
      morsels.map(Vector(1, 2), 2)((_, value) => value)
    awaitGone("scarlet-task-citizen-")
    awaitGone("scarlet-morsel-citizen-")
  }

  it should "leave the process defaults usable after a copy that shares them closes" in {
    val owned = new MorselScheduler(2, daemon = true, namePrefix = "scarlet-morsel-shared-")
    val copy = originalRuntime.copy(morsels = owned)
    copy.close()
    an[RejectedExecutionException] should be thrownBy
      owned.map(Vector(1, 2), 2)((_, value) => value)
    ScarletRuntime.get.scheduler.submit(Seq(constTask(9))).flatMap(_.data) shouldBe Seq(9)
    MorselExecutors.compatibility.map(Vector(1, 2, 3, 4), 2)((_, value) => value) shouldBe
      Vector(1, 2, 3, 4)
  }

  it should "leave the process defaults running when the shared component itself closes" in {
    originalRuntime.close()
    ScarletRuntime.get.scheduler.submit(Seq(constTask(5))).flatMap(_.data) shouldBe Seq(5)
    MorselExecutors.compatibility.map(Vector(1, 2), 2)((_, value) => value) shouldBe Vector(1, 2)
  }

  it should "never shut down a caller-provided pool" in {
    val executor = Executors.newFixedThreadPool(
      2,
      (runnable: Runnable) => {
        val thread = new Thread(runnable, "scarlet-test-borrowed-")
        thread.setDaemon(true)
        thread
      },
    )
    val scheduler = LocalTaskScheduler.wrap(executor)
    val runtime = originalRuntime.copy(scheduler = scheduler)
    try
      scheduler.submit(Seq(constTask(7))).flatMap(_.data) shouldBe Seq(7)
      scheduler.shutdown()
      executor.isShutdown shouldBe false
      runtime.close()
      executor.isShutdown shouldBe false
      executor.isTerminated shouldBe false
      scheduler.submit(Seq(constTask(8))).flatMap(_.data) shouldBe Seq(8)
    finally
      scheduler.shutdown()
      executor.shutdown()
  }

  private def constTask(value: Int): RunnableTask[Int, Int] =
    new RunnableTask[Int, Int] {
      def run(): Partition[Int] = Partition(Seq(value))
    }

  private def liveThreads: Seq[Thread] =
    Thread.getAllStackTraces.keySet.asScala.toSeq.filter(_.isAlive)

  private def awaitGone(prefix: String): Unit =
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
    while liveThreads.exists(thread => thread.getName.startsWith(prefix)) &&
      System.nanoTime() < deadline
    do LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(20))
    liveThreads.exists(_.getName.startsWith(prefix)) shouldBe false
