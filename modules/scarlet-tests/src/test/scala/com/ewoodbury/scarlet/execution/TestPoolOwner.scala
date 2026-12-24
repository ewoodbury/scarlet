package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.locks.LockSupport
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, TimeUnit}

import scala.jdk.CollectionConverters.*
import scala.util.Try

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.MorselScheduler
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{MorselPoolClosed, Partition, RetryPolicy}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.runtime.api.RunnableTask
import com.ewoodbury.scarlet.runtime.local.LocalTaskScheduler

/**
 * Guards P1.3 pool ownership: both pools shut down cleanly, nested row-to-morsel work does not
 * deadlock on a small row pool, and an explicit context dispatches morsels on its own executor.
 */
class TestPoolOwner extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val originalConf = EngineConfig.get
  private val originalRuntime = ScarletRuntime.get

  override def afterEach(): Unit =
    ScarletRuntime.clearThreadLocal()
    ScarletRuntime.set(originalRuntime)
    EngineConfig.set(originalConf)

  it should "release owned non-daemon threads after close" in {
    val taskPrefix = "scarlet-task-close-"
    val morselPrefix = "scarlet-morsel-close-"
    val scheduler = new LocalTaskScheduler(2, daemon = false, namePrefix = taskPrefix)
    val morsels = new MorselScheduler(2, daemon = false, namePrefix = morselPrefix)
    val runtime = originalRuntime.copy(scheduler = scheduler, morsels = morsels)
    val started = runtime.morsels.map(Vector(1, 2, 3, 4), 2) { (_, _) =>
      Thread.currentThread.getName
    }
    started.exists(_.startsWith(morselPrefix)) shouldBe true
    val _ = runtime.scheduler.submit(Seq(constTask(7)))
    liveNamed(taskPrefix).isEmpty shouldBe false
    liveNamed(morselPrefix).isEmpty shouldBe false
    runtime.close()
    awaitGone(taskPrefix)
    awaitGone(morselPrefix)
    liveNamed(taskPrefix).filterNot(_.isDaemon) shouldBe Seq.empty[Thread]
    liveNamed(morselPrefix).filterNot(_.isDaemon) shouldBe Seq.empty[Thread]
  }

  it should "not deadlock when a single row worker waits on morsel work" in {
    val scheduler = new LocalTaskScheduler(1, daemon = false, namePrefix = "scarlet-task-nested-")
    val morsels = new MorselScheduler(2, daemon = false, namePrefix = "scarlet-morsel-nested-")
    val runtime = originalRuntime.copy(scheduler = scheduler, morsels = morsels)
    try
      val task = new RunnableTask[Int, Int] {
        def run(): Partition[Int] =
          val values = morsels.map(Vector(1, 2, 3, 4), 2) { (_, value) =>
            value
          }
          Partition(values)
      }
      val started = System.nanoTime()
      val result = scheduler.submit(Seq(task))
      TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - started) should be < 5L
      result.flatMap(_.data) shouldBe Seq(1, 2, 3, 4)
    finally runtime.close()
  }

  it should "dispatch morsel work on the explicit context's pool" in {
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = 1,
        threadPoolSize = 4,
      ),
    )
    val prefix = "scarlet-morsel-owned-"
    val scheduler = new LocalTaskScheduler(2, daemon = true, namePrefix = "scarlet-task-owned-")
    val morsels = new MorselScheduler(4, daemon = true, namePrefix = prefix)
    val runtime = originalRuntime.copy(scheduler = scheduler, morsels = morsels)
    val query = QueryContext.of(EngineConfig.get, runtime)
    try
      val direct = query.mapMorsels(Vector.fill(16)(1), 4) { (_, _) =>
        Thread.currentThread.getName
      }
      val directWorkers = direct.distinct.filter(_.startsWith(prefix))
      directWorkers.isEmpty shouldBe false
      direct.distinct.foreach { name =>
        val onPool = name.startsWith(prefix)
        val onCaller = Ordering[String].equiv(name, Thread.currentThread.getName)
        assert(onPool || onCaller, name)
      }

      val seen = new ConcurrentLinkedQueue[String]()
      val plan = DatasetPlans
        .fromIterable(Vector.range(1, 65), 8)
        .map { value =>
          val _ = seen.add(Thread.currentThread.getName)
          value + 1
        }
        .plan
      val rows = new DefaultExecutionService().executePartitions(plan, query).flatMap(_.data)
      rows shouldBe (2 to 65)
      val kernelWorkers = seen.asScala.toSeq.distinct
      kernelWorkers.exists(_.startsWith(prefix)) shouldBe true
      kernelWorkers.filter(_.startsWith("scarlet-morsel-")).foreach { name =>
        name.startsWith(prefix) shouldBe true
      }
    finally runtime.close()
  }

  it should "propagate a thread-local runtime to row and morsel workers" in {
    val scheduler = new LocalTaskScheduler(2, daemon = true, namePrefix = "scarlet-task-locals-")
    val morsels = new MorselScheduler(2, daemon = true, namePrefix = "scarlet-morsel-locals-")
    val isolated = originalRuntime.copy(scheduler = scheduler, morsels = morsels)
    val seen = new ConcurrentLinkedQueue[com.ewoodbury.scarlet.runtime.api.ShuffleService]()
    ScarletRuntime.setForCurrentThread(isolated)
    try
      val fromMorsels = isolated.morsels.map(Vector(1, 2, 3, 4), 2) { (_, value) =>
        val _ = seen.add(ScarletRuntime.get.shuffle)
        value
      }
      fromMorsels shouldBe Vector(1, 2, 3, 4)
      val task = new RunnableTask[Int, Int] {
        def run(): Partition[Int] =
          val _ = seen.add(ScarletRuntime.get.shuffle)
          Partition(Seq(1))
      }
      val _ = isolated.scheduler.submit(Seq(task))
      seen.asScala.toSeq.distinct shouldBe Seq(isolated.shuffle)
    finally
      ScarletRuntime.clearThreadLocal()
      isolated.close()
  }

  it should "run a nested object map inline on the explicit pool" in {
    val prefix = "scarlet-morsel-reenter-"
    val morsels = new MorselScheduler(2, daemon = false, namePrefix = prefix)
    try
      val observed = morsels.map(Vector(1, 2, 3, 4), 2) { (_, value) =>
        val before = MorselScheduler.submittedOnCaller
        val names = MorselScheduler.map(Vector(value, value + 10), 2) { (_, _) =>
          Thread.currentThread.getName
        }
        (MorselScheduler.submittedOnCaller - before, names, value)
      }
      observed.foreach { (delta, names, _) =>
        delta shouldBe 0L
        names.isEmpty shouldBe false
        names.foreach { name =>
          name.startsWith(prefix) shouldBe true
        }
      }
    finally morsels.close()
  }

  it should "fail a blocked submit instead of hanging after a short shutdown" in {
    val scheduler = new LocalTaskScheduler(1, daemon = false, namePrefix = "scarlet-task-hang-")
    val started = new CountDownLatch(1)
    val hold = new CountDownLatch(1)
    val outcome = new AtomicReference[Try[Seq[Partition[Int]]]]()
    val caller = new Thread(
      () =>
        outcome.set(
          try
            scala.util.Success(
              scheduler.submitWithRetry(
                Seq(
                  new RunnableTask[Int, Int] {
                    def run(): Partition[Int] =
                      started.countDown()
                      val _ = hold.await()
                      Partition(Seq(1))
                  },
                  constTask(2),
                ),
                RetryPolicy.NoRetry,
              ),
            )
          catch case thrown: Exception => scala.util.Failure[Seq[Partition[Int]]](thrown),
        ),
      "scarlet-test-task-hang-caller",
    )
    caller.setDaemon(true)
    caller.start()
    started.await(1, TimeUnit.SECONDS) shouldBe true
    val began = System.nanoTime()
    scheduler.shutdown(50, TimeUnit.MILLISECONDS)
    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began) should be < 2000L
    caller.join(2000)
    caller.isAlive shouldBe false
    Option(outcome.get()).exists(_.isFailure) shouldBe true
  }

  it should "fail a blocked morsel map instead of hanging after a short shutdown" in {
    val morsels = new MorselScheduler(1, daemon = false, namePrefix = "scarlet-morsel-hang-")
    val started = new CountDownLatch(1)
    val hold = new CountDownLatch(1)
    val outcome = new AtomicReference[Try[Vector[Int]]]()
    val caller = new Thread(
      () =>
        outcome.set(
          try
            scala.util.Success(
              morsels.map(Vector(1, 2), 2) { (_, value) =>
                if Ordering[Int].equiv(value, 1) then
                  started.countDown()
                  val _ = hold.await()
                value
              },
            )
          catch case thrown: Exception => scala.util.Failure[Vector[Int]](thrown),
        ),
      "scarlet-test-morsel-hang-caller",
    )
    caller.setDaemon(true)
    caller.start()
    started.await(1, TimeUnit.SECONDS) shouldBe true
    val began = System.nanoTime()
    morsels.shutdown(50, TimeUnit.MILLISECONDS)
    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began) should be < 2000L
    caller.join(2000)
    caller.isAlive shouldBe false
    val failed = Option(outcome.get()).flatMap(_.failed.toOption)
    failed.isDefined shouldBe true
    val thrown = failed.get
    thrown.getMessage shouldBe "morsel pool closed"
    thrown.getClass shouldBe classOf[MorselPoolClosed]
  }

  it should "leave the process-default row scheduler running after close of a copy" in {
    val owned = new MorselScheduler(1, daemon = false, namePrefix = "scarlet-morsel-copy-")
    val copy = originalRuntime.copy(morsels = owned)
    copy.close()
    val result = ScarletRuntime.get.scheduler.submit(Seq(constTask(9)))
    result.flatMap(_.data) shouldBe Seq(9)
  }

  private def constTask(value: Int): RunnableTask[Int, Int] =
    new RunnableTask[Int, Int] {
      def run(): Partition[Int] = Partition(Seq(value))
    }

  private def liveNamed(prefix: String): Seq[Thread] =
    Thread.getAllStackTraces.keySet.asScala.toSeq.filter { thread =>
      thread.isAlive && thread.getName.startsWith(prefix)
    }

  private def awaitGone(prefix: String): Unit =
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
    while liveNamed(prefix).exists(_.isAlive) && System.nanoTime() < deadline do
      LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(20))
