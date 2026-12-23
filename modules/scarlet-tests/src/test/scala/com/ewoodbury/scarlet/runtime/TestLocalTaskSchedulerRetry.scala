package com.ewoodbury.scarlet.runtime

import java.io.IOException
import java.util.concurrent.CancellationException
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration.FiniteDuration

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{Partition, RetryPolicy}
import com.ewoodbury.scarlet.runtime.api.RunnableTask
import com.ewoodbury.scarlet.runtime.local.LocalTaskScheduler
import com.ewoodbury.scarlet.support.Check

class TestLocalTaskSchedulerRetry extends AnyFlatSpec with Matchers with BeforeAndAfterEach {

  private val fastConf = EngineConfig(
    maxTaskRetries = 2,
    baseRetryDelayMs = 1L,
    maxRetryDelayMs = 2L,
  )

  override def beforeEach(): Unit = EngineConfig.set(fastConf)

  override def afterEach(): Unit = EngineConfig.set(EngineConfig())

  private def flakyTask(
      failuresBeforeSuccess: Int,
      attempts: AtomicInteger,
  ): RunnableTask[Int, Int] = new RunnableTask[Int, Int] {
    def run(): Partition[Int] =
      if (attempts.incrementAndGet() <= failuresBeforeSuccess) {
        throw new IOException("transient failure")
      } else {
        Partition(Seq(42))
      }
  }

  private def alwaysFailingTask(attempts: AtomicInteger): RunnableTask[Int, Int] =
    new RunnableTask[Int, Int] {
      def run(): Partition[Int] = {
        attempts.incrementAndGet()
        throw new IOException("exhausted transient")
      }
    }

  "LocalTaskScheduler.submit" should "retry transient failures per the configured policy" in {
    val scheduler = new LocalTaskScheduler(parallelism = 2)
    val attempts = new AtomicInteger(0)

    val result = scheduler.submit(Seq(flakyTask(failuresBeforeSuccess = 2, attempts)))

    Check.first(result).data.toSeq shouldEqual Seq(42)
    attempts.get shouldEqual 3
  }

  it should "fail permanently after exhausting the configured retry budget" in {
    val scheduler = new LocalTaskScheduler(parallelism = 2)
    val attempts = new AtomicInteger(0)

    an[IOException] should be thrownBy scheduler
      .submit(Seq(alwaysFailingTask(attempts)))

    attempts.get shouldEqual 3
  }

  it should "honor EngineConfig changes made after runtime construction" in {
    // Uses the production singleton from ScarletRuntime, which was constructed before this
    // test set its configuration; proves the policy is read at submission time.
    val scheduler = ScarletRuntime.get.scheduler
    val attempts = new AtomicInteger(0)

    an[IOException] should be thrownBy scheduler
      .submit(Seq(alwaysFailingTask(attempts)))

    // fastConf allows 2 retries, so exactly 3 attempts - not the 4 that the
    // construction-time default policy (maxTaskRetries = 3) would produce.
    attempts.get shouldEqual 3
  }

  "LocalTaskScheduler.submitWithRetry" should "allow an explicit policy override" in {
    val scheduler = new LocalTaskScheduler(parallelism = 2)
    val attempts = new AtomicInteger(0)
    // The task needs 4 runs to succeed; the configured budget (2 retries) would be
    // insufficient, so only the explicit policy of 3 retries can complete it.
    val explicitPolicy = RetryPolicy.ExponentialBackoff(
      maxRetries = 3,
      baseDelay = FiniteDuration(1, "ms"),
      maxDelay = FiniteDuration(2, "ms"),
    )

    val result =
      scheduler.submitWithRetry(
        Seq(flakyTask(failuresBeforeSuccess = 3, attempts)),
        explicitPolicy,
      )

    Check.first(result).data.toSeq shouldEqual Seq(42)
    attempts.get shouldEqual 4
  }

  it should "preserve input task order in results" in {
    val scheduler = new LocalTaskScheduler(parallelism = 4)
    val tasks = Seq(1, 2, 3).map { value =>
      new RunnableTask[Int, Int] {
        def run(): Partition[Int] = Partition(Seq(value))
      }
    }

    val result = scheduler.submit(tasks)

    result.map(partition => Check.first(partition.data)) shouldEqual Seq(1, 2, 3)
  }

  it should "not retry a permanent failure" in {
    val scheduler = new LocalTaskScheduler(parallelism = 2)
    val attempts = new AtomicInteger(0)
    val task = new RunnableTask[Int, Int] {
      def run(): Partition[Int] = {
        attempts.incrementAndGet()
        throw new CancellationException("cancelled")
      }
    }

    a[CancellationException] should be thrownBy scheduler.submit(Seq(task))
    attempts.get shouldEqual 1
  }

}
