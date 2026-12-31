package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicReference

import org.scalatest.concurrent.Eventually
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}

import com.ewoodbury.scarlet.core.MemoryLimitExceededException

/** All queries of a process share one pool, and nothing is left in it when they have ended. */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
@scala.annotation.nowarn("id=E235") // A thread must report any end to the test.
class TestMemoryPool extends AnyFlatSpec with Matchers with Eventually:

  private val MB = 1L << 20

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(Span(5, Seconds), Span(5, Millis))

  private def account(limit: Option[Long] = None): MemoryAccount =
    new MemoryAccount(() => 0L, () => false, () => limit)

  private def started(pool: MemoryPool): MemoryAccount =
    val made = account()
    made.attach(pool, inside = false, () => ())
    made

  "queries" should "share the pool and give everything back" in {
    val pool = new MemoryPool(100 * MB, 50L)
    val (a, b) = (started(pool), started(pool))
    a.reserve(60 * MB)
    b.reserve(30 * MB)
    pool.usedBytes should (be >= 90 * MB and be <= 92 * MB)
    pool.running shouldBe 2
    a.release(60 * MB)
    // It keeps the share that it started with.
    pool.usedBytes should be <= 35 * MB
    b.reserve(60 * MB)
    a.reset()
    b.reset()
    pool.usedBytes shouldBe 0L
    pool.running shouldBe 0
  }

  "a running query" should "be refused at once when the pool is full, and may go on" in {
    val pool = new MemoryPool(100 * MB, 60000L)
    val (a, b) = (started(pool), started(pool))
    a.reserve(70 * MB)
    val refused = intercept[MemoryLimitExceededException](b.reserve(40 * MB))
    refused.getMessage should include("memory pool is full")
    refused.getMessage should include(MemoryPool.Property)
    refused.limitBytes shouldBe 100 * MB
    b.usedBytes shouldBe 0L
    // All that is left is still there to take.
    b.reserve(b.free)
    pool.usedBytes shouldBe 100 * MB
    a.reset()
    b.reset()
    pool.usedBytes shouldBe 0L
  }

  "a new query" should "wait for room and then start" in {
    val pool = new MemoryPool(100 * MB, 60000L)
    val a = started(pool)
    a.reserve(100 * MB)
    val waiting = new Thread(() => started(pool).reset())
    waiting.start()
    eventually(waiting.getState shouldBe Thread.State.TIMED_WAITING)
    waiting.isAlive shouldBe true
    a.release(50 * MB)
    waiting.join(5000L)
    waiting.isAlive shouldBe false
    a.reset()
    pool.running shouldBe 0
  }

  it should "fail when no room comes, and leave no trace" in {
    val pool = new MemoryPool(100 * MB, 60L)
    val a = started(pool)
    a.reserve(100 * MB)
    intercept[MemoryLimitExceededException](started(pool)).getMessage should include("60 ms")
    pool.running shouldBe 1
    // One that runs inside another query does not wait for it.
    val inner = account()
    inner.attach(pool, inside = true, () => ())
    inner.reset()
    a.reset()
    pool.usedBytes shouldBe 0L
  }

  it should "wait while many others have started and reserved nothing yet" in {
    val pool = new MemoryPool(64 * MB, 60000L)
    val first = Vector.fill(32)(started(pool))
    pool.usedBytes shouldBe 64 * MB
    val waiting = new Thread(() => started(pool).reset())
    waiting.start()
    eventually(waiting.getState shouldBe Thread.State.TIMED_WAITING)
    pool.running shouldBe 32
    // What a query reserves comes out of its share first.
    first.foreach(_.reserve(2 * MB))
    pool.usedBytes shouldBe 64 * MB
    first.foreach(_.release(2 * MB))
    pool.usedBytes shouldBe 64 * MB
    first.headOption.foreach(_.reset())
    waiting.join(5000L)
    waiting.isAlive shouldBe false
    first.foreach(_.reset())
    pool.usedBytes shouldBe 0L
    pool.running shouldBe 0
  }

  it should "stop waiting when it is cancelled" in {
    val pool = new MemoryPool(100 * MB, 60000L)
    val a = started(pool)
    a.reserve(100 * MB)
    val seen = new AtomicReference[Throwable]()
    @volatile var cancelled = false
    val waiting = new Thread(() =>
      try
        account().attach(
          pool,
          inside = false,
          () => if cancelled then throw new IllegalStateException("cancelled"),
        )
      catch case stopped: IllegalStateException => seen.set(stopped),
    )
    waiting.start()
    cancelled = true
    eventually(seen.get() should not be null)
    pool.running shouldBe 1
    a.reset()
  }

  "many threads" should "never hold more than the pool has" in {
    val pool = new MemoryPool(64 * MB, 60000L)
    val accounts = Vector.fill(4)(started(pool))
    val most = new java.util.concurrent.atomic.AtomicLong
    val failures = new java.util.concurrent.ConcurrentLinkedQueue[Throwable]
    val threads =
      accounts.flatMap(account => Vector.fill(3)(account)).zipWithIndex.map { (account, seed) =>
        new Thread(() =>
          val random = new scala.util.Random(seed)
          try
            (0 until 3000).foreach { _ =>
              val bytes = random.nextInt(9) * MB + random.nextInt(1000)
              try
                val _ = account.withReservation(bytes) {
                  most.accumulateAndGet(pool.usedBytes, (x, y) => math.max(x, y))
                }
              catch case _: MemoryLimitExceededException => ()
            }
          catch
            case other: Throwable =>
              val _ = failures.add(other),
        )
      }
    threads.foreach(_.start())
    threads.foreach(_.join())
    failures.toArray.toVector shouldBe empty
    most.get() should be <= 64 * MB
    accounts.foreach(_.usedBytes shouldBe 0L)
    accounts.foreach(_.reset())
    pool.usedBytes shouldBe 0L
    pool.running shouldBe 0
  }

  "the setting" should "take a share of the heap or a size" in {
    val heap = 8L << 30
    MemoryPool.limitOf("50%", heap) shouldBe 4L << 30
    MemoryPool.limitOf(" 100 % ", heap) shouldBe heap
    MemoryPool.limitOf("512m", heap) shouldBe 512 * MB
    MemoryPool.limitOf("2G", heap) shouldBe 2L << 30
    MemoryPool.limitOf("2gb", heap) shouldBe 2L << 30
    MemoryPool.limitOf("1048576", heap) shouldBe MB
    Vector("", "0", "0%", "101%", "9g", "-1", "half", "999999999999999999g").foreach { bad =>
      val error = intercept[IllegalArgumentException](MemoryPool.limitOf(bad, heap))
      error.getMessage should include(MemoryPool.Property)
    }
  }

  "a query that gives memory back" should "never use more than it has of the pool" in {
    val pool = new MemoryPool(200 * MB, 50L)
    (0 until 2000).foreach { _ =>
      val a = started(pool)
      a.reserve(90 * MB)
      val together = new java.util.concurrent.CyclicBarrier(2)
      val threads = Vector[() => Unit](
        () => { val _ = a.release(90 * MB) },
        () => { val _ = a.reserve(80 * MB) },
      ).map(body =>
        new Thread(() =>
          val _ = together.await()
          body(),
        ),
      )
      threads.foreach(_.start())
      threads.foreach(_.join())
      pool.usedBytes should be >= a.usedBytes
      a.reset()
    }
    pool.usedBytes shouldBe 0L
  }
