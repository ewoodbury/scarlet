package com.ewoodbury.scarlet.execution

import org.scalatest.concurrent.Eventually
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}

/**
 * Assignment 1641: a query waits before it starts while its least share of the pool is not free.
 */
class TestMemoryPoolStart1641 extends AnyFlatSpec with Matchers with Eventually:

  private val MB = 1L << 20

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(Span(5, Seconds), Span(5, Millis))

  private def account(): MemoryAccount =
    new MemoryAccount(() => 0L, () => false, () => None)

  private def started(pool: MemoryPool): MemoryAccount =
    val made = account()
    made.attach(pool, inside = false, () => ())
    made

  "a new query" should "wait while its least share does not fit, even with some room left" in {
    val pool = new MemoryPool(100 * MB, 60000L)
    val first = started(pool)
    // 100 MB / 32 is the least share (3.125 MB); the pool's 1 MB step leaves 2 MB, too little.
    first.reserve(97 * MB)
    val waiting = new Thread(() => started(pool).reset())
    waiting.start()
    eventually(waiting.getState shouldBe Thread.State.TIMED_WAITING)
    waiting.isAlive shouldBe true
    pool.running shouldBe 1
    first.release(5 * MB)
    waiting.join(5000L)
    waiting.isAlive shouldBe false
    first.reset()
    pool.usedBytes shouldBe 0L
    pool.running shouldBe 0
  }
