package com.ewoodbury.scarlet.columnar

import java.util.concurrent.CountDownLatch

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.MorselScheduler

/** An interrupt of the caller does not end a dispatch before its morsels have ended. */
class TestInterruptedDispatch extends AnyFlatSpec with Matchers:

  "a caller interrupted while it waits" should "get every result and stay interrupted" in {
    val pool = new MorselScheduler(4)
    try
      val caller = Thread.currentThread
      val release = new CountDownLatch(1)
      val helper = new Thread(() =>
        // The caller waits for the morsels, and the morsels for this thread.
        (0 until 50).foreach { _ =>
          while caller.getState != Thread.State.WAITING do Thread.onSpinWait()
          caller.interrupt()
        }
        release.countDown(),
      )
      helper.start()
      val found = pool.map(Vector.range(0, 64), 4) { (_, morsel) =>
        release.await()
        morsel * 2
      }
      Thread.interrupted() shouldBe true
      found shouldBe Vector.tabulate(64)(_ * 2)
      helper.join()
    finally
      val _ = Thread.interrupted()
      pool.close()
  }
