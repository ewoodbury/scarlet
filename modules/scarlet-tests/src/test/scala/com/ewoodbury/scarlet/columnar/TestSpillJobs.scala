package com.ewoodbury.scarlet.columnar
import java.io.IOException
import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*

/** One failed close must not skip the remaining stores. */
class TestSpillJobs extends AnyFlatSpec with Matchers:

  it should "close remaining stores after one close throws" in {
    val closed = new AtomicInteger(0)
    def store(label: String, fail: Boolean): AutoCloseable =
      () =>
        val _ = closed.incrementAndGet()
        if fail then throw new IOException(label)

    val failed = intercept[IOException] {
      SpillJobs.closeEach(
        Vector(store("first", true), store("second", false), store("third", true)),
      )
    }
    failed.getMessage shouldBe "first"
    failed.getSuppressed.toVector.map(_.getMessage) shouldBe Vector("third")
    closed.get() shouldBe 3
  }
