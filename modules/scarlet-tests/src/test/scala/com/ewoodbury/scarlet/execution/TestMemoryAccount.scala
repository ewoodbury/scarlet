package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{MemoryLimitExceededException, NonRetryable}

class TestMemoryAccount extends AnyFlatSpec with Matchers:

  "the default conf" should "keep spill on" in { // 1435: spill is on by default
    // Other suites of this JVM may have set a conf.
    EngineConfig.withOverride(EngineConfig()) {
      EngineConfig.get.spillEnabled shouldBe true
      QueryContext.compatibility.memory.enabled shouldBe true
    }
  }

  "a memory account" should "refuse to spill while spill is off, even over budget" in {
    val account = MemoryAccount(() => 10L, () => false, () => None)
    account.shouldSpill(100L) shouldBe false
    account.reserve(100L) shouldBe 100L
    account.shouldSpill(1L) shouldBe false
    account.usedBytes shouldBe 100L
    account.highWaterBytes shouldBe 100L
  }

  it should "spill only when enabled and used plus the estimate is over budget" in {
    val account = MemoryAccount(() => 10L, () => true, () => None)
    account.shouldSpill(10L) shouldBe false
    account.shouldSpill(11L) shouldBe true
    account.reserve(8L) shouldBe 8L
    account.shouldSpill(2L) shouldBe false
    account.shouldSpill(3L) shouldBe true
  }

  it should "restore used after a reservation and track the high water" in {
    val account = MemoryAccount(() => 100L, () => true, () => None)
    val result = account.withReservation(40L) {
      account.usedBytes shouldBe 40L
      account.withReservation(15L) {
        account.usedBytes shouldBe 55L
        7
      }
    }
    result shouldBe 7
    account.usedBytes shouldBe 0L
    account.highWaterBytes shouldBe 55L
  }

  "QueryContext.release" should "clear the account" in {
    val query = QueryContext.compatibility
    query.memory.reserve(32L) shouldBe 32L
    query.release()
    query.memory.usedBytes shouldBe 0L
    query.memory.highWaterBytes shouldBe 0L
  }

  "a memory account with a limit" should "reserve under the limit and report no limit by default" in {
    val unlimited = MemoryAccount(() => 10L, () => false, () => None)
    unlimited.memoryLimitBytes.isEmpty shouldBe true
    unlimited.reserve(1024L * 1024L) shouldBe 1024L * 1024L
    val limited = MemoryAccount(() => 10L, () => false, () => Some(100L))
    limited.memoryLimitBytes shouldBe Some(100L)
    limited.reserve(100L) shouldBe 100L
  }

  it should "fail a reservation that takes the accounted working set over the limit" in {
    val limited = MemoryAccount(() => 10L, () => false, () => Some(100L))
    limited.reserve(60L)
    val failed = intercept[MemoryLimitExceededException] {
      limited.reserve(60L)
    }
    failed.limitBytes shouldBe 100L
    failed.observedBytes shouldBe 120L
    failed.getMessage should include("120")
    failed.getMessage should include("100")
    failed shouldBe a[NonRetryable]
    // A refused reservation leaves the account exactly as it was; the exception still names the
    // would-be total (120) even though nothing was added.
    limited.usedBytes shouldBe 60L
    limited.reset()
    limited.usedBytes shouldBe 0L
  }

  it should "let a reservation down to exactly the limit through" in {
    val limited = MemoryAccount(() => 10L, () => false, () => Some(100L))
    limited.reserve(100L) shouldBe 100L
  }

  it should "leave the account unchanged after a refusal, including through withReservation" in {
    val limited = MemoryAccount(() => 10L, () => false, () => Some(100L))
    limited.reserve(60L)
    val _ = intercept[MemoryLimitExceededException] {
      limited.withReservation(60L)(42)
    }
    limited.usedBytes shouldBe 60L
    limited.highWaterBytes shouldBe 60L
    // A later reservation on the same account still works after the refusal.
    limited.reserve(40L) shouldBe 100L
    limited.usedBytes shouldBe 100L
    limited.highWaterBytes shouldBe 100L
  }

  it should "treat a negative reservation as zero and saturate near Long.MaxValue" in {
    val account = MemoryAccount(() => 10L, () => true, () => None)
    account.reserve(-5L) shouldBe 0L
    account.usedBytes shouldBe 0L
    account.reserve(Long.MaxValue - 5L) shouldBe Long.MaxValue - 5L
    // The next add saturates at Long.MaxValue instead of wrapping negative.
    account.reserve(10L) shouldBe Long.MaxValue
    account.usedBytes shouldBe Long.MaxValue
    account.highWaterBytes shouldBe Long.MaxValue
    account.shouldSpill(1L) shouldBe true
  }

  it should "saturate the whole account at Long.MaxValue without a limit" in {
    val account = MemoryAccount(() => 10L, () => true, () => None)
    account.reserve(Long.MaxValue) shouldBe Long.MaxValue
    account.reserve(1L) shouldBe Long.MaxValue
    account.usedBytes shouldBe Long.MaxValue
    account.highWaterBytes shouldBe Long.MaxValue
    account.release(Long.MaxValue)
    account.usedBytes shouldBe 0L
  }
