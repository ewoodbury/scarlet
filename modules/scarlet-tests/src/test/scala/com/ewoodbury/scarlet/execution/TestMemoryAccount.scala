package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.ScarletConf

class TestMemoryAccount extends AnyFlatSpec with Matchers:

  "the default conf" should "keep spill off" in {
    ScarletConf.get.spillEnabled shouldBe false
    QueryContext.compatibility.memory.enabled shouldBe false
  }

  "a memory account" should "refuse to spill while spill is off, even over budget" in {
    val account = MemoryAccount(() => 10L, () => false)
    account.shouldSpill(100L) shouldBe false
    account.reserve(100L) shouldBe 100L
    account.shouldSpill(1L) shouldBe false
    account.usedBytes shouldBe 100L
    account.highWaterBytes shouldBe 100L
  }

  it should "spill only when enabled and used plus the estimate is over budget" in {
    val account = MemoryAccount(() => 10L, () => true)
    account.shouldSpill(10L) shouldBe false
    account.shouldSpill(11L) shouldBe true
    account.reserve(8L) shouldBe 8L
    account.shouldSpill(2L) shouldBe false
    account.shouldSpill(3L) shouldBe true
  }

  it should "restore used after a reservation and track the high water" in {
    val account = MemoryAccount(() => 100L, () => true)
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
