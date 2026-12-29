package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class TestAllocGcMetrics extends AnyFlatSpec with Matchers:

  "allocatedBytes" should "grow when a large array is allocated" in {
    val before = AllocGcMetrics.allocatedBytes()
    assume(before.isDefined, "thread allocation measurement is unavailable")
    val held = new Array[Byte](1024 * 1024)
    val _ = held(0)
    val after = AllocGcMetrics.allocatedBytes()
    after.get should be > before.get
  }

  "GcPauseTracker" should "start and stop without leaking listeners" in {
    val tracker = new AllocGcMetrics.GcPauseTracker()
    tracker.start()
    val _ = new Array[Byte](1024)
    System.gc()
    tracker.stop()
    tracker.stop()
    val (pauses, maxGcMs) = tracker.snapshot()
    pauses should be >= 0L
    maxGcMs should be >= 0.0
  }

  "DuckDbProfile.show" should "append the alloc and GC columns after gcPct" in {
    val row = DuckDbProfile.Timed(
      "Q1",
      "10.0",
      "5.0",
      "2.0",
      "scan",
      "match",
      "1.50",
      "3.0%",
      "12.34",
      "2",
      "1.5",
      "999",
      "2048",
      "",
    )
    val parts = DuckDbProfile.show(row).split("\t", -1)
    parts.length shouldBe DuckDbProfile.columnsHeader.split("\t").length
    parts(8) shouldBe "12.34"
    parts(9) shouldBe "2"
    parts(10) shouldBe "1.5"
    parts(11) shouldBe "999"
    parts(12) shouldBe "2048"
    parts(13) shouldBe ""
  }
