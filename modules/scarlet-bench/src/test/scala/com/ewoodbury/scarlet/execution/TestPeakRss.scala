package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class TestPeakRss extends AnyFlatSpec with Matchers:

  "parse" should "read the VmHWM value in KiB" in {
    PeakRss.parse("Name:\tjava\nVmRSS:\t  100 kB\nVmHWM:\t  2048 kB\nVmPeak:\t  2048 kB\n") shouldBe Some(
      2048L,
    )
  }

  it should "return None when VmHWM is absent or malformed" in {
    PeakRss.parse("Name:\tjava\nVmRSS:\t  100 kB\n") shouldBe (None: Option[Long])
    PeakRss.parse("VmHWM:\t  not-a-number kB\n") shouldBe (None: Option[Long])
  }

  "peakKb" should "read this process or report None where /proc is unavailable" in {
    PeakRss.peakKb() match
      case Some(kb) => kb should be > 0L
      case None => assume(false, "/proc/<pid>/status is unavailable on this host")
  }

  "DuckDbProfile.show" should "append peakRssKb after maxGcMs" in {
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
      "123456",
    )
    val parts = DuckDbProfile.show(row).split("\t")
    parts.length shouldBe DuckDbProfile.columnsHeader.split("\t").length
    parts(11) shouldBe "123456"
  }
