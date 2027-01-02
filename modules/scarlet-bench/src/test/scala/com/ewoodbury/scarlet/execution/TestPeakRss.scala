package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Paths}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class TestPeakRss extends AnyFlatSpec with Matchers:

  "parse" should "read the VmHWM value in KiB" in {
    val text = "Name:\tjava\nVmRSS:\t  100 kB\nVmHWM:\t  2048 kB\nVmPeak:\t  2048 kB\n"
    PeakRss.parse(text) shouldBe Some(2048L)
  }

  it should "return None when VmHWM is absent or malformed" in {
    PeakRss.parse("Name:\tjava\nVmRSS:\t  100 kB\n") shouldBe (None: Option[Long])
    PeakRss.parse("VmHWM:\t  not-a-number kB\n") shouldBe (None: Option[Long])
  }

  "parseReported" should "read the child process line" in {
    PeakRss.parseReported("noise\nDUCK_PEAK_KB=4096\n") shouldBe Some(4096L)
    PeakRss.parseReported("DUCK_PEAK_KB=\n") shouldBe (None: Option[Long])
  }

  "peakKb" should "read this process or report None where /proc is unavailable" in {
    PeakRss.peakKb() match
      case Some(kb) => kb should be > 0L
      case None => succeed
  }

  "heapPeakKb" should "be a non-negative figure after a reset" in {
    PeakRss.resetHeapPeak()
    val held = new Array[Byte](1024 * 1024)
    (0 until held.length by 4096).foreach(index => held(index) = 1.toByte)
    PeakRss.heapPeakKb() should be >= 0L
  }

  "PoolPeak" should "sample a non-negative peak and stop cleanly" in {
    val sampler = new PeakRss.PoolPeak
    sampler.start()
    sampler.stop()
    sampler.peakKb() should be >= 0L
  }

  "jarNote" should "sum only scarlet jars that exist" in {
    val dir = Files.createTempDirectory("peak-jars")
    val jar = dir.resolve("scarlet-core.jar")
    Files.writeString(jar, "x")
    val missing = dir.resolve("scarlet-missing.jar")
    PeakRss.jarNote(
      Seq(jar.toString, missing.toString, dir.resolve("other.txt").toString),
    ) shouldBe
      s"packagedJars=scarlet-core.jar=${Files.size(jar)}"
    PeakRss.jarNote(Seq(dir.resolve("notes.txt").toString)) shouldBe "packagedJars=none"
    Files.deleteIfExists(jar)
    Files.deleteIfExists(dir)
  }

  "parseFreshReported" should "read the fresh-process peak and heap lines" in {
    PeakRss.parseFreshReported(
      "SUITE tpch\nSCARLET_PEAK_KB=4096\nSCARLET_HEAP_KB=2048\n",
    ) shouldBe Some((4096L, 2048L))
    PeakRss.parseFreshReported("SCARLET_PEAK_KB=\nSCARLET_HEAP_KB=2048\n") shouldBe (
      None: Option[(Long, Long)]
    )
    PeakRss.parseFreshReported("no lines") shouldBe (None: Option[(Long, Long)])
  }

  "freshPeakWanted" should "require PROFILE_FRESH_PEAK=1 and a data suite" in {
    assume(sys.env.get("PROFILE_FRESH_PEAK").forall(_.trim != "1"))
    PeakRss.freshPeakWanted("tpch") shouldBe false
    PeakRss.freshPeakWanted("embedded") shouldBe false
  }

  "scarletFreshPeak" should "return None when fresh peaks are off" in {
    assume(sys.env.get("PROFILE_FRESH_PEAK").forall(_.trim != "1"))
    val settings = DuckDbProfile.Settings(
      threads = 1,
      warmup = 0,
      rounds = 1,
      hits = 1,
      scale = 1.0,
      part = "tpch",
      query = "Q1",
      jfrDir = "",
      dir = Paths.get("."),
    )
    PeakRss.scarletFreshPeak("tpch", "Q1", settings) shouldBe (None: Option[(Long, Long)])
  }

  "duckPeakText" should "stay empty unless PROFILE_DUCK_PEAK is 1" in {
    assume(sys.env.get("PROFILE_DUCK_PEAK").forall(_.trim != "1"))
    val settings = DuckDbProfile.Settings(
      threads = 1,
      warmup = 0,
      rounds = 1,
      hits = 1,
      scale = 1.0,
      part = "tpch",
      query = "Q1",
      jfrDir = "",
      dir = Paths.get("."),
    )
    PeakRss.duckPeakText("tpch", "select 1", settings) shouldBe ""
  }

  "DuckDbProfile.show" should "label the process peak separately from the per-query heap" in {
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
      "4096",
    )
    val parts = DuckDbProfile.show(row).split("\t", -1)
    val header = DuckDbProfile.columnsHeader.split("\t", -1)
    parts.length shouldBe header.length
    header.lift(11) shouldBe Some("processPeakKb")
    header.lift(12) shouldBe Some("queryHeapKb")
    header.lift(13) shouldBe Some("duckPeakKb")
    header.lift(14) shouldBe Some("queryPoolKb")
    parts.lift(11) shouldBe Some("999")
    parts.lift(12) shouldBe Some("2048")
    parts.lift(13) shouldBe Some("4096")
  }
