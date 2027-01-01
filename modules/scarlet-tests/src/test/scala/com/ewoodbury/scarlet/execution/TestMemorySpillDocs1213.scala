package com.ewoodbury.scarlet.execution

import java.nio.file.Paths

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.SpillStore
import com.ewoodbury.scarlet.core.QueryOptions
import com.ewoodbury.scarlet.core.internal.EngineConfig

/**
 * Assignment 1213: docs/MEMORY-AND-SPILL.md checked against the code. The spill defaults and
 * setting names are read from `EngineConfig`, the memory-limit parsing and default from
 * `MemoryPool`, and the spill store's default directory from `SpillStore`. No memory or spill code
 * is edited here.
 */
final class TestMemorySpillDocs1213 extends AnyFlatSpec with Matchers:

  "the spill defaults" should "match docs/MEMORY-AND-SPILL.md" in {
    val conf = new EngineConfig()
    conf.spillEnabled shouldBe true // 1435: spill is on by default
    conf.spillBudgetBytes shouldBe 64L * 1024L * 1024L
    conf.spillDirectory shouldBe ""
    conf.spillMaxFiles shouldBe 1024
    conf.spillMaxBytes shouldBe 8L * 1024L * 1024L * 1024L
    conf.spillFanIn shouldBe 8
  }

  "the spill setting validation" should "reject the values the page names" in {
    an[IllegalArgumentException] should be thrownBy new EngineConfig(spillFanIn = 1)
    an[IllegalArgumentException] should be thrownBy new EngineConfig(spillMaxFiles = 0)
    an[IllegalArgumentException] should be thrownBy new EngineConfig(spillMaxBytes = 0L)
    an[IllegalArgumentException] should be thrownBy new EngineConfig(spillBudgetBytes = -1L)
    noException should be thrownBy new EngineConfig(spillBudgetBytes = 0L)
  }

  "the spill store default directory" should "be java.io.tmpdir/scarlet-spill" in {
    SpillStore.directory(new EngineConfig()) shouldBe
      Paths.get(System.getProperty("java.io.tmpdir"), "scarlet-spill")
  }

  "the memory limit property" should "be scarlet.memory.limit" in {
    MemoryPool.Property shouldBe "scarlet.memory.limit"
  }

  "the memory limit parsing" should "accept shares and binary sizes" in {
    MemoryPool.limitOf("60%", 1000L) shouldBe 600L
    MemoryPool.limitOf("50%", 1000L) shouldBe 500L
    MemoryPool.limitOf("4g", 1L << 32) shouldBe 4L << 30
    MemoryPool.limitOf("512m", 1L << 30) shouldBe 512L << 20
    MemoryPool.limitOf("1024k", 1L << 21) shouldBe 1024L << 10
    MemoryPool.limitOf("  60%  ", 1000L) shouldBe 600L
  }

  "the memory limit parsing" should "refuse zero, over-heap, and unparseable values" in {
    an[IllegalArgumentException] should be thrownBy MemoryPool.limitOf("0%", 1000L)
    an[IllegalArgumentException] should be thrownBy MemoryPool.limitOf("200%", 1000L)
    an[IllegalArgumentException] should be thrownBy MemoryPool.limitOf("4g", 1000L)
    an[IllegalArgumentException] should be thrownBy MemoryPool.limitOf("bogus", 1000L)
    an[IllegalArgumentException] should be thrownBy MemoryPool.limitOf("", 1000L)
  }

  "the default QueryOptions" should "set no per-query memory limit" in {
    QueryOptions.default.memoryLimitBytes shouldBe (None: Option[Long])
    QueryOptions(memoryLimitBytes = Some(1L)).memoryLimitBytes shouldBe Some(1L)
    an[IllegalArgumentException] should be thrownBy QueryOptions(memoryLimitBytes = Some(0L))
  }
