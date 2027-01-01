package com.ewoodbury.scarlet.core

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.EngineConfig

class TestEngineConfig extends AnyFlatSpec with Matchers with BeforeAndAfterEach {

  private val originalConf = EngineConfig.get

  override def afterEach(): Unit = {
    EngineConfig.set(originalConf)
    ()
  }

  "EngineConfig" should "provide default fault tolerance configuration values" in {
    val conf = EngineConfig()

    conf.maxTaskRetries shouldBe 3
    conf.baseRetryDelayMs shouldBe 1000L
    conf.maxRetryDelayMs shouldBe 30000L
    conf.broadcastBuildBudgetBytes shouldBe 64L * 1024L * 1024L
    conf.spillEnabled shouldBe true // 1435: spill is on by default
    conf.spillBudgetBytes shouldBe 64L * 1024L * 1024L
    conf.spillDirectory shouldBe ""
    conf.spillMaxFiles shouldBe 1024
    conf.spillMaxBytes shouldBe 8L * 1024L * 1024L * 1024L
    conf.spillFanIn shouldBe 8
  }

  it should "reject a spill fan-in below 2" in {
    val caught = intercept[IllegalArgumentException] {
      val _ = EngineConfig().copy(spillFanIn = 1)
    }
    caught.getMessage should include("spillFanIn must be >= 2, got 1")
  }

  it should "reject non-positive sizes at construction" in {
    rejectsConf("defaultPartitions must be > 0, got 0") {
      EngineConfig(defaultPartitions = 0)
    }
    rejectsConf("threadPoolSize must be > 0, got 0") {
      EngineConfig(threadPoolSize = 0)
    }
    rejectsConf("sortSamplePerPartition must be > 0, got 0") {
      EngineConfig(sortSamplePerPartition = 0)
    }
    rejectsConf("sortMaxSample must be > 0, got 0") {
      EngineConfig(sortMaxSample = 0)
    }
    rejectsConf("columnarBatchSize must be > 0, got 0") {
      EngineConfig(columnarBatchSize = 0)
    }
    rejectsConf("spillMaxFiles must be > 0, got 0") {
      EngineConfig(spillMaxFiles = 0)
    }
    rejectsConf("spillMaxBytes must be > 0, got 0") {
      EngineConfig(spillMaxBytes = 0L)
    }
  }

  it should "reject negative budgets and retry settings" in {
    rejectsConf("broadcastJoinThreshold must be >= 0, got -1") {
      EngineConfig(broadcastJoinThreshold = -1L)
    }
    rejectsConf("broadcastBuildBudgetBytes must be >= 0, got -1") {
      EngineConfig(broadcastBuildBudgetBytes = -1L)
    }
    rejectsConf("maxTaskRetries must be >= 0, got -1") {
      EngineConfig(maxTaskRetries = -1)
    }
    rejectsConf("baseRetryDelayMs must be >= 0, got -1") {
      EngineConfig(baseRetryDelayMs = -1L)
    }
    rejectsConf("maxRetryDelayMs must be >= 0, got -1") {
      EngineConfig(maxRetryDelayMs = -1L)
    }
    rejectsConf("spillBudgetBytes must be >= 0, got -1") {
      EngineConfig(spillBudgetBytes = -1L)
    }
  }

  it should "accept the zero values existing tests rely on" in {
    val zeroed = EngineConfig(
      spillBudgetBytes = 0L,
      broadcastJoinThreshold = 0L,
      maxTaskRetries = 0,
    )

    zeroed.spillBudgetBytes shouldBe 0L
    zeroed.broadcastJoinThreshold shouldBe 0L
    zeroed.maxTaskRetries shouldBe 0
  }

  it should "re-run validation when a copy changes a field" in {
    val caught = intercept[IllegalArgumentException] {
      val _ = EngineConfig().copy(threadPoolSize = 0)
    }
    caught.getMessage should include("threadPoolSize must be > 0, got 0")
  }

  it should "keep the lowering trace off unless the value is 1" in {
    EngineConfig().traceLowering shouldBe false
    EngineConfig.traceEnabled(None) shouldBe false
    EngineConfig.traceEnabled(Some("1")) shouldBe true
    EngineConfig.traceEnabled(Some("true")) shouldBe false
    EngineConfig.traceEnabled(Some("0")) shouldBe false
  }

  it should "allow overriding fault tolerance configuration" in {
    val customConf = EngineConfig().copy(
      maxTaskRetries = 5,
      baseRetryDelayMs = 2000L,
      maxRetryDelayMs = 60000L,
    )

    EngineConfig.set(customConf)
    val retrieved = EngineConfig.get

    retrieved.maxTaskRetries shouldBe 5
    retrieved.baseRetryDelayMs shouldBe 2000L
    retrieved.maxRetryDelayMs shouldBe 60000L
  }

  it should "preserve existing configuration when setting new values" in {
    val customConf = EngineConfig().copy(
      defaultPartitions = 8,
      maxTaskRetries = 2,
    )

    EngineConfig.set(customConf)
    val retrieved = EngineConfig.get

    retrieved.defaultPartitions shouldBe 8
    retrieved.maxTaskRetries shouldBe 2
    retrieved.threadPoolSize shouldBe 4 // unchanged
  }

  it should "maintain thread-safe configuration access" in {
    val conf1 = EngineConfig().copy(maxTaskRetries = 10)
    val conf2 = EngineConfig().copy(maxTaskRetries = 20)

    // Test thread safety by setting different configurations
    EngineConfig.set(conf1)
    EngineConfig.get.maxTaskRetries shouldBe 10

    EngineConfig.set(conf2)
    EngineConfig.get.maxTaskRetries shouldBe 20
  }

  it should "validate configuration constraints" in {
    val defaultConf = EngineConfig()

    // Ensure retry configuration is reasonable
    defaultConf.maxTaskRetries should be >= 0
    defaultConf.maxTaskRetries should be <= 10 // reasonable upper bound

    defaultConf.baseRetryDelayMs should be > 0L
    defaultConf.maxRetryDelayMs should be >= defaultConf.baseRetryDelayMs
  }

  private def rejectsConf(message: String)(body: => EngineConfig): Unit = {
    val caught = intercept[IllegalArgumentException] {
      val _ = body
    }
    caught.getMessage should include(message)
  }
}
