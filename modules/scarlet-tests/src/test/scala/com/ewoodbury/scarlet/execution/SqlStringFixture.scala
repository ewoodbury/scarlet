package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.EngineConfig

/**
 * Shared configuration for the SQL string-function case tables. Each table keeps the expected rows
 * and refusal text of the suite it replaced. `check` still compares optimize on, optimize off, the
 * row path, and DuckDB.
 */
trait SqlStringFixture
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with SqlQueryCheck:

  private val original = EngineConfig.get

  protected val base: EngineConfig = original.copy(
    columnarExecution = true,
    columnarBatchSize = 4,
    threadPoolSize = 2,
    defaultPartitions = 2,
    spillEnabled = false,
  )

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(base)

  override def afterEach(): Unit =
    EngineConfig.set(original)
    ()
