package com.ewoodbury.scarlet.execution

import org.scalatest.{BeforeAndAfterEach, Suite}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** Batch 4, two threads, spill off. Suites that vary one flag call `base.copy`. */
trait SqlBatch extends BeforeAndAfterEach:
  this: Suite =>

  protected val original: EngineConfig = EngineConfig.get
  protected val base: EngineConfig =
    original.copy(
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

  /** One named table `t` over `columns`, split into `partitions` partitions. */
  protected def table(partitions: Int)(columns: WideInput*): Map[String, Dataset[Row]] =
    Map("t" -> DatasetPlans.ofColumns(columns.toVector, partitions))

  /**
   * Run a statement columnar and plain; the plain rerun is the row oracle, the shape is what the
   * columnar plan lowered to, or `"none"` when it refused.
   */
  protected def both(
      statement: String,
      input: Map[String, Dataset[Row]],
  ): (List[Row], List[Row], String) =
    def read(columnar: Boolean): (List[Row], String) =
      EngineConfig.set(base.copy(columnarExecution = columnar))
      Sql.run(statement, input) match
        case QueryResult.Rows(rows) =>
          val lowered = PhysicalPlanner.lower(rows.plan).map(_.shape).getOrElse("none")
          (rows.collect().toList, lowered)
        case QueryResult.Value(Some(_), _) => fail("expected rows")
        case QueryResult.Value(None, _) => fail("expected a scalar value")
    val columnar = read(true)
    val plain = read(false)
    (columnar._1, plain._1, columnar._2)
