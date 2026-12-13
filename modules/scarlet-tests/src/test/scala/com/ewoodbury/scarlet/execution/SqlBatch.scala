package com.ewoodbury.scarlet.execution

import org.scalatest.{BeforeAndAfterEach, Suite}

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.{ScarletConf, WideRow}
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/** Batch 4, two threads, spill off. Suites that vary one flag call `base.copy`. */
trait SqlBatch extends BeforeAndAfterEach:
  this: Suite =>

  protected val original: ScarletConf = ScarletConf.get
  protected val base: ScarletConf =
    original.copy(
      columnarExecution = true,
      columnarBatchSize = 4,
      threadPoolSize = 2,
      defaultShufflePartitions = 2,
      spillEnabled = false,
    )

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(base)

  override def afterEach(): Unit =
    ScarletConf.set(original)
    ()

  /**
   * Run a statement columnar and plain; the plain rerun is the row oracle, the shape is what the
   * columnar plan lowered to, or `"none"` when it refused.
   */
  protected def both(
      statement: String,
      input: Map[String, DistCollection[WideRow]],
  ): (List[WideRow], List[WideRow], String) =
    def read(columnar: Boolean): (List[WideRow], String) =
      ScarletConf.set(base.copy(columnarExecution = columnar))
      Sql.run(statement, input) match
        case SqlResult.Rows(rows) =>
          val lowered = ColumnarPlanner.lower(rows.plan).map(_.shape).getOrElse("none")
          (rows.collect().toList, lowered)
        case SqlResult.Value(_, _) => fail("expected rows")
    val columnar = read(true)
    val plain = read(false)
    (columnar._1, plain._1, columnar._2)
