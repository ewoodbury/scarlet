package com.ewoodbury.scarlet.sql.internal

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.BatchFold
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, Optimize, Plan, WideRel}
import com.ewoodbury.scarlet.sql.QueryResult

/**
 * Keeps the relational plan SQL already built and simplifies it when
 * [[com.ewoodbury.scarlet.core.internal.EngineConfig.optimize]] is on.
 *
 * The attached plan is that [[Rel]] plus its scans. Execution lowers it straight into
 * [[com.ewoodbury.scarlet.execution.Executor]]. A scalar is computed on [[prepare]] so the long
 * and the attached plan see the same tree.
 */
private[sql] object SqlBind:

  /**
   * The rows a scalar aggregate should read.
   * [[com.ewoodbury.scarlet.core.internal.EngineConfig.optimize]] simplifies the plan first.
   */
  private[sql] def prepare(rows: Dataset[Row]): Dataset[Row] =
    BatchFold.bind()
    if !EngineConfig.get.optimize then rows
    else
      val (rel, sources) = WideRel.of(rows.plan)
      val simplified = Optimize.simplify(rel)
      if simplified == rel then rows
      else DatasetPlans(Plan.RelOp(simplified, sources))

  def apply(result: QueryResult): QueryResult =
    result match
      case QueryResult.Rows(rows) => QueryResult.Rows(DatasetPlans(rebuild(rows.plan)))
      case QueryResult.Value(value, rows) =>
        QueryResult.Value(value, DatasetPlans(rebuild(rows.plan)))

  private def rebuild(plan: Plan[Row]): Plan[Row] =
    BatchFold.bind()
    val (bound, sources) = WideRel.of(plan)
    val cache = WideRel.simplifyCacheOf(plan)
    val rel = if EngineConfig.get.optimize then Optimize.simplify(bound, cache) else bound
    Plan.RelOp(rel, sources, cache)
