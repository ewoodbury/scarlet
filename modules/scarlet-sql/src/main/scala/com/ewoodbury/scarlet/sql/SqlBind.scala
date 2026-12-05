package com.ewoodbury.scarlet.sql

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * Keeps the relational plan SQL already built and simplifies it when [[ScarletConf.optimize]] is
 * on.
 *
 * The attached plan is that [[Rel]] plus its scans. Execution lowers it straight into
 * [[com.ewoodbury.scarlet.execution.ColumnStage]]. A scalar is computed on [[prepare]] so the long
 * and the attached plan see the same tree.
 */
private[sql] object SqlBind:

  /**
   * The rows a scalar aggregate should read. [[ScarletConf.optimize]] simplifies the plan first.
   */
  private[sql] def prepare(rows: DistCollection[WideRow]): DistCollection[WideRow] =
    if !ScarletConf.get.optimize then rows
    else
      WideRel.of(rows.plan) match
        case None => rows
        case Some((rel, sources)) =>
          val simplified = Optimize.simplify(rel)
          if simplified == rel then rows
          else DistCollection(Plan.RelOp(simplified, sources))

  def apply(result: SqlResult): SqlResult =
    result match
      case SqlResult.Rows(rows) => SqlResult.Rows(DistCollection(rebuild(rows.plan)))
      case SqlResult.Value(value, plan) => SqlResult.Value(value, rebuild(plan))

  private def rebuild(plan: Plan[WideRow]): Plan[WideRow] =
    val (bound, sources) = WideRel.of(plan).getOrElse {
      throw new IllegalArgumentException("sql did not bind to Rel")
    }
    val rel = if ScarletConf.get.optimize then Optimize.simplify(bound) else bound
    Plan.RelOp(rel, sources)
