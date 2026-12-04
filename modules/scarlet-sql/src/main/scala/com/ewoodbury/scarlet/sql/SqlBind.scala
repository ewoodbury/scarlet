package com.ewoodbury.scarlet.sql

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * Reads a converted statement as [[Rel]] and rebuilds the wide plan from that [[Rel]].
 *
 * [[ScarletConf.sqlRel]] is on by default. When it is off this returns the original result. When
 * it is on, the rebuilt plan reads back as the same [[Rel]]. [[ScarletConf.optimize]] simplifies
 * that [[Rel]] first. Execution is still [[ColumnLower]] and
 * [[com.ewoodbury.scarlet.execution.ColumnStage]].
 *
 * A scalar is computed on [[prepare]] so the long and the plan see the same simplified tree.
 */
private[sql] object SqlBind:

  /** The rows a scalar aggregate should read. Both flags on simplify the plan first. */
  private[sql] def prepare(rows: DistCollection[WideRow]): DistCollection[WideRow] =
    if !ScarletConf.get.sqlRel || !ScarletConf.get.optimize then rows
    else
      RelOf.fromWide(rows.plan) match
        case None => rows
        case Some(rel) =>
          val simplified = Optimize.simplify(rel)
          if simplified == rel then rows
          else DistCollection(PlanOf.fromRel(simplified, PlanOf.sources(rows.plan)))

  def apply(result: SqlResult): SqlResult =
    if !ScarletConf.get.sqlRel then result
    else
      result match
        case SqlResult.Rows(rows) => SqlResult.Rows(DistCollection(rebuild(rows.plan)))
        case SqlResult.Value(value, plan) => SqlResult.Value(value, rebuild(plan))

  private def rebuild(plan: Plan[WideRow]): Plan[WideRow] =
    val bound = RelOf
      .fromWide(plan)
      .getOrElse(
        throw new IllegalArgumentException("sql did not bind to Rel"),
      )
    val rel = if ScarletConf.get.optimize then Optimize.simplify(bound) else bound
    val rebuilt = PlanOf.fromRel(rel, PlanOf.sources(plan))
    val again = RelOf
      .fromWide(rebuilt)
      .getOrElse(
        throw new IllegalArgumentException("rebuilt plan did not read as Rel"),
      )
    if again != rel then throw new IllegalArgumentException("rel round trip disagreed")
    rebuilt
