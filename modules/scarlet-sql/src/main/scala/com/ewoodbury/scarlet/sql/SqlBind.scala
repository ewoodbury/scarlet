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
 * A [[SqlResult.Value]] is computed in [[SqlConvert]] before this bind. The rebuilt plan is
 * attached and is not executed for that long. Routing the scalar through the rebuilt plan would
 * re-run the count or fold and is not done here.
 */
private[sql] object SqlBind:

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
