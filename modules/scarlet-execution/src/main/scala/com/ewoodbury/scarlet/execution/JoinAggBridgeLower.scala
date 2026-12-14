package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.{JoinAggBridge, LongSum}
import com.ewoodbury.scarlet.core.{Optimize, Plan}

/**
 * Lowers the typed join-then-sum to [[PhysicalOp.JoinAggBridge]] when
 * [[com.ewoodbury.scarlet.core.ScarletConf.joinAggBridge]] is on and [[JoinAggBridge.rewrite]]
 * accepts the plan.
 *
 * The marker carries `Optimize.simplify` of the rewritten tree and the two side plans. It runs
 * nothing: [[JoinAggBridgeRun]] runs each side plan and the wide tree at the action. With the flag
 * off this returns [[scala.None]] before reading the plan, so [[JoinProbeAggregate]] and
 * [[PlanAggregate]] keep every shape exactly as today.
 */
@SuppressWarnings(Array("org.wartremover.warts.Any"))
private[execution] object JoinAggBridgeLower:

  def lower(plan: Plan[_], reduce: Any): Option[PhysicalOp] =
    if (!PhysicalPlanner.activeConf.joinAggBridge) then None
    else
      reduce match
        case LongSum =>
          JoinAggBridge.rewrite(plan).map { (rel, sides) =>
            PhysicalOp.JoinAggBridge(Optimize.simplify(rel), sides)
          }
        case _ => None
