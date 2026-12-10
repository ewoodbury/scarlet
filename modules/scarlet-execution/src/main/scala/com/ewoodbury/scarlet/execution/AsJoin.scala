package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.Plan

/**
 * A typed [[com.ewoodbury.scarlet.core.Rel.Join]] or the join op tests still build.
 *
 * Recognizers keep matching one shape. [[JoinLowering.legacy]] turns the rel into that op.
 */
private[execution] object AsJoin:

  def unapply(plan: Plan[_]): Option[(Plan[_], Plan[_], Option[Plan.JoinStrategy])] =
    JoinLowering.legacy(plan) match
      case Plan.JoinOp(left, right, strategy) => Some((left, right, strategy))
      case _ => None

private[execution] object AsLeftJoin:

  def unapply(plan: Plan[_]): Option[(Plan[_], Plan[_], Option[Plan.JoinStrategy])] =
    JoinLowering.legacy(plan) match
      case Plan.LeftOuterJoinOp(left, right, strategy) => Some((left, right, strategy))
      case _ => None

private[execution] object AsRightJoin:

  def unapply(plan: Plan[_]): Option[(Plan[_], Plan[_], Option[Plan.JoinStrategy])] =
    JoinLowering.legacy(plan) match
      case Plan.RightOuterJoinOp(left, right, strategy) => Some((left, right, strategy))
      case _ => None

private[execution] object AsFullJoin:

  def unapply(plan: Plan[_]): Option[(Plan[_], Plan[_], Option[Plan.JoinStrategy])] =
    JoinLowering.legacy(plan) match
      case Plan.FullOuterJoinOp(left, right, strategy) => Some((left, right, strategy))
      case _ => None
