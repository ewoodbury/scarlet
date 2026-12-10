package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.{JoinPlace, Plan, Rel, TypedJoin}

/** A typed [[Rel.Join]] or the join op tests still build. */
private[execution] object AsJoin:

  def unapply(plan: Plan[_]): Option[(Plan[_], Plan[_], Option[Plan.JoinStrategy])] =
    plan match
      case Plan.RelOp(Rel.Join(_, _, _, _, _, _, JoinPlace.Inner, hint), Vector(left, right)) =>
        Some((left, right, TypedJoin.strategy(hint)))
      case Plan.JoinOp(left, right, strategy) => Some((left, right, strategy))
      case _ => None

private[execution] object AsLeftJoin:

  def unapply(plan: Plan[_]): Option[(Plan[_], Plan[_], Option[Plan.JoinStrategy])] =
    plan match
      case Plan.RelOp(Rel.Join(_, _, _, _, _, _, JoinPlace.Left, hint), Vector(left, right)) =>
        Some((left, right, TypedJoin.strategy(hint)))
      case Plan.LeftOuterJoinOp(left, right, strategy) => Some((left, right, strategy))
      case _ => None

private[execution] object AsRightJoin:

  def unapply(plan: Plan[_]): Option[(Plan[_], Plan[_], Option[Plan.JoinStrategy])] =
    plan match
      case Plan.RelOp(Rel.Join(_, _, _, _, _, _, JoinPlace.Right, hint), Vector(left, right)) =>
        Some((left, right, TypedJoin.strategy(hint)))
      case Plan.RightOuterJoinOp(left, right, strategy) => Some((left, right, strategy))
      case _ => None

private[execution] object AsFullJoin:

  def unapply(plan: Plan[_]): Option[(Plan[_], Plan[_], Option[Plan.JoinStrategy])] =
    plan match
      case Plan.RelOp(Rel.Join(_, _, _, _, _, _, JoinPlace.Full, hint), Vector(left, right)) =>
        Some((left, right, TypedJoin.strategy(hint)))
      case Plan.FullOuterJoinOp(left, right, strategy) => Some((left, right, strategy))
      case _ => None
