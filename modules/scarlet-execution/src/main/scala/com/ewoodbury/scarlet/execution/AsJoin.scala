package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.internal.{JoinPlace, Plan, Rel, TypedJoin}

/** A typed [[Rel.Join]]. A wide join does not match. */
private[execution] object AsJoin:

  def unapply(plan: Plan[?]): Option[(Plan[?], Plan[?], Option[Plan.JoinStrategy])] =
    plan match
      case Plan.RelOp(Rel.Join(_, _, _, _, _, _, JoinPlace.Inner, hint), Vector(left, right), _) =>
        Some((left, right, TypedJoin.strategy(hint)))
      case _ => None

private[execution] object AsLeftJoin:

  def unapply(plan: Plan[?]): Option[(Plan[?], Plan[?], Option[Plan.JoinStrategy])] =
    plan match
      case Plan.RelOp(Rel.Join(_, _, _, _, _, _, JoinPlace.Left, hint), Vector(left, right), _) =>
        Some((left, right, TypedJoin.strategy(hint)))
      case _ => None

private[execution] object AsRightJoin:

  def unapply(plan: Plan[?]): Option[(Plan[?], Plan[?], Option[Plan.JoinStrategy])] =
    plan match
      case Plan.RelOp(Rel.Join(_, _, _, _, _, _, JoinPlace.Right, hint), Vector(left, right), _) =>
        Some((left, right, TypedJoin.strategy(hint)))
      case _ => None

private[execution] object AsFullJoin:

  def unapply(plan: Plan[?]): Option[(Plan[?], Plan[?], Option[Plan.JoinStrategy])] =
    plan match
      case Plan.RelOp(Rel.Join(_, _, _, _, _, _, JoinPlace.Full, hint), Vector(left, right), _) =>
        Some((left, right, TypedJoin.strategy(hint)))
      case _ => None

/** A typed join and the place it names. A wide join does not match. */
private[execution] object AsPlaced:

  def unapply(
      plan: Plan[?],
  ): Option[(PlanJoin.Place, Plan[?], Plan[?], Option[Plan.JoinStrategy])] = plan match
    case AsJoin(left, right, strategy) =>
      Some((PlanJoin.Place.Inner, left, right, strategy))
    case AsLeftJoin(left, right, strategy) =>
      Some((PlanJoin.Place.Left, left, right, strategy))
    case AsRightJoin(left, right, strategy) =>
      Some((PlanJoin.Place.Right, left, right, strategy))
    case AsFullJoin(left, right, strategy) =>
      Some((PlanJoin.Place.Full, left, right, strategy))
    case _ => None
