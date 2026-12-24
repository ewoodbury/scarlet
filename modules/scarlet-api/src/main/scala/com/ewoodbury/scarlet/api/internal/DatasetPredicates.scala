package com.ewoodbury.scarlet.api.internal

/**
 * String literal predicate. [[literals]] is the membership source: [[apply]] is final and tests an
 * immutable set built from that vector, so the planner and the row path cannot disagree. The
 * planner reads [[literals]] and does not call [[apply]].
 */
private[scarlet] final class DictionaryStringPredicate[A](
    val literals: Vector[String],
    ev: A =:= String,
) extends (A => Boolean):

  private val membership: Set[String] = literals.toSet

  final def apply(value: A): Boolean = membership.contains(ev(value))

/** Internal marker for a tuple-free predicate over one int join column. */
private[scarlet] trait IntJoinTriplePredicate[A] extends (A => Boolean):
  def selectedSlot: IntJoinTriplePredicate.Slot
  def keep(value: Int): Boolean

private[scarlet] object IntJoinTriplePredicate:
  enum Slot:
    case Key, LeftValue, RightValue
