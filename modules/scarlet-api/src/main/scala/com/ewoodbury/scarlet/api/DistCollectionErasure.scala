package com.ewoodbury.scarlet.api

import com.ewoodbury.scarlet.core.*

/**
 * Package-private erasure points for [[DistCollection]] plan refinement. Kept out of the public
 * class and companion so moved method groups can share them without widening the public API.
 */
private[api] object DistCollectionErasure:

  /**
   * The single erasure point for key-value plan refinement. `Plan` is invariant, so the
   * `A =:= (K, V)` evidence cannot be applied substitutionally and the cast is required; it is
   * safe because every caller provides that evidence.
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  def kvPlan[A, K, V](plan: Plan[A])(using A =:= (K, V)): Plan[(K, V)] =
    plan.asInstanceOf[Plan[(K, V)]]

  /**
   * The erasure point for a wide-row plan. `Plan` is invariant, so `A =:= WideRow` cannot be
   * applied substitutionally. The cast is safe because every caller provides that evidence.
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  def widePlan[A](plan: Plan[A])(using A =:= WideRow): Plan[WideRow] =
    plan.asInstanceOf[Plan[WideRow]]
