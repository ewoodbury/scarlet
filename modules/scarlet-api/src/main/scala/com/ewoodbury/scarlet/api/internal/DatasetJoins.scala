package com.ewoodbury.scarlet.api.internal

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.internal.{JoinPlace, TypedJoin}

/**
 * Join transformations for [[Dataset]]. Mixed into [[Dataset]]; not a public type.
 */
private[scarlet] trait DatasetJoins[A]:
  self: Dataset[A] =>

  /**
   * Transformation: Joins this collection with another collection by key, requiring a shuffle
   * operation. A null key is dropped on both sides and does not match, for every strategy. Returns
   * a new Dataset representing the joined data. Does not trigger computation.
   */
  def join[K, V, W](other: Dataset[(K, W)])(using
      ev: A =:= (K, V),
  ): Dataset[(K, (V, W))] =
    DatasetHandles.make(
      TypedJoin.plan(
        DatasetErasure.kvPlan(DatasetHandles.plan(this)),
        DatasetHandles.plan(other),
        JoinPlace.Inner,
        None,
      ),
    )

  /**
   * Transformation: Left-outer-joins this collection with another by key, requiring a shuffle.
   * Matching keys emit the cartesian product. A left row whose key is absent on the right is
   * emitted once with `None`. A null key never matches: a left null is kept with `None`, and a
   * right null matches nothing. Order is unspecified. The row executor always shuffle-hashes; a
   * strategy hint on the plan is ignored there. The columnar planner runs an int-pair left outer
   * join for an absent hint, a shuffle-hash hint, a broadcast hint, or an explicit sort-merge
   * hint. Returns a new Dataset representing the joined data. Does not trigger computation.
   */
  def leftOuterJoin[K, V, W](other: Dataset[(K, W)])(using
      ev: A =:= (K, V),
  ): Dataset[(K, (V, Option[W]))] =
    DatasetHandles.make(
      TypedJoin.plan(
        DatasetErasure.kvPlan(DatasetHandles.plan(this)),
        DatasetHandles.plan(other),
        JoinPlace.Left,
        None,
      ),
    )

  /**
   * Transformation: Right-outer-joins this collection with another by key, requiring a shuffle.
   * Matching keys emit the cartesian product. A right row whose key is absent on the left is
   * emitted once with `None`. A null key never matches: a right null is kept with `None`, and a
   * left null matches nothing. Order is unspecified. The row executor always shuffle-hashes; a
   * strategy hint on the plan is ignored there. The columnar planner runs an int-pair right outer
   * join for an absent hint, a shuffle-hash hint, a broadcast hint, or an explicit sort-merge
   * hint. Returns a new Dataset representing the joined data. Does not trigger computation.
   */
  def rightOuterJoin[K, V, W](other: Dataset[(K, W)])(using
      ev: A =:= (K, V),
  ): Dataset[(K, (Option[V], W))] =
    DatasetHandles.make(
      TypedJoin.plan(
        DatasetErasure.kvPlan(DatasetHandles.plan(this)),
        DatasetHandles.plan(other),
        JoinPlace.Right,
        None,
      ),
    )

  /**
   * Transformation: Full-outer-joins this collection with another by key, requiring a shuffle.
   * Matching keys emit the cartesian product with both values present. A key only on the left
   * emits each left row as `(Some, None)`. A key only on the right emits each right row as
   * `(None, Some)`. A null key never matches: each left null row is emitted once as
   * `(Some(v), None)`, and each right null row is emitted once as `(None, Some(w))`. Order is
   * unspecified. The row executor always shuffle-hashes; a strategy hint on the plan is ignored
   * there. The columnar planner runs an int-pair full outer join for an absent hint, a
   * shuffle-hash hint, a broadcast hint, or an explicit sort-merge hint. Returns a new Dataset
   * representing the joined data. Does not trigger computation.
   */
  def fullOuterJoin[K, V, W](other: Dataset[(K, W)])(using
      ev: A =:= (K, V),
  ): Dataset[(K, (Option[V], Option[W]))] =
    DatasetHandles.make(
      TypedJoin.plan(
        DatasetErasure.kvPlan(DatasetHandles.plan(this)),
        DatasetHandles.plan(other),
        JoinPlace.Full,
        None,
      ),
    )
