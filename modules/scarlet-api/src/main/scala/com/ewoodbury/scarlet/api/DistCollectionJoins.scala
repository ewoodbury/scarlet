package com.ewoodbury.scarlet.api

import com.ewoodbury.scarlet.core.*

/**
 * Join transformations for [[DistCollection]]. Mixed into [[DistCollection]]; not a public type.
 */
private[scarlet] trait DistCollectionJoins[A]:
  self: DistCollection[A] =>

  /**
   * Inner join on one int or long column. The right side is the build. A known build count at or
   * under the broadcast threshold broadcasts. Anything else hashes. A null key is dropped. A null
   * payload stays. Output is every left column, then every right column except the key.
   */
  def joinColumns(right: DistCollection[WideRow], leftKey: Int, rightKey: Int)(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] = wideJoin(right, leftKey, rightKey, None, outer = false)

  /** Inner hash join on one int or long column. The right side is the build. */
  def hashJoinColumns(right: DistCollection[WideRow], leftKey: Int, rightKey: Int)(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] =
    wideJoin(right, leftKey, rightKey, Some(false), outer = false)

  /**
   * Broadcasts `right` as the build and probes this collection. The matched rows are the same
   * multiset as [[hashJoinColumns]].
   */
  def broadcastJoinColumns(right: DistCollection[WideRow], leftKey: Int, rightKey: Int)(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] =
    wideJoin(right, leftKey, rightKey, Some(true), outer = false)

  /**
   * Left outer join on one int or long column. The right side is the build. A known build count at
   * or under the broadcast threshold broadcasts. Anything else hashes. A null key is dropped. Each
   * unmatched left row is kept once. A missing partner is invalid. A stored zero stays present.
   */
  def leftJoinColumns(right: DistCollection[WideRow], leftKey: Int, rightKey: Int)(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] = wideJoin(right, leftKey, rightKey, None, outer = true)

  /** Left outer hash join on one int or long column. The right side is the build. */
  def hashLeftJoinColumns(right: DistCollection[WideRow], leftKey: Int, rightKey: Int)(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] =
    wideJoin(right, leftKey, rightKey, Some(false), outer = true)

  /**
   * Broadcasts `right` as the build and keeps unmatched rows of this collection. The rows are the
   * same multiset as [[hashLeftJoinColumns]].
   */
  def broadcastLeftJoinColumns(right: DistCollection[WideRow], leftKey: Int, rightKey: Int)(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] =
    wideJoin(right, leftKey, rightKey, Some(true), outer = true)

  private def wideJoin(
      right: DistCollection[WideRow],
      leftOrdinal: Int,
      rightOrdinal: Int,
      broadcast: Option[Boolean],
      outer: Boolean,
  )(using ev: A =:= WideRow): DistCollection[WideRow] =
    val leftPlan = DistCollectionErasure.widePlan(plan)
    requireJoinKey(leftPlan, leftOrdinal)
    requireJoinKey(right.plan, rightOrdinal)
    val left = JoinKey(leftOrdinal)
    val key = JoinKey(rightOrdinal)
    val joined = WideRel.join(leftPlan, right.plan) { (leftRel, rightRel) =>
      Rel.Join(leftRel, rightRel, left, key, broadcast, outer)
    }
    DistCollection(joined)

  /** Binary and uuid join keys refuse by name; other kinds keep their existing path. */
  private def requireJoinKey(plan: Plan[WideRow], ordinal: Int): Unit =
    WideFields.known(plan).foreach { fields =>
      fields.lift(ordinal).foreach { field =>
        field.kind match
          case ColumnKind.Binary | ColumnKind.Uuid =>
            throw new IllegalArgumentException(
              "wide join key must be int, long, decimal, date, timestamp, or time, " +
                s"found ${field.kind}",
            )
          case _ => ()
      }
    }

  /**
   * Transformation: Joins this collection with another collection by key, requiring a shuffle
   * operation. A null key is dropped on both sides and does not match, for every strategy. Returns
   * a new DistCollection representing the joined data. Does not trigger computation.
   */
  def join[K, V, W](other: DistCollection[(K, W)])(using
      ev: A =:= (K, V),
  ): DistCollection[(K, (V, W))] =
    DistCollection(
      TypedJoin.plan(DistCollectionErasure.kvPlan(plan), other.plan, JoinPlace.Inner, None),
    )

  /**
   * Transformation: Left-outer-joins this collection with another by key, requiring a shuffle.
   * Matching keys emit the cartesian product. A left row whose key is absent on the right is
   * emitted once with `None`. A null key never matches: a left null is kept with `None`, and a
   * right null matches nothing. Order is unspecified. The row executor always shuffle-hashes; a
   * strategy hint on the plan is ignored there. The columnar planner runs an int-pair left outer
   * join for an absent hint, a shuffle-hash hint, a broadcast hint, or an explicit sort-merge
   * hint. Returns a new DistCollection representing the joined data. Does not trigger computation.
   */
  def leftOuterJoin[K, V, W](other: DistCollection[(K, W)])(using
      ev: A =:= (K, V),
  ): DistCollection[(K, (V, Option[W]))] =
    DistCollection(
      TypedJoin.plan(DistCollectionErasure.kvPlan(plan), other.plan, JoinPlace.Left, None),
    )

  /**
   * Transformation: Right-outer-joins this collection with another by key, requiring a shuffle.
   * Matching keys emit the cartesian product. A right row whose key is absent on the left is
   * emitted once with `None`. A null key never matches: a right null is kept with `None`, and a
   * left null matches nothing. Order is unspecified. The row executor always shuffle-hashes; a
   * strategy hint on the plan is ignored there. The columnar planner runs an int-pair right outer
   * join for an absent hint, a shuffle-hash hint, a broadcast hint, or an explicit sort-merge
   * hint. Returns a new DistCollection representing the joined data. Does not trigger computation.
   */
  def rightOuterJoin[K, V, W](other: DistCollection[(K, W)])(using
      ev: A =:= (K, V),
  ): DistCollection[(K, (Option[V], W))] =
    DistCollection(
      TypedJoin.plan(DistCollectionErasure.kvPlan(plan), other.plan, JoinPlace.Right, None),
    )

  /**
   * Transformation: Full-outer-joins this collection with another by key, requiring a shuffle.
   * Matching keys emit the cartesian product with both values present. A key only on the left
   * emits each left row as `(Some, None)`. A key only on the right emits each right row as
   * `(None, Some)`. A null key never matches: each left null row is emitted once as
   * `(Some(v), None)`, and each right null row is emitted once as `(None, Some(w))`. Order is
   * unspecified. The row executor always shuffle-hashes; a strategy hint on the plan is ignored
   * there. The columnar planner runs an int-pair full outer join for an absent hint, a
   * shuffle-hash hint, a broadcast hint, or an explicit sort-merge hint. Returns a new
   * DistCollection representing the joined data. Does not trigger computation.
   */
  def fullOuterJoin[K, V, W](other: DistCollection[(K, W)])(using
      ev: A =:= (K, V),
  ): DistCollection[(K, (Option[V], Option[W]))] =
    DistCollection(
      TypedJoin.plan(DistCollectionErasure.kvPlan(plan), other.plan, JoinPlace.Full, None),
    )

  /**
   * Transformation: Joins this collection with another collection by key using shuffle-hash join.
   * A null key is dropped on both sides and does not match. Returns a new DistCollection
   * representing the joined data. Does not trigger computation.
   */
  def shuffleHashJoin[K, V, W](other: DistCollection[(K, W)])(using
      ev: A =:= (K, V),
  ): DistCollection[(K, (V, W))] =
    DistCollection(
      TypedJoin.plan(
        DistCollectionErasure.kvPlan(plan),
        other.plan,
        JoinPlace.Inner,
        Some(JoinHint.ShuffleHash),
      ),
    )

  /**
   * Transformation: Joins this collection with another collection by key using sort-merge join. A
   * null key is dropped on both sides before ordering and does not match. Returns a new
   * DistCollection representing the joined data. Does not trigger computation.
   */
  def sortMergeJoin[K, V, W](other: DistCollection[(K, W)])(using
      ev: A =:= (K, V),
  ): DistCollection[(K, (V, W))] =
    DistCollection(
      TypedJoin.plan(
        DistCollectionErasure.kvPlan(plan),
        other.plan,
        JoinPlace.Inner,
        Some(JoinHint.SortMerge),
      ),
    )

  /**
   * Transformation: Joins this collection with another collection by key using broadcast-hash
   * join. The result matches a shuffle-hash join in multiplicity, values, and null semantics.
   * Order is unspecified. Returns a new DistCollection representing the joined data. Does not
   * trigger computation.
   */
  def broadcastJoin[K, V, W](other: DistCollection[(K, W)])(using
      ev: A =:= (K, V),
  ): DistCollection[(K, (V, W))] =
    DistCollection(
      TypedJoin.plan(
        DistCollectionErasure.kvPlan(plan),
        other.plan,
        JoinPlace.Inner,
        Some(JoinHint.Broadcast),
      ),
    )

  /**
   * Sums the left value of an int inner join once per match, grouped by the join key.
   *
   * The plan stores the sum as a [[com.ewoodbury.scarlet.core.Rel.Aggregate]] over the wide
   * [[com.ewoodbury.scarlet.core.Rel.Join]] of the two pair scans, so the column path lowers it
   * onto the wide join and grouped sums SQL runs, and the per-side aggregates run on the int-key
   * group kernel. An explicit broadcast hint keeps the broadcast join; every other hint joins by
   * shuffle hash. A null key was already dropped by the join and never matches. A null left value
   * that matches adds as zero, and a group whose matched values were all null publishes the zero a
   * hand-written `toLong` unboxes to. A plan that is not an int inner join, and any kernel that
   * declines, stays on the row path.
   */
  def sumJoinLeft(using ev: A =:= (Int, (Int, Int))): DistCollection[(Int, Long)] =
    sumJoinColumn(JoinSumColumn.Left)

  /** Sums the right value of an int inner join once per match, grouped by the join key. */
  def sumJoinRight(using ev: A =:= (Int, (Int, Int))): DistCollection[(Int, Long)] =
    sumJoinColumn(JoinSumColumn.Right)

  private def sumJoinColumn(column: JoinSumColumn)(using
      ev: A =:= (Int, (Int, Int)),
  ): DistCollection[(Int, Long)] =
    plan match
      case Plan.RelOp(Rel.Join(_, _, _, _, _, false, JoinPlace.Inner, hint), sources)
          if sources.size == 2 =>
        val pair =
          Schema(
            Vector(
              ColumnField("k", ColumnKind.Int32),
              ColumnField("v", ColumnKind.Int32),
            ),
          )
        DistCollection(
          Plan.RelOp(
            Rel.Aggregate(
              Rel.Join(
                Rel.Scan(pair),
                Rel.Scan(pair),
                JoinKey(0),
                JoinKey(0),
                Option.when(hint.contains(JoinHint.Broadcast))(true),
                outer = false,
                JoinPlace.Wide,
                None,
              ),
              Vector(0),
              Vector(Measure.Sum(if column eq JoinSumColumn.Left then 1 else 2)),
              None,
            ),
            sources,
          ),
        )
      case _ =>
        DistCollection(
          TypedAggregate.reduce(Plan.MapOp(plan, new JoinSumProjection[A](column, ev)), LongSum),
        )

  /**
   * Transformation: Co-groups this collection with another collection by key, requiring a shuffle
   * operation. A null key is dropped on either side and does not form a group. Returns a new
   * DistCollection representing the co-grouped data. Does not trigger computation.
   */
  def cogroup[K, V, W](other: DistCollection[(K, W)])(using
      ev: A =:= (K, V),
  ): DistCollection[(K, (Iterable[V], Iterable[W]))] =
    DistCollection(Plan.CoGroupOp(DistCollectionErasure.kvPlan(plan), other.plan))
