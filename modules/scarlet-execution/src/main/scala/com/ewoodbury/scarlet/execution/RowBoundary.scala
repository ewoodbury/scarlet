package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicLong

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * The one row/column boundary: a row operator over a columnar child.
 *
 * This is not a kernel and it does not build a [[PhysicalOp]]. Decode is [[Executor.act]] of the
 * child. A `null Int32` pair is a [[ColumnarFallback]], so `tryRun` returns `None`. A user
 * [[IllegalArgumentException]] from a lambda propagates. There are three entry families, and they
 * share the decode, the row compare and [[RowCells]]:
 *
 *   - Decoded child (`flatMap`, `flatMapValues`, `sortBy`, `map`, `mapValues`, `cogroup`): a
 *     numeric array source has no null cell, so a successful decode is kept without running that
 *     child again. A boxed source, a string source, or a join still compares the decode with the
 *     row executor, in order. A disagreement is [[scala.None]], and the caller runs the original
 *     plan on rows. Untyped `sortBy` sorts the kept partitions with the row scheduler; typed sorts
 *     stay on their kernels. `cogroup` decodes each child on its own. A refused `map` or
 *     `mapValues` uses this decode only after `tryRun` refused the whole map.
 *   - [[joinOneSide]]: a join where exactly one child lowers. That side is decoded and the join
 *     runs on the row executor. There is no hash join of one columnar side and one row side. A
 *     side whose decoded multiset differs from the row executor's is [[scala.None]].
 *   - [[afterMiss]] and [[tail]]: `mapPartitions`, and `take`/`count` after the columnar actions
 *     miss. The plan is split here rather than wrapped in `MapPartitionsOp`: the wrapper does not
 *     lower, and a row run of it publishes no child batch. A bare source is the stored rows and is
 *     not decoded. A non-source child is kept only when every decoded partition equals the row
 *     executor's partition, in order; otherwise it runs on rows.
 *
 * [[childOracleRunsForTest]] counts the decoded-child compare. A numeric array child must not
 * increment it. A boxed child that still decodes must. That compare runs the child twice: once on
 * the columnar path and once on the row executor.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Equals",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.Product",
    "org.wartremover.warts.Throw",
  ),
)
private[execution] object RowBoundary:

  private val childOracleRuns = new AtomicLong

  /** Times the row executor re-ran a decoded child. A numeric array child stays at zero. */
  private[execution] def childOracleRunsForTest: Long = childOracleRuns.get()

  /** Test hook. Production does not call this. */
  private[execution] def resetChildOracleRunsForTest(): Unit = childOracleRuns.set(0L)

  private def noteChildOracle(): Unit =
    val updated = childOracleRuns.incrementAndGet()
    if updated < 0L then throw new IllegalStateException("oracle count wrapped")

  /** `flatMap` over a child whose decoded partitions are kept. */
  def flatMap[A, B](
      source: Plan[A],
      f: A => IterableOnce[B],
      query: QueryContext,
  ): Option[Seq[Partition[B]]] =
    matched(source, query).map(parts => parts.map(part => Partition(applyOnce(part.data, f))))

  /** `flatMapValues` over a decoded child. The value function runs on the decoded pairs. */
  def flatMapValues[K, V, B](
      source: Plan[(K, V)],
      f: V => IterableOnce[B],
      query: QueryContext,
  ): Option[Seq[Partition[(K, B)]]] =
    matched(source, query).map(parts => parts.map(part => Partition(applyValues(part.data, f))))

  /**
   * Untyped `sortBy` over a decoded child. The row scheduler sorts a source of those partitions,
   * so the order is the row `sortBy` order. This does not call [[PlanSort]].
   */
  def sortBy[A, B](
      source: Plan[A],
      keyFunc: A => B,
      ordering: Ordering[B],
      query: QueryContext,
  ): Option[Seq[Partition[A]]] =
    matched(source, query).map { parts =>
      runRow(Plan.SortByOp(Plan.Source(parts), keyFunc, ordering), query)
    }

  /** `map` over a decoded child, after [[Executor.act]] refused the whole map. */
  def map[A, B](
      source: Plan[A],
      f: A => B,
      query: QueryContext,
  ): Option[Seq[Partition[B]]] =
    matched(source, query).map(parts => parts.map(part => Partition(applyMap(part.data, f))))

  /** `mapValues` over a decoded child. The value function runs on the decoded pairs. */
  def mapValues[K, V, B](
      source: Plan[(K, V)],
      f: V => B,
      query: QueryContext,
  ): Option[Seq[Partition[(K, B)]]] =
    matched(source, query).map(parts => parts.map(part => Partition(applyMapValues(part.data, f))))

  /**
   * `cogroup` over children decoded on their own.
   *
   * A child that matches becomes a source of those partitions. A child that does not lower stays
   * that plan, and the row cogroup executes it. A null mismatch, or a decode that throws, is
   * [[scala.None]] for the whole cogroup. This is not a join.
   */
  def cogroup[K, V, W](
      left: Plan[(K, V)],
      right: Plan[(K, W)],
      query: QueryContext,
  ): Option[Seq[Partition[(K, (Iterable[V], Iterable[W]))]]] =
    val leftSide = childOf(left, query)
    val rightSide = childOf(right, query)
    (leftSide, rightSide) match
      case (Child.Disagree(), _) | (_, Child.Disagree()) => None
      case _ if !ready(leftSide) && !ready(rightSide) => None
      case _ =>
        Some(runRow(Plan.CoGroupOp(asPlan(leftSide), asPlan(rightSide)), query))

  /**
   * A join whose children are not both lowered. Exactly one child lowers; that side is decoded,
   * checked as a multiset against the row executor, and the join runs on rows over those rows.
   * [[scala.None]] when neither or both sides lower, the decode is refused, or the multiset
   * differs (a lowered `filterKeys` can drop a null the row executor keeps). A present-key side
   * still publishes its batches before the row join.
   */
  def joinOneSide[A](plan: Plan[A], query: QueryContext): Option[Seq[Partition[A]]] =
    oneSide(plan, query).flatMap { (side, part) =>
      decode(part, query) match
        case Some(decoded) if sameRows(decoded, part, query) =>
          Some(runRow(rewrite(plan, side, decoded), query))
        case _ => None
    }

  /** Output partitions of `plan` when `tryTake` or `tryCount` has already missed. */
  def afterMiss[A](plan: Plan[A], query: QueryContext): Seq[Partition[A]] = plan match
    case source: Plan.Source[A] => source.partitions
    case Plan.MapPartitionsOp(inner, f) => tail(inner, f, query)
    case other => RowCells.freeze(joinOneSide(other, query).getOrElse(runRow(other, query)))

  /**
   * One `mapPartitions` over its child's partitions. The child runs on its own, so a bound child
   * has published its batches and a refused child has published none. The function then runs once
   * per partition, the same way [[Stage.mapPartitions]] does. A nested tail is split again.
   */
  def tail[A, B](
      source: Plan[A],
      f: Iterator[A] => Iterator[B],
      query: QueryContext,
  ): Seq[Partition[B]] =
    tailChild(source, query).map(part =>
      Partition(IterUtil.iterableOf(f(Stage.watched(part.data.iterator)))),
    )

  private def tailChild[A](plan: Plan[A], query: QueryContext): Seq[Partition[A]] = plan match
    case source: Plan.Source[A] => source.partitions
    case Plan.MapPartitionsOp(inner, f) => tail(inner, f, query)
    case other =>
      decode(other, query) match
        case None => RowCells.freeze(joinOneSide(other, query).getOrElse(runRow(other, query)))
        case Some(decoded) =>
          val columns = RowCells.freeze(decoded)
          val rows = RowCells.freeze(runRow(other, query))
          if RowCells.sameOrder(columns, rows) then columns else rows

  /**
   * Decoded partitions. A numeric array child is kept. Anything else is kept only when it matches
   * the row executor. [[scala.None]] is a refused decode, a rejected null pair, or a different
   * row.
   */
  private def matched[A](source: Plan[A], query: QueryContext): Option[Seq[Partition[A]]] =
    decode(source, query).flatMap(checked(source, _, query))

  private def checked[A](
      plan: Plan[A],
      decoded: Seq[Partition[A]],
      query: QueryContext,
  ): Option[Seq[Partition[A]]] =
    val columns = RowCells.freeze(decoded)
    if trusted(plan) then Some(columns)
    else
      noteChildOracle()
      Option.when(RowCells.sameOrder(columns, RowCells.freeze(runRow(plan, query))))(columns)

  /** [[scala.None]] when [[Executor.act]] refuses the plan or rejects a null pair. */
  private def decode[A](plan: Plan[A], query: QueryContext): Option[Seq[Partition[A]]] =
    Executor.act(plan, query, Executor.TypedAction.Collect())

  /** One cogroup child. [[Child.Disagree]] refuses the whole cogroup. */
  private enum Child[A]:
    case Ready(parts: Seq[Partition[A]])
    case Kept(plan: Plan[A])
    case Disagree[B]() extends Child[B]

  /** A matching decode, the original plan when the child does not lower, or a disagreement. */
  private def childOf[A](plan: Plan[A], query: QueryContext): Child[A] =
    decode(plan, query) match
      case None => Child.Kept(plan)
      case Some(parts) => checked(plan, parts, query).fold(Child.Disagree[A]())(Child.Ready(_))

  private def ready[A](side: Child[A]): Boolean = side match
    case Child.Ready(_) => true
    case Child.Kept(_) | Child.Disagree() => false

  private def asPlan[A](side: Child[A]): Plan[A] = side match
    case Child.Ready(parts) => Plan.Source(parts)
    case Child.Kept(plan) => plan
    case Child.Disagree() =>
      throw new IllegalStateException("a disagreement does not build a cogroup child")

  private enum Side:
    case Left, Right

  /** The one lowered side of a placed join, or [[scala.None]]. */
  private def oneSide(plan: Plan[?], query: QueryContext): Option[(Side, Plan[?])] = plan match
    case AsPlaced(_, left, right, _) =>
      (
        PhysicalPlanner.lower(left, query).isDefined,
        PhysicalPlanner.lower(right, query).isDefined,
      ) match
        case (true, false) => Some((Side.Left, left))
        case (false, true) => Some((Side.Right, right))
        case _ => None
    case _ => None

  /**
   * True when the decoded multiset is the multiset the row executor produces. A null key is not
   * the same row as key `0`, and a string `"null"` is not a null cell.
   */
  private def sameRows(decoded: Seq[Partition[?]], plan: Plan[?], query: QueryContext): Boolean =
    counts(decoded) == counts(runRow(plan, query))

  private def counts(parts: Seq[Partition[?]]): Map[RowCells.Cell, Int] =
    parts.iterator
      .flatMap(_.data.iterator)
      .map(RowCells.of)
      .toSeq
      .groupBy(identity)
      .map((cell, rows) => cell -> rows.size)

  /**
   * Named erasure boundary. The decoded partitions replace one `(K, V)` child. The row executor
   * reads those rows; the static join type is the caller's.
   */
  private def rewrite[A](plan: Plan[A], side: Side, parts: Seq[Partition[?]]): Plan[A] =
    val source = Plan.Source(parts.asInstanceOf[Seq[Partition[(Any, Any)]]])
    val rewritten: Plan[?] = plan match
      case AsJoin(left, right, strategy) =>
        placed(side, source, left, right, JoinPlace.Inner, strategy)
      case AsLeftJoin(left, right, strategy) =>
        placed(side, source, left, right, JoinPlace.Left, strategy)
      case AsRightJoin(left, right, strategy) =>
        placed(side, source, left, right, JoinPlace.Right, strategy)
      case AsFullJoin(left, right, strategy) =>
        placed(side, source, left, right, JoinPlace.Full, strategy)
      case _ => throw new IllegalStateException("mixed join has no side")
    rewritten.asInstanceOf[Plan[A]]

  private def placed(
      side: Side,
      source: Plan[(Any, Any)],
      left: Plan[?],
      right: Plan[?],
      place: JoinPlace,
      strategy: Option[Plan.JoinStrategy],
  ): Plan[?] =
    val other = (if side == Side.Left then right else left).asInstanceOf[Plan[(Any, Any)]]
    val (probe, build) = if side == Side.Left then (source, other) else (other, source)
    val hinted = TypedJoin.hint(strategy)
    place match
      case JoinPlace.Inner => TypedJoin.inner(probe, build, hinted)
      case JoinPlace.Left => TypedJoin.leftOuter(probe, build, hinted)
      case JoinPlace.Right => TypedJoin.rightOuter(probe, build, hinted)
      case JoinPlace.Full => TypedJoin.fullOuter(probe, build, hinted)
      case JoinPlace.Wide => throw new IllegalStateException("mixed join is wide")

  private def applyOnce[A, B](rows: Iterable[A], f: A => IterableOnce[B]): Vector[B] =
    rows.iterator.flatMap(row => f(row).iterator).toVector

  /** One output per decoded row. This runs only after [[matched]] agreed with the row executor. */
  private def applyMap[A, B](rows: Iterable[A], f: A => B): Vector[B] =
    Stage.watched(rows.iterator).map(f).toVector

  /**
   * One output pair per decoded pair. The key is the decoded key.
   *
   * This runs only after [[matched]] agreed with the row executor. The row stage pairs the key and
   * the mapped value the same way.
   */
  private def applyMapValues[K, V, B](rows: Iterable[(K, V)], f: V => B): Vector[(K, B)] =
    Stage.watched(rows.iterator).map { case (key, value) => (key, f(value)) }.toVector

  /**
   * One output pair per value the function yields. The key is the decoded key.
   *
   * This runs only after [[matched]] agreed with the row executor. The row stage extracts the pair
   * the same way.
   */
  private def applyValues[K, V, B](
      rows: Iterable[(K, V)],
      f: V => IterableOnce[B],
  ): Vector[(K, B)] =
    Stage
      .watched(rows.iterator)
      .flatMap { case (key, value) =>
        f(value).iterator.map(out => (key, out))
      }
      .toVector

  /**
   * A child whose sources are numeric arrays and which is not a join.
   *
   * Those arrays have no null cell, so the decode cannot disagree by unboxing a null to `0`. A
   * string array can hold null. A boxed source is [[Plan.SourceDescriptor.Unknown]]. Both keep the
   * row compare. A join can publish an absent partner, so it keeps the compare too.
   */
  private def trusted(plan: Plan[?]): Boolean =
    plan match
      case Plan.Source(_, descriptor) => numeric(descriptor)
      case Plan.RelOp(Rel.Aggregate(_, _, _, Some(_)), Vector(source)) => trusted(source)
      case Plan.RelOp(Rel.Sort(_, _, Some(_)), Vector(source)) => trusted(source)
      case Plan.RelOp(Rel.Distinct(Rel.ElemScan(_)), Vector(source)) => trusted(source)
      case Plan.RelOp(Rel.Union(Rel.ElemScan(_), Rel.ElemScan(_)), Vector(left, right)) =>
        trusted(left) && trusted(right)
      case Plan.RelOp(
            Rel.Intersect(Rel.ElemScan(_), Rel.ElemScan(_), _) |
            Rel.Except(Rel.ElemScan(_), Rel.ElemScan(_), _),
            Vector(left, right),
          ) =>
        trusted(left) && trusted(right)
      case Plan.RelOp(Rel.Window(Rel.ElemScan(_), _, _, _, _), Vector(source)) =>
        trusted(source)
      case Plan.RelOp(Rel.Project(_, _, Some(ColumnPick.Key)), Vector(source)) =>
        trusted(source)
      case Plan.RelOp(Rel.Project(_, _, Some(ColumnPick.Value)), Vector(source)) =>
        trusted(source)
      case Plan.RelOp(Rel.FilterOpaque(_, _, Some(_)), Vector(source)) =>
        trusted(source)
      case Plan.RelOp(rel, sources) => narrowRel(rel) && sources.forall(trusted)
      case _: Plan.MapPartitionsOp[?, ?] => false
      case Plan.CoGroupOp(left, right) => trusted(left) && trusted(right)
      case Plan.RepartitionOp(source, _) => trusted(source)
      case Plan.CoalesceOp(source, _) => trusted(source)
      case Plan.PartitionByOp(source, _) => trusted(source)
      case Plan.MapOp(source, _) => trusted(source)
      case Plan.FilterOp(source, _) => trusted(source)
      case Plan.FlatMapOp(source, _) => trusted(source)
      case Plan.FlatMapValuesOp(source, _) => trusted(source)
      case Plan.SortByOp(source, _, _) => trusted(source)
      case _: Plan.TableScan => false

  /** Filter, project, and compute keep the child's nulls. A join or group does not. */
  private def narrowRel(rel: Rel): Boolean = rel match
    case Rel.Scan(_, _) => true
    case Rel.Filter(input, _, _) => narrowRel(input)
    case Rel.Project(input, _, None) => narrowRel(input)
    case _ => false

  private def numeric(descriptor: Plan.SourceDescriptor): Boolean =
    descriptor match
      case Plan.SourceDescriptor.Ints | Plan.SourceDescriptor.Longs |
          Plan.SourceDescriptor.Doubles | Plan.SourceDescriptor.Float32s |
          Plan.SourceDescriptor.Pairs | Plan.SourceDescriptor.Bools |
          Plan.SourceDescriptor.LongPairs =>
        true
      case Plan.SourceDescriptor.Unknown | Plan.SourceDescriptor.Strings |
          Plan.SourceDescriptor.Columns =>
        false

  private def runRow[A](plan: Plan[A], query: QueryContext): Seq[Partition[A]] =
    new DAGScheduler(query).executePartitions(plan)
