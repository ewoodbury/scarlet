package com.ewoodbury.scarlet.execution

import scala.annotation.tailrec

import com.ewoodbury.scarlet.columnar.{ColumnarFallback, Selection}
import com.ewoodbury.scarlet.core.{AggKind, ColumnPick, Expr, Plan, Rel}
import com.ewoodbury.scarlet.execution.PlanInfo.{Operator, ReducerWitness}
import com.ewoodbury.scarlet.execution.schema.*

/**
 * The aggregate planner: count, reduce, count-sum, extremum and group binding, the typed lowerings
 * they bind to, the mapped-value admission, and the key and value projections of a grouped pair.
 * Each node asks [[schema.ColumnBinding]] for its kernel here.
 */
private[execution] object PlanAggregate:

  def planCount(
      source: Plan[_],
      lowerChild: Plan[_] => Option[PhysicalOp],
  ): Option[PhysicalOp] =
    kept(
      source,
      lowerChild,
      Operator.CountByKey,
      ReducerWitness.NotApplicable,
      AggKind.CountByKey,
    )(
      count,
    )

  /**
   * Today's `reduceByKey` after [[JoinProbeAggregate]] has declined.
   *
   * `reducer` is the witness input. It is called only to tell long addition from any other
   * function, the same three points the int-long kernel uses. A cast that fails is not addition.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Equals",
    ),
  )
  def planReduce(
      source: Plan[_],
      reducer: AnyRef,
      lowerChild: Plan[_] => Option[PhysicalOp],
  ): Option[PhysicalOp] =
    val seen = witness(reducer)
    kept(source, lowerChild, Operator.ReduceByKey, seen, AggKind.ReduceByKey(reducer)) { child =>
      reduce(child, seen, reducer)
    }

  def planCountSum(
      source: Plan[_],
      kind: AggKind,
      lowerChild: Plan[_] => Option[PhysicalOp],
  ): Option[PhysicalOp] =
    kept(source, lowerChild, Operator.CountSumByKey, ReducerWitness.NotApplicable, kind)(
      countSum,
    )

  /** Int min or max. `minimum` selects the min. Long and string keys are not this method. */
  def planExtremum(
      source: Plan[_],
      minimum: Boolean,
      lowerChild: Plan[_] => Option[PhysicalOp],
  ): Option[PhysicalOp] =
    val kind = AggKind.Extremum(minimum)
    kept(source, lowerChild, Operator.ExtremumByKey, ReducerWitness.NotApplicable, kind) { child =>
      extremum(child, minimum)
    }

  /**
   * Tag [[PlanInfo]] returns for `source` after the selection peel.
   *
   * [[scala.None]] means there is nothing to bind: the child did not lower, or a slot filter did
   * not compile. This does not build a [[PhysicalOp]].
   */
  private[execution] def choiceFor(
      child: PhysicalOp,
      operator: Operator,
      reducer: ReducerWitness,
  ): Option[KernelChoice] =
    bindable(child).flatMap { peeled =>
      ask(peeled.op, operator, reducer, peeled.selection)
    }

  /** Tag for an already lowered child. Does not build a [[PhysicalOp]]. */
  private[execution] def choiceOf(
      op: PhysicalOp,
      operator: Operator,
      reducer: ReducerWitness,
  ): Option[KernelChoice] = ask(op, operator, reducer, Vector.empty)

  private def kept(
      source: Plan[_],
      lowerChild: Plan[_] => Option[PhysicalOp],
      operator: Operator,
      reducer: ReducerWitness,
      kind: AggKind,
  )(todayOf: PhysicalOp => Option[PhysicalOp]): Option[PhysicalOp] =
    val today = lowerChild(source) match
      case None => None
      case Some(child) =>
        val existing = todayOf(child)
        bindable(child) match
          case None => existing
          case Some(peeled) =>
            reconcile(ask(peeled.op, operator, reducer, peeled.selection), existing)
    today.orElse(admit(source, lowerChild, operator, reducer, kind))

  /**
   * Today's root when [[PlanInfo.tag]] is the binder's tag.
   *
   * [[scala.None]] from the binder is [[scala.None]]. A tag that is not today's tag is
   * [[scala.None]] as well, including a binder tag with no root from today's lowering. The plan
   * does not fall back to today's root. [[AggregateAdmission]] is the only later replacement. A
   * projected `(Int32, Int64)` whose reducer does not add longs is that binder [[scala.None]].
   */
  private def reconcile(
      bound: Option[KernelChoice],
      today: Option[PhysicalOp],
  ): Option[PhysicalOp] =
    (bound, today) match
      case (Some(tag), Some(op)) if agrees(tag, op) => Some(op)
      case _ => None

  @SuppressWarnings(Array("org.wartremover.warts.Equals"))
  private def agrees(tag: KernelChoice, op: PhysicalOp): Boolean =
    PlanInfo.tag(op) == tag

  /**
   * Child under a slot-filter prefix the selection compiler compiled.
   *
   * No prefix returns `child`. A prefix whose steps are missing returns [[scala.None]]: the filter
   * stays on today's arm, and the child under it is not bound.
   */
  private def bindable(child: PhysicalOp): Option[Peeled] = child match
    case _: PhysicalOp.Filter =>
      steps(child) match
        case Some(compiled) if compiled.nonEmpty =>
          Some(Peeled(PredicatePlan.childOf(child), compiled))
        case _ => None
    case _ => Some(Peeled(child, Vector.empty))

  /** Child under a compiled slot prefix. `selection` is empty when the child had no prefix. */
  private final case class Peeled(op: PhysicalOp, selection: Vector[Selection.Step])

  /** Steps for the filter prefix. A cast the compiler rejects is no steps, not a failed lower. */
  private def steps(op: PhysicalOp): Option[Vector[Selection.Step]] =
    try PredicatePlan.compile(op).flatMap(PredicatePlan.selectionSteps)
    catch
      case _: ColumnarFallback => None
      case _: ClassCastException => None
      case _: IllegalStateException => None

  /**
   * Tag for `op` after the peel.
   *
   * The [[Bound]] carries the child's columns, including [[NullPolicy.Absence]] on an outer join.
   * [[PlanInfo]] reads that policy. A count-through-probe tag is dropped when `selection` is not
   * empty: that kernel has no slot, and the predicate is not discarded.
   */
  private def ask(
      op: PhysicalOp,
      operator: Operator,
      reducer: ReducerWitness,
      selection: Vector[Selection.Step],
  ): Option[KernelChoice] =
    val bound = PlanInfo.Bound.of(op, selection, reducer)
    val choice = bound.output match
      case Output.Columns(columns) =>
        PlanInfo.choose(
          columns,
          operator,
          reducer,
          PlanInfo.Bound.nulls(bound),
          PlanInfo.Bound.side(bound),
        )
      case Output.IntLongPairs(_) => intLongMap(operator, reducer)
      case Output.Opaque(_) => None
    choice match
      case Some(KernelChoice.CountThroughProbe) if selection.nonEmpty => None
      case other => other

  /**
   * Operators on an int-to-long `mapValues`. `countByKey` reads the int key. `countSumByKey`
   * counts and sums the long. Long addition is a sum. Any other `(Long, Long) => Long` is the
   * int-long hash reduce. Every other operator is [[scala.None]]. Routing these columns through
   * [[PlanInfo.choose]] would also tag a count, because they compare equal to
   * [[KindTable.AssumedIntLong]].
   */
  private def intLongMap(operator: Operator, reducer: ReducerWitness): Option[KernelChoice] =
    (operator, reducer) match
      case (Operator.CountByKey, _) => Some(KernelChoice.CountByKey)
      case (Operator.CountSumByKey, _) => Some(KernelChoice.CountSum)
      case (Operator.ReduceByKey, ReducerWitness.AddsLongs) =>
        Some(KernelChoice.IntLongProjectSum)
      case (Operator.ReduceByKey, ReducerWitness.Other) =>
        Some(KernelChoice.IntLongHashAggregate)
      case _ => None

  /** Long addition, or any other reducer. [[witness]] calls the function. */
  private[execution] def witnessOf(reducer: Any): ReducerWitness = witness(reducer)

  /**
   * Long addition, checked by calling `reducer`. The body is not read. Any other function,
   * including one that does not accept two longs, is [[ReducerWitness.NotLongs]].
   * [[ReducerWitness.Other]] is a `(Long, Long) => Long` that is not addition.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Equals",
    ),
  )
  private def witness(reducer: Any): ReducerWitness =
    try
      val fn = reducer.asInstanceOf[(Long, Long) => Long]
      if (fn(1L, 2L) == 3L && fn(5L, 0L) == 5L && fn(-2L, 2L) == 0L) then ReducerWitness.AddsLongs
      else ReducerWitness.Other
    catch case _: ClassCastException => ReducerWitness.NotLongs

  /**
   * Int, long, and string `countByKey`, and `countByKey` of a triple project.
   *
   * A null key is dropped. The value column is not read, so a null value still counts. A triple
   * project reports `[Int32, Int64]` and is also a count. The exchange wraps that project. An int
   * inner sort-merge or broadcast under that project is rewritten to a hash join of two exchanges.
   * One filter of the triple row, the triple key, or either triple value, between the project and
   * that join, stays in place. One key or value filter immediately above the project is kept. A
   * second filter stays on the row path. An int inner hash, broadcast, or sort-merge join is
   * [[PlanJoin.countThroughProbe]]: a count of a hash join, with no extra exchange and no inserted
   * project. [[KindTable.AssumedIntLong]] is not the pair arm.
   */
  def count(child: PhysicalOp): Option[PhysicalOp] =
    countHashProject(child) match
      case Some(projected) => Some(countNode(projected))
      case None if countIntLongProject(child) => Some(countNode(child))
      case None if intLongValue(child) => Some(countNode(child))
      case None => PlanJoin.countThroughProbe(child).orElse(countFromTag(child))

  /**
   * `reduceByKey` for the pair layouts the columnar kernels accept.
   *
   * The binder tag picks the form. A triple project reports `[Int32, Int64]` and is a hash
   * aggregate tagged [[PhysicalOp.HashAggregateTag.IntLongSum]]. Addition of an int-to-long map
   * stays that sum. Any other `(Long, Long) => Long` is [[AggForm.IntLongHashAggregate]].
   */
  def reduce(child: PhysicalOp, reducer: ReducerWitness, fn: AnyRef): Option[PhysicalOp] =
    val kind = AggKind.ReduceByKey(fn)
    reduceHashProject(child) match
      case Some(projected) => Some(reduceSum(projected, kind))
      case None if reduceIntLongProject(child) => Some(reduceSum(child, kind))
      case None if intLongValue(child) => reduceIntLong(child, reducer, kind)
      case None => reduceFromTag(child, kind)

  /**
   * Int, long, and string `groupByKey`, plus an int-to-long `mapValues`.
   *
   * A filter of that map does not lower. [[PhysicalOp.Kind.Pairs]], [[PhysicalOp.Kind.LongPairs]],
   * and [[PhysicalOp.Kind.StringPairs]] do, when the binder tags [[KernelChoice.GroupByKey]].
   */
  def group(child: PhysicalOp): Option[PhysicalOp] =
    if intLongValue(child) then Some(groupNode(child))
    else if groupTagged(child) && PairKinds.accepts(child.kind) then Some(groupNode(child))
    else
      LoweringTrace.note("GroupByKeyOp", child.kind, "GroupByKeyLowering")
      None

  /**
   * `countSumByKey`, `countSumByLongKey`, `countSumByStringKey`, and `countSumByIntLongKey`.
   *
   * [[KernelChoice.CountSum]] picks the form from the child kind. A widened `(Int, Long)` map,
   * including one filter or one `Long => Long` map above it, is [[AggForm.IntLongCountSum]].
   */
  def countSum(child: PhysicalOp): Option[PhysicalOp] =
    if IntLongParents.widened(child) then Some(countSumNode(child, AggForm.IntLongCountSum))
    else countSumFromKind(child)

  /** `(Int, Int)` `minByKey` and `maxByKey`. `minimum` selects the min. */
  def extremum(child: PhysicalOp, minimum: Boolean): Option[PhysicalOp] =
    (PlanInfo.asked(child, Operator.ExtremumByKey), child.kind) match
      case (Some(KernelChoice.IntExtremum), PhysicalOp.Kind.Pairs) =>
        val form = AggForm.IntExtremum(minimum)
        Some(PhysicalOp.Agg(PhysicalOp.Exchange(child), form, AggKind.Extremum(minimum)))
      case _ =>
        LoweringTrace.note("ExtremumByKeyOp", child.kind, "ExtremumLowering")
        None

  private def countFromTag(child: PhysicalOp): Option[PhysicalOp] =
    if countAssumedIntLong(child) then
      LoweringTrace.note("CountByKeyOp", child.kind, "CountByKeyLowering")
      None
    else
      PlanInfo.asked(child, Operator.CountByKey) match
        case Some(KernelChoice.CountByKey) => Some(countNode(child))
        case _ =>
          LoweringTrace.note("CountByKeyOp", child.kind, "CountByKeyLowering")
          None

  @SuppressWarnings(Array("org.wartremover.warts.Equals"))
  private def countAssumedIntLong(child: PhysicalOp): Boolean =
    KindTable.known(child) == KindTable.AssumedIntLong

  private def countNode(child: PhysicalOp): PhysicalOp =
    PhysicalOp.Agg(PhysicalOp.Exchange(child), AggForm.CountByKey, AggKind.CountByKey)

  private def countHashProject(child: PhysicalOp): Option[PhysicalOp] = child match
    case PhysicalOp.Project(under, fn) =>
      PlanJoin.hashedUnder(under).map(joined => PhysicalOp.Project(joined, fn))
    case PhysicalOp.Filter(PhysicalOp.Project(under, fn), slot, predicate)
        if countKeyOrValue(slot) =>
      PlanJoin.hashedInner(under).map { joined =>
        PhysicalOp.Filter(PhysicalOp.Project(joined, fn), slot, predicate)
      }
    case _ => None

  private def countIntLongProject(child: PhysicalOp): Boolean = child match
    case PhysicalOp.Project(under, _) if PlanJoin.hintedJoin(under) => false
    case PhysicalOp.Filter(PhysicalOp.Project(under, _), slot, _)
        if countKeyOrValue(slot) && !PlanJoin.hintedJoin(under) =>
      true
    case PhysicalOp.Filter(_, _, _) => false
    case _ => triplesIntLong(child)

  private def intLongValue(child: PhysicalOp): Boolean = child match
    case _: PhysicalOp.IntLongMapValue => true
    case _ => false

  private def countKeyOrValue(slot: PhysicalOp.Slot): Boolean = slot match
    case PhysicalOp.Slot.Key | PhysicalOp.Slot.Value => true
    case _ => false

  private def reduceIntLong(
      child: PhysicalOp,
      reducer: ReducerWitness,
      kind: AggKind,
  ): Option[PhysicalOp] =
    reducer match
      case ReducerWitness.AddsLongs => Some(reduceSum(child, kind))
      case ReducerWitness.Other =>
        Some(PhysicalOp.Agg(PhysicalOp.Exchange(child), AggForm.IntLongHashAggregate, kind))
      case ReducerWitness.NotApplicable | ReducerWitness.NotLongs => None

  private def reduceFromTag(child: PhysicalOp, kind: AggKind): Option[PhysicalOp] =
    val form = PlanInfo.asked(child, Operator.ReduceByKey) match
      case Some(KernelChoice.IntHashAggregate) =>
        Some(AggForm.HashAggregate(PhysicalOp.HashAggregateTag.IntHash))
      case Some(KernelChoice.LongHashAggregate) => Some(AggForm.LongHashAggregate)
      case Some(KernelChoice.StringHashAggregate) => Some(AggForm.StringHashAggregate)
      case _ =>
        LoweringTrace.note("ReduceByKeyOp", child.kind, "ReduceByKeyLowering")
        None
    form.map(PhysicalOp.Agg(PhysicalOp.Exchange(child), _, kind))

  private def reduceSum(child: PhysicalOp, kind: AggKind): PhysicalOp =
    PhysicalOp.Agg(
      PhysicalOp.Exchange(child),
      AggForm.HashAggregate(PhysicalOp.HashAggregateTag.IntLongSum),
      kind,
    )

  private def reduceHashProject(child: PhysicalOp): Option[PhysicalOp] = child match
    case PhysicalOp.Project(under, fn) =>
      PlanJoin.hashedUnder(under).map(joined => PhysicalOp.Project(joined, fn))
    case _ => None

  private def reduceIntLongProject(child: PhysicalOp): Boolean = child match
    case PhysicalOp.Filter(_, _, _) => false
    case PhysicalOp.Project(under, _) if PlanJoin.hintedJoin(under) => false
    case _ => triplesIntLong(child)

  private def triplesIntLong(child: PhysicalOp): Boolean = child.kind match
    case PhysicalOp.Kind.Triples => KindTable.isIntLong(child.schema)
    case _ => false

  private def groupNode(child: PhysicalOp): PhysicalOp =
    PhysicalOp.Agg(PhysicalOp.Exchange(child), AggForm.GroupByKey, AggKind.GroupByKey)

  private def groupTagged(child: PhysicalOp): Boolean =
    PlanInfo.asked(child, Operator.GroupByKey) match
      case Some(KernelChoice.GroupByKey) => true
      case _ => false

  private def countSumNode(child: PhysicalOp, form: AggForm): PhysicalOp =
    val kind = form match
      case AggForm.LongCountSum => AggKind.CountSumLong
      case AggForm.StringCountSum => AggKind.CountSumString
      case AggForm.IntLongCountSum => AggKind.CountSumIntLong
      case _ => AggKind.CountSumInt
    PhysicalOp.Agg(PhysicalOp.Exchange(child), form, kind)

  private def countSumFromKind(child: PhysicalOp): Option[PhysicalOp] =
    PlanInfo.asked(child, Operator.CountSumByKey) match
      case Some(KernelChoice.CountSum) =>
        child.kind match
          case PhysicalOp.Kind.Pairs => Some(countSumNode(child, AggForm.CountSum))
          case PhysicalOp.Kind.LongPairs => Some(countSumNode(child, AggForm.LongCountSum))
          case PhysicalOp.Kind.StringPairs => Some(countSumNode(child, AggForm.StringCountSum))
          case _ =>
            LoweringTrace.note("CountSumByKeyOp", child.kind, "CountSumLowering")
            None
      case _ =>
        LoweringTrace.note("CountSumByKeyOp", child.kind, "CountSumLowering")
        None

  /** Two slots. One slot above a map already lowers, so it is not a new root. */
  private val MinimumStack = 2

  def admit(
      source: Plan[_],
      lowerChild: Plan[_] => Option[PhysicalOp],
      operator: Operator,
      reducer: ReducerWitness,
      kind: AggKind,
  ): Option[PhysicalOp] =
    val (slots, under) = peel(source, Nil)
    if (slots.length < MinimumStack) then None
    else
      mapped(under, lowerChild).flatMap { mappedOp =>
        val filtered = stack(slots, mappedOp)
        if (!compiles(filtered)) then None
        else choiceOf(mappedOp, operator, reducer).flatMap(root(_, filtered, kind))
      }

  /**
   * One map whose child lowered and does not already hold a map. The base plan is not interpreted.
   * A second `mapIntKey` or a second `mapValues` stays empty.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.AsInstanceOf"))
  private def mapped(
      plan: Plan[_],
      lowerChild: Plan[_] => Option[PhysicalOp],
  ): Option[PhysicalOp] =
    plan match
      case Plan.RelOp(
            Rel.Project(_, Vector((Expr.Opaque(fn, _, _, _), _)), Some(ColumnPick.Key)),
            Vector(base),
          ) =>
        // Named erasure boundary: the builder stores an `Int => Int` in an `Expr.Opaque`, whose
        // fn field is AnyRef. The rel form only exists for that witness, so the cast cannot fail.
        lowerChild(base)
          .filter(KeyedPeel.intPairs)
          .filterNot(mappedAlready)
          .map(PhysicalOp.MapKey(_, fn.asInstanceOf[Int => Int]))
      case Plan.RelOp(
            Rel.Project(_, Vector((Expr.Opaque(function, _, _, _), _)), Some(ColumnPick.Value)),
            Vector(base),
          ) =>
        lowerChild(base)
          .filter(child => sameType(child.kind, function))
          .filterNot(mappedAlready)
          .map {
            PhysicalOp.MapValue(_, function)
          }
      case _ => None

  /**
   * `Int => Int` on int or string pairs, or `Long => Long` on long pairs. `Int => Long` is
   * neither.
   */
  private def sameType(kind: PhysicalOp.Kind, function: Any): Boolean = kind match
    case PhysicalOp.Kind.Pairs | PhysicalOp.Kind.StringPairs =>
      FunctionWitness.declaredElement(PhysicalOp.Kind.Ints, function)
    case PhysicalOp.Kind.LongPairs =>
      FunctionWitness.declaredElement(PhysicalOp.Kind.Longs, function)
    case PhysicalOp.Kind.Ints | PhysicalOp.Kind.Longs | PhysicalOp.Kind.Floats |
        PhysicalOp.Kind.Triples | PhysicalOp.Kind.LongTriples | PhysicalOp.Kind.Strings |
        PhysicalOp.Kind.Bools | PhysicalOp.Kind.StringTriples | PhysicalOp.Kind.LongCounts |
        PhysicalOp.Kind.GroupedInts | PhysicalOp.Kind.GroupedStrings |
        PhysicalOp.Kind.GroupedLongs | PhysicalOp.Kind.LongOuter | PhysicalOp.Kind.StringOuter |
        PhysicalOp.Kind.CountSums | PhysicalOp.Kind.LongCountSums |
        PhysicalOp.Kind.StringCountSums | PhysicalOp.Kind.IntLongSums |
        PhysicalOp.Kind.GroupedIntLongs | PhysicalOp.Kind.IntLongTriples |
        PhysicalOp.Kind.IntLongOuter | PhysicalOp.Kind.Float32s | PhysicalOp.Kind.Columns =>
      false

  private def mappedAlready(op: PhysicalOp): Boolean =
    MapIntKey.inTree(op) || mapValueInTree(op)

  private def mapValueInTree(op: PhysicalOp): Boolean = op match
    case _: PhysicalOp.MapValue => true
    case other => other.children.exists(mapValueInTree)

  /** Outside slot first. A whole-row filter stops the walk, so that predicate is not dropped. */
  @tailrec
  private def peel(
      plan: Plan[_],
      slots: List[(PhysicalOp.Slot, AnyRef)],
  ): (List[(PhysicalOp.Slot, AnyRef)], Plan[_]) =
    plan match
      case Plan.RelOp(Rel.FilterOpaque(_, keep, Some(ColumnPick.Key)), Vector(source)) =>
        peel(source, (PhysicalOp.Slot.Key, keep) :: slots)
      case Plan.RelOp(Rel.FilterOpaque(_, keep, Some(ColumnPick.Value)), Vector(source)) =>
        peel(source, (PhysicalOp.Slot.Value, keep) :: slots)
      case other =>
        (slots.reverse, other)

  /** Outer filter is the head of `slots`. */
  private def stack(slots: List[(PhysicalOp.Slot, AnyRef)], child: PhysicalOp): PhysicalOp =
    slots.foldRight(child) { case ((slot, keep), current) =>
      PhysicalOp.Filter(current, slot, keep)
    }

  /**
   * Steps for the slot stack. Missing steps, or a cast the compiler rejects, is no root: the
   * predicate is not dropped.
   */
  private def compiles(op: PhysicalOp): Boolean =
    try PredicatePlan.compile(op).flatMap(PredicatePlan.selectionSteps).exists(_.nonEmpty)
    catch
      case _: ColumnarFallback => false
      case _: ClassCastException => false
      case _: IllegalStateException => false

  /**
   * The exchange is the aggregate's child, as today's roots are. A tag this parent does not build,
   * including [[KernelChoice.CountThroughProbe]] and [[KernelChoice.IntLongProjectSum]], is empty.
   * [[PlanInfo.tag]] reports the tag stored on the node. The child schema does not rename it.
   */
  private def root(tag: KernelChoice, child: PhysicalOp, kind: AggKind): Option[PhysicalOp] =
    val form = tag match
      case KernelChoice.CountByKey => Some(AggForm.CountByKey)
      case KernelChoice.IntHashAggregate =>
        Some(AggForm.HashAggregate(PhysicalOp.HashAggregateTag.IntHash))
      case KernelChoice.LongHashAggregate => Some(AggForm.LongHashAggregate)
      case KernelChoice.StringHashAggregate => Some(AggForm.StringHashAggregate)
      case KernelChoice.CountSum => Some(AggForm.CountSum)
      case _ => None
    form.map(PhysicalOp.Agg(PhysicalOp.Exchange(child), _, kind)).filter(agrees(tag, _))

  /**
   * Int, long, and string `keys` of `groupByKey`. [[PlanAggregate.count]] is the typed witness.
   * The interpreter does not run the count kernel and does not build value lists. A long key
   * column is [[PhysicalOp.Kind.Longs]]. A string key column is [[PhysicalOp.Kind.Strings]].
   */
  def groupKeys(
      source: Plan[_],
      lowerChild: Plan[_] => Option[PhysicalOp],
  ): Option[PhysicalOp] =
    lowerChild(source) match
      case Some(child) if tagged(child, Operator.Keys) && PairKinds.accepts(child.kind) =>
        count(child) match
          // The count node is the witness; the group kind tells the walks it reads keys only.
          case Some(PhysicalOp.Agg(input, form, _)) =>
            Some(PhysicalOp.Column(PhysicalOp.Agg(input, form, AggKind.GroupByKey), 0))
          case _ =>
            LoweringTrace.note("KeysOp", child.kind, "KeyValueLowering")
            None
      case Some(child) =>
        LoweringTrace.note("KeysOp", child.kind, "KeyValueLowering")
        None
      case None =>
        LoweringTrace.noteIfEmpty("KeysOp", "KeyValueLowering")
        None

  /** `keys` when `ordinal` is 0, `values` when `ordinal` is 1. Both use [[tagged]]. */
  def project(
      source: Plan[_],
      ordinal: Int,
      lowerChild: Plan[_] => Option[PhysicalOp],
  ): Option[PhysicalOp] =
    val operator = operatorFor(ordinal)
    lowerChild(source) match
      case Some(child) if tagged(child, operator) && admits(child, ordinal) =>
        Some(PhysicalOp.Column(child, ordinal))
      case Some(child) =>
        LoweringTrace.note(node(ordinal), child.kind, "KeyValueLowering")
        None
      case None =>
        LoweringTrace.noteIfEmpty(node(ordinal), "KeyValueLowering")
        None

  /** Binder tag [[KernelChoice.Column]], or false when this projection refuses the layout. */
  private def tagged(child: PhysicalOp, operator: Operator): Boolean =
    PlanInfo.asked(child, operator) match
      case Some(KernelChoice.Column) => true
      case _ => false

  /** Ordinal 0 asks [[Operator.Keys]]. Ordinal 1 asks [[Operator.Values]]. */
  private def operatorFor(ordinal: Int): Operator =
    if ordinal == 0 then Operator.Keys else Operator.Values

  private def node(ordinal: Int): String =
    if ordinal == 0 then "KeysOp" else "ValuesOp"

  /**
   * One [[PhysicalOp.MapKey]], or one slot above it, or an int, long, or string pair that does not
   * still carry a key map. A grouped child is not this shape.
   */
  private def admits(child: PhysicalOp, ordinal: Int): Boolean =
    if slotMapped(child, ordinal) then true
    else if MapIntKey.inTree(child) then false
    else PairKinds.accepts(child.kind)

  /** Ordinal 0 or 1 of one [[PhysicalOp.MapKey]] or one slot above it. Neither body is read. */
  private def slotMapped(child: PhysicalOp, ordinal: Int): Boolean =
    (ordinal == 0 || ordinal == 1) && MapIntKey.admitsColumn(child)

  // Binder table rows for this family, asked through [[PlanInfo.choose]].
  /**
   * Triple-project `[Int32, Int64]`.
   *
   * `countByKey` is [[KernelChoice.CountByKey]], the class that project already publishes.
   * `reduceByKey` is [[KernelChoice.IntLongProjectSum]] only when the witness adds longs. This
   * vector does not show a hinted join the lowering refused, so [[scala.None]] here is not that
   * refusal.
   */
  private[execution] def intLong(
      operator: Operator,
      reducer: ReducerWitness,
  ): Option[KernelChoice] =
    (operator, reducer) match
      case (Operator.ReduceByKey, ReducerWitness.AddsLongs) =>
        Some(KernelChoice.IntLongProjectSum)
      case (Operator.CountByKey, _) =>
        Some(KernelChoice.CountByKey)
      case _ =>
        None

  /**
   * Count, reduce, count-and-sum, extremum, group, keys and values on a pair. First match over
   * disjoint `(types, operator)` pairs; any other pair is [[scala.None]].
   */
  private[execution] def pairAggregate(
      types: Vector[ColumnType],
      operator: Operator,
  ): Option[KernelChoice] =
    (types, operator) match
      case (Vector(ColumnType.Int32, ColumnType.Int32), Operator.CountByKey) =>
        Some(KernelChoice.CountByKey)
      case (Vector(ColumnType.Int32, ColumnType.Int32), Operator.ReduceByKey) =>
        Some(KernelChoice.IntHashAggregate)
      case (Vector(ColumnType.Int32, ColumnType.Int32), Operator.CountSumByKey) =>
        Some(KernelChoice.CountSum)
      case (Vector(ColumnType.Int32, ColumnType.Int32), Operator.ExtremumByKey) =>
        Some(KernelChoice.IntExtremum)
      case (Vector(ColumnType.Int64, ColumnType.Int64), Operator.CountByKey) =>
        Some(KernelChoice.CountByKey)
      case (Vector(ColumnType.Int64, ColumnType.Int64), Operator.ReduceByKey) =>
        Some(KernelChoice.LongHashAggregate)
      case (Vector(ColumnType.Int64, ColumnType.Int64), Operator.CountSumByKey) =>
        Some(KernelChoice.CountSum)
      case (Vector(ColumnType.Utf8Dict, ColumnType.Int32), Operator.CountByKey) =>
        Some(KernelChoice.CountByKey)
      case (Vector(ColumnType.Utf8Dict, ColumnType.Int32), Operator.ReduceByKey) =>
        Some(KernelChoice.StringHashAggregate)
      case (Vector(ColumnType.Utf8Dict, ColumnType.Int32), Operator.CountSumByKey) =>
        Some(KernelChoice.CountSum)
      case (Vector(ColumnType.Int32, ColumnType.Int32), Operator.GroupByKey) =>
        Some(KernelChoice.GroupByKey)
      case (Vector(ColumnType.Int64, ColumnType.Int64), Operator.GroupByKey) =>
        Some(KernelChoice.GroupByKey)
      case (Vector(ColumnType.Utf8Dict, ColumnType.Int32), Operator.GroupByKey) =>
        Some(KernelChoice.GroupByKey)
      case (Vector(ColumnType.Int32, ColumnType.Int32), Operator.Keys) =>
        Some(KernelChoice.Column)
      case (Vector(ColumnType.Int32, ColumnType.Int32), Operator.Values) =>
        Some(KernelChoice.Column)
      case (Vector(ColumnType.Int64, ColumnType.Int64), Operator.Keys) =>
        Some(KernelChoice.Column)
      case (Vector(ColumnType.Int64, ColumnType.Int64), Operator.Values) =>
        Some(KernelChoice.Column)
      case (Vector(ColumnType.Utf8Dict, ColumnType.Int32), Operator.Keys) =>
        Some(KernelChoice.Column)
      case (Vector(ColumnType.Utf8Dict, ColumnType.Int32), Operator.Values) =>
        Some(KernelChoice.Column)
      case _ =>
        None
