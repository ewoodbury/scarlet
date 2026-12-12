package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicInteger

import scala.annotation.tailrec

import com.ewoodbury.scarlet.columnar.{ColumnKernel, ColumnarFallback, Float32Kernel}
import com.ewoodbury.scarlet.core.{ColumnPick, Plan, Rel}

/**
 * Run a physical tree the planner already accepts.
 *
 * Count, sum, and take do not decode a `Seq`. The logical plan still carries the functions.
 * [[com.ewoodbury.scarlet.api.DistCollection]] reaches this object for those three actions, and
 * collect stays a decode. A tree this object did not already know how to run is not given a new
 * lowering. A decline returns [[scala.None]], and the caller reruns that action on rows.
 */
@SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.Throw"))
private[execution] object ColumnarQuery:

  private val runs = new AtomicInteger

  /** Count, sum, and take calls since [[resetForTest]]. */
  def runsForTest: Int = runs.get()

  def resetForTest(): Unit =
    runs.set(0)

  /** Count finished rows. One int filter publishes the batches it counts. */
  def count(plan: Plan[_], op: PhysicalOp): Option[Long] =
    enter()
    try
      trailingCount(plan, op)
        .orElse(
          Option.when(ColumnarPlanner.countsFilteredPairs(plan, op))(
            ColumnarPlanner.countFilteredPairs(plan, op),
          ),
        )
        .orElse(ColumnarPlanner.finishedCount(plan, op))
    catch case _: ColumnarFallback => None

  /** Sum an int column. `None` when the tree is not ints. */
  def sumInt(plan: Plan[_], op: PhysicalOp): Option[Long] =
    when(ColumnarPlanner.isInt(op))(ColumnarPlanner.sumInt(plan, op))

  /** Sum a long column. The total wraps. `None` when the tree is not longs. */
  def sumLong(plan: Plan[_], op: PhysicalOp): Option[Long] =
    when(ColumnarPlanner.isLong(op))(ColumnarPlanner.sumLong(plan, op))

  /** Sum a double column. `None` when the tree is not doubles. */
  def sumDouble(plan: Plan[_], op: PhysicalOp): Option[Double] =
    when(ColumnarPlanner.isFloat(op))(ColumnarPlanner.sumDouble(plan, op))

  /** Sum a float32 column. The total is a `Float`. `None` when the tree is not float32. */
  def sumFloat(plan: Plan[_], op: PhysicalOp): Option[Float] =
    when(op.kind eq PhysicalOp.Kind.Float32s)(float32Sum(plan, op))

  /**
   * First `n` rows. `n <= 0` is empty and does not run. The rows are the prefix the interpreter
   * already returns, not a second decoder.
   */
  def take(plan: Plan[_], op: PhysicalOp, n: Int): Option[Seq[Any]] =
    enter()
    if (n <= 0) then Some(Seq.empty)
    else
      try ColumnarPlanner.takeAccepted(plan, op, n)
      catch case _: ColumnarFallback => None

  private def when[A](matches: Boolean)(value: => A): Option[A] =
    enter()
    if (!matches) then None
    else
      try Some(value)
      catch case _: ColumnarFallback => None

  private def enter(): Unit =
    val _ = runs.incrementAndGet()

  /**
   * Count an element chain without writing it. An int or long chain is one `Pipeline` over an int
   * scan, `keys`, `values`, or `mapValues(...).values` (ints), or a long scan; a map-only chain
   * keeps null slots.
   */
  private def trailingCount(plan: Plan[_], op: PhysicalOp): Option[Long] = op match
    case PhysicalOp.Pipeline(child, steps) =>
      val base = ColumnarPlanner.below(plan, steps.size)
      if aligned(base, child) then
        Some(ColumnarPlanner.foldInterpreted(base, child)(ElementSum.countLonger(_, steps)))
      else if longAligned(base, child) then
        Some(ColumnarPlanner.foldInterpreted(base, child)(ElementSum.countLongs(_, steps)))
      else None
    case _ => countLiteralStrings(plan, op)

  /**
   * String scan under only dictionary literal filters. The groups are
   * [[PredicatePlan.literalGroups]] for that same step count; any other filter or a map is `None`.
   */
  private def countLiteralStrings(plan: Plan[_], op: PhysicalOp): Option[Long] =
    literalBase(op, 0).flatMap { (baseOp, depth) =>
      val (basePlan, steps) = ColumnarPlanner.elementSteps(plan, Int.MaxValue)
      val groups = PredicatePlan.compile(plan, op).flatMap { compiled =>
        if compiled.atoms.length == depth then PredicatePlan.literalGroups(compiled) else None
      }
      groups.filter(_ => depth == steps.length && stringAligned(basePlan)).map { found =>
        ColumnarPlanner.foldWholeBatches(basePlan, baseOp)(ColumnKernel.countByGroups(_, 0, found))
      }
    }

  @tailrec
  private def literalBase(op: PhysicalOp, seen: Int): Option[(PhysicalOp, Int)] = op match
    case scan @ PhysicalOp.Scan(PhysicalOp.Kind.Strings, _) => Some((scan, seen))
    case PhysicalOp.Filter(child, PhysicalOp.Slot.Element) => literalBase(child, seen + 1)
    case _ => None

  private def aligned(plan: Plan[_], op: PhysicalOp): Boolean = (plan, op) match
    case (_: Plan.Source[_], PhysicalOp.Scan(PhysicalOp.Kind.Ints, _)) => true
    case (
          Plan.RelOp(Rel.Project(_, _, Some(ColumnPick.Key)), _),
          PhysicalOp.Column(child, 0),
        ) =>
      child.kind eq PhysicalOp.Kind.Pairs
    case (
          Plan.RelOp(Rel.Project(_, _, Some(ColumnPick.Value)), _),
          PhysicalOp.Column(child, 1),
        ) =>
      child.kind eq PhysicalOp.Kind.Pairs
    case _ => false

  private def longAligned(plan: Plan[_], op: PhysicalOp): Boolean = (plan, op) match
    case (_: Plan.Source[_], PhysicalOp.Scan(PhysicalOp.Kind.Longs, _)) => true
    case _ => false

  private def stringAligned(plan: Plan[_]): Boolean = plan match
    case _: Plan.Source[_] => true
    case _ => false

  /** Sum of a lowered float32 plan. Null slots are skipped. The total is a `Float`. */
  private def float32Sum(plan: Plan[_], op: PhysicalOp): Float =
    Float32Kernel.sum(ColumnarInterpreter.batchesOf(ColumnarInterpreter.interpret(plan, op)))
