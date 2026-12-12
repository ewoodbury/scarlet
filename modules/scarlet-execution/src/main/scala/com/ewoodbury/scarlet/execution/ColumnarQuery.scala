package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicInteger

import scala.annotation.tailrec

import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.{ColumnPick, Plan, Rel}

/**
 * Run a physical tree the planner already accepts.
 *
 * Count, sum, and take do not decode a `Seq`. The logical plan still carries the functions.
 * [[com.ewoodbury.scarlet.api.DistCollection]] reaches this object for those three actions, and
 * collect stays a decode. A tree this object did not already know how to run is not given a new
 * lowering. A decline returns [[scala.None]], and the caller reruns that action on rows.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Throw",
  ),
)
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
        Some(ColumnarPlanner.foldInterpreted(base, child)(countLonger(_, steps)))
      else if longAligned(base, child) then
        Some(ColumnarPlanner.foldInterpreted(base, child)(countLongs(_, steps)))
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

  /**
   * Sum an element chain without writing its output column. The match is outside the row loop. A
   * chain longer than four stays in that fold: five int maps call [[Int32Pipeline.sumPPPPP]], and
   * any other longer int chain walks its steps. [[countLonger]] counts two or more steps the same
   * way. [[countMapped]] counts one trailing int project. Survivors use [[Int32Pipeline.encoded]].
   * [[sumLongs]] unrolls the same arities as the int sums and does not match a step per row.
   * [[countLongs]] stays one walk. Neither writes the column, including a chain of five or six
   * steps.
   */
  def sumInts(morsel: Morsel, steps: List[ColumnarPlanner.ElementStep]): Long =
    val column = Int32Pipeline.singleInt(morsel.batch)
    val start = morsel.start
    val length = morsel.length
    import ColumnarPlanner.ElementStep.*

    def pred(fn: Any): ColumnKernel.Int32Predicate =
      val function = fn.asInstanceOf[Int => Boolean]
      value => function(value)

    steps match
      case List(Filter(a), Filter(b)) =>
        Int32Pipeline.sumFF(column, start, length, pred(a), pred(b))
      case List(Project(a), Filter(b)) =>
        Int32Pipeline.sumPF(column, start, length, proj(a), pred(b))
      case List(Filter(a), Project(b)) =>
        /* Named erasure boundary. `lower` stored the specialized `Int => Boolean` and `Int =>
         * Int`. */
        // A mistyped function throws ClassCastException when this morsel runs, and that exception
        // propagates.
        val keep = a.asInstanceOf[Int => Boolean]
        val project = b.asInstanceOf[Int => Int]
        Int32Pipeline.sumFP(column, start, length, keep, project)
      case List(Project(a), Project(b)) =>
        Int32Pipeline.sumPP(column, start, length, proj(a), proj(b))
      case List(Filter(a), Filter(b), Filter(c)) =>
        Int32Pipeline.sumFFF(column, start, length, pred(a), pred(b), pred(c))
      case List(Project(a), Filter(b), Filter(c)) =>
        Int32Pipeline.sumPFF(column, start, length, proj(a), pred(b), pred(c))
      case List(Filter(a), Project(b), Filter(c)) =>
        Int32Pipeline.sumFPF(column, start, length, pred(a), proj(b), pred(c))
      case List(Project(a), Project(b), Filter(c)) =>
        Int32Pipeline.sumPPF(column, start, length, proj(a), proj(b), pred(c))
      case List(Filter(a), Filter(b), Project(c)) =>
        Int32Pipeline.sumFFP(column, start, length, pred(a), pred(b), proj(c))
      case List(Project(a), Filter(b), Project(c)) =>
        Int32Pipeline.sumPFP(column, start, length, proj(a), pred(b), proj(c))
      case List(Filter(a), Project(b), Project(c)) =>
        Int32Pipeline.sumFPP(column, start, length, pred(a), proj(b), proj(c))
      case List(Project(a), Project(b), Project(c)) =>
        Int32Pipeline.sumPPP(column, start, length, proj(a), proj(b), proj(c))
      case List(Filter(a), Filter(b), Filter(c), Filter(d)) =>
        Int32Pipeline.sumFFFF(column, start, length, pred(a), pred(b), pred(c), pred(d))
      case List(Project(a), Filter(b), Filter(c), Filter(d)) =>
        Int32Pipeline.sumPFFF(column, start, length, proj(a), pred(b), pred(c), pred(d))
      case List(Filter(a), Project(b), Filter(c), Filter(d)) =>
        Int32Pipeline.sumFPFF(column, start, length, pred(a), proj(b), pred(c), pred(d))
      case List(Project(a), Project(b), Filter(c), Filter(d)) =>
        Int32Pipeline.sumPPFF(column, start, length, proj(a), proj(b), pred(c), pred(d))
      case List(Filter(a), Filter(b), Project(c), Filter(d)) =>
        Int32Pipeline.sumFFPF(column, start, length, pred(a), pred(b), proj(c), pred(d))
      case List(Project(a), Filter(b), Project(c), Filter(d)) =>
        Int32Pipeline.sumPFPF(column, start, length, proj(a), pred(b), proj(c), pred(d))
      case List(Filter(a), Project(b), Project(c), Filter(d)) =>
        Int32Pipeline.sumFPPF(column, start, length, pred(a), proj(b), proj(c), pred(d))
      case List(Project(a), Project(b), Project(c), Filter(d)) =>
        Int32Pipeline.sumPPPF(column, start, length, proj(a), proj(b), proj(c), pred(d))
      case List(Filter(a), Filter(b), Filter(c), Project(d)) =>
        Int32Pipeline.sumFFFP(column, start, length, pred(a), pred(b), pred(c), proj(d))
      case List(Project(a), Filter(b), Filter(c), Project(d)) =>
        Int32Pipeline.sumPFFP(column, start, length, proj(a), pred(b), pred(c), proj(d))
      case List(Filter(a), Project(b), Filter(c), Project(d)) =>
        Int32Pipeline.sumFPFP(column, start, length, pred(a), proj(b), pred(c), proj(d))
      case List(Project(a), Project(b), Filter(c), Project(d)) =>
        Int32Pipeline.sumPPFP(column, start, length, proj(a), proj(b), pred(c), proj(d))
      case List(Filter(a), Filter(b), Project(c), Project(d)) =>
        Int32Pipeline.sumFFPP(column, start, length, pred(a), pred(b), proj(c), proj(d))
      case List(Project(a), Filter(b), Project(c), Project(d)) =>
        Int32Pipeline.sumPFPP(column, start, length, proj(a), pred(b), proj(c), proj(d))
      case List(Filter(a), Project(b), Project(c), Project(d)) =>
        Int32Pipeline.sumFPPP(column, start, length, pred(a), proj(b), proj(c), proj(d))
      case List(Project(a), Project(b), Project(c), Project(d)) =>
        Int32Pipeline.sumPPPP(column, start, length, proj(a), proj(b), proj(c), proj(d))
      case List(Project(a)) => sumMapped(morsel, a)
      case _ => sumLonger(morsel, steps)

  /**
   * Sum an int chain that `lower` split after four steps. Five projects use the specialized loop.
   * Any other chain, including a filter among the steps, walks the steps and does not write.
   */
  def sumLonger(morsel: Morsel, steps: List[ColumnarPlanner.ElementStep]): Long =
    val column = Int32Pipeline.singleInt(morsel.batch)
    val start = morsel.start
    val length = morsel.length
    import ColumnarPlanner.ElementStep.*

    steps match
      case List(Project(a), Project(b), Project(c), Project(d), Project(e)) =>
        Int32Pipeline.sumPPPPP(column, start, length, proj(a), proj(b), proj(c), proj(d), proj(e))
      case _ =>
        val stages = compile(steps)
        Int32Pipeline.sumEncoded(
          column,
          start,
          length,
          hasFilter(steps),
          value => runSteps(stages, value),
        )

  /**
   * Count without writing the chain, including two to four steps. A filter drops rows. A map-only
   * chain keeps null slots.
   */
  def countLonger(morsel: Morsel, steps: List[ColumnarPlanner.ElementStep]): Long =
    val column = Int32Pipeline.singleInt(morsel.batch)
    val start = morsel.start
    val length = morsel.length
    val stages = compile(steps)
    Int32Pipeline.countEncoded(
      column,
      start,
      length,
      hasFilter(steps),
      value => runSteps(stages, value),
    )

  /** Sum one int projection. The mapped column is not written. */
  def sumMapped(morsel: Morsel, mapper: Any): Long =
    val column = Int32Pipeline.singleInt(morsel.batch)
    val start = morsel.start
    val length = morsel.length
    Int32Pipeline.sumProjected(column, start, length, proj(mapper))

  /**
   * Count a single int projection. The mapped column is not written. Null slots stay in the count.
   */
  def countMapped(morsel: Morsel, mapper: Any): Long =
    val column = Int32Pipeline.singleInt(morsel.batch)
    val start = morsel.start
    val length = morsel.length
    val project = proj(mapper)
    Int32Pipeline.countEncoded(
      column,
      start,
      length,
      compact = false,
      value => Int32Pipeline.encoded(project(value)),
    )

  private def proj(fn: Any): ColumnKernel.Int32Map =
    val function = fn.asInstanceOf[Int => Int]
    value => function(value)

  private def hasFilter(steps: List[ColumnarPlanner.ElementStep]): Boolean =
    steps.exists {
      case ColumnarPlanner.ElementStep.Filter(_) => true
      case ColumnarPlanner.ElementStep.Project(_) => false
    }

  private def compile(steps: List[ColumnarPlanner.ElementStep]): List[Int => Long] =
    steps.map {
      case ColumnarPlanner.ElementStep.Filter(fn) =>
        val predicate = fn.asInstanceOf[Int => Boolean]
        (value: Int) => if (predicate(value)) then Int32Pipeline.encoded(value) else 0L
      case ColumnarPlanner.ElementStep.Project(fn) =>
        val mapper = fn.asInstanceOf[Int => Int]
        (value: Int) => Int32Pipeline.encoded(mapper(value))
    }

  @tailrec
  private def runSteps(stages: List[Int => Long], value: Int): Long =
    stages match
      case Nil => Int32Pipeline.encoded(value)
      case stage :: rest =>
        val encoded = stage(value)
        if ((encoded & 1L) == 0L) then 0L
        else runSteps(rest, (encoded >> 1).toInt)

  /** Wrapping long sum. Does not write the chain. Specialized lengths unroll; the rest walk. */
  def sumLongs(morsel: Morsel, steps: List[ColumnarPlanner.ElementStep]): Long =
    val column = Int64Pipeline.single(morsel.batch)
    Int64Pipeline.sum(column, morsel.start, morsel.length, longSteps(steps))

  /** Long count without writing the chain. A map-only chain keeps null slots. */
  def countLongs(morsel: Morsel, steps: List[ColumnarPlanner.ElementStep]): Long =
    val column = Int64Pipeline.single(morsel.batch)
    Int64Pipeline.count(column, morsel.start, morsel.length, longSteps(steps))

  private def longSteps(steps: List[ColumnarPlanner.ElementStep]): List[Int64Pipeline.Step] =
    steps.map {
      case ColumnarPlanner.ElementStep.Filter(fn) =>
        // Named erasure boundary. A long filter is a runtime cast. A mistyped predicate throws
        // ClassCastException when the action runs, and that exception propagates.
        val predicate = fn.asInstanceOf[Long => Boolean]
        Int64Pipeline.Step.Filter(value => predicate(value))
      case ColumnarPlanner.ElementStep.Project(fn) =>
        // Named erasure boundary. declaredElement required apply$mcJJ$sp before this plan lowered.
        val mapper = fn.asInstanceOf[Long => Long]
        Int64Pipeline.Step.Project(value => mapper(value))
    }

  def sumFloats(batch: ColumnBatch, steps: List[ColumnarPlanner.ElementStep]): Double =
    import ColumnarPlanner.ElementStep.*

    def pred(fn: Any): ColumnKernel.Float64Predicate =
      val function = fn.asInstanceOf[Double => Boolean]
      value => function(value)

    def proj(fn: Any): ColumnKernel.Float64Map =
      val function = fn.asInstanceOf[Double => Double]
      value => function(value)

    steps match
      case List(Filter(a), Filter(b)) =>
        Float64Pipeline.sumFF(batch, pred(a), pred(b))
      case List(Project(a), Filter(b)) =>
        Float64Pipeline.sumPF(batch, proj(a), pred(b))
      case List(Filter(a), Project(b)) =>
        Float64Pipeline.sumFP(batch, pred(a), proj(b))
      case List(Project(a), Project(b)) =>
        Float64Pipeline.sumPP(batch, proj(a), proj(b))
      case List(Filter(a), Filter(b), Filter(c)) =>
        Float64Pipeline.sumFFF(batch, pred(a), pred(b), pred(c))
      case List(Project(a), Filter(b), Filter(c)) =>
        Float64Pipeline.sumPFF(batch, proj(a), pred(b), pred(c))
      case List(Filter(a), Project(b), Filter(c)) =>
        Float64Pipeline.sumFPF(batch, pred(a), proj(b), pred(c))
      case List(Project(a), Project(b), Filter(c)) =>
        Float64Pipeline.sumPPF(batch, proj(a), proj(b), pred(c))
      case List(Filter(a), Filter(b), Project(c)) =>
        Float64Pipeline.sumFFP(batch, pred(a), pred(b), proj(c))
      case List(Project(a), Filter(b), Project(c)) =>
        Float64Pipeline.sumPFP(batch, proj(a), pred(b), proj(c))
      case List(Filter(a), Project(b), Project(c)) =>
        Float64Pipeline.sumFPP(batch, pred(a), proj(b), proj(c))
      case List(Project(a), Project(b), Project(c)) =>
        Float64Pipeline.sumPPP(batch, proj(a), proj(b), proj(c))
      case List(Filter(a), Filter(b), Filter(c), Filter(d)) =>
        Float64Pipeline.sumFFFF(batch, pred(a), pred(b), pred(c), pred(d))
      case List(Project(a), Filter(b), Filter(c), Filter(d)) =>
        Float64Pipeline.sumPFFF(batch, proj(a), pred(b), pred(c), pred(d))
      case List(Filter(a), Project(b), Filter(c), Filter(d)) =>
        Float64Pipeline.sumFPFF(batch, pred(a), proj(b), pred(c), pred(d))
      case List(Project(a), Project(b), Filter(c), Filter(d)) =>
        Float64Pipeline.sumPPFF(batch, proj(a), proj(b), pred(c), pred(d))
      case List(Filter(a), Filter(b), Project(c), Filter(d)) =>
        Float64Pipeline.sumFFPF(batch, pred(a), pred(b), proj(c), pred(d))
      case List(Project(a), Filter(b), Project(c), Filter(d)) =>
        Float64Pipeline.sumPFPF(batch, proj(a), pred(b), proj(c), pred(d))
      case List(Filter(a), Project(b), Project(c), Filter(d)) =>
        Float64Pipeline.sumFPPF(batch, pred(a), proj(b), proj(c), pred(d))
      case List(Project(a), Project(b), Project(c), Filter(d)) =>
        Float64Pipeline.sumPPPF(batch, proj(a), proj(b), proj(c), pred(d))
      case List(Filter(a), Filter(b), Filter(c), Project(d)) =>
        Float64Pipeline.sumFFFP(batch, pred(a), pred(b), pred(c), proj(d))
      case List(Project(a), Filter(b), Filter(c), Project(d)) =>
        Float64Pipeline.sumPFFP(batch, proj(a), pred(b), pred(c), proj(d))
      case List(Filter(a), Project(b), Filter(c), Project(d)) =>
        Float64Pipeline.sumFPFP(batch, pred(a), proj(b), pred(c), proj(d))
      case List(Project(a), Project(b), Filter(c), Project(d)) =>
        Float64Pipeline.sumPPFP(batch, proj(a), proj(b), pred(c), proj(d))
      case List(Filter(a), Filter(b), Project(c), Project(d)) =>
        Float64Pipeline.sumFFPP(batch, pred(a), pred(b), proj(c), proj(d))
      case List(Project(a), Filter(b), Project(c), Project(d)) =>
        Float64Pipeline.sumPFPP(batch, proj(a), pred(b), proj(c), proj(d))
      case List(Filter(a), Project(b), Project(c), Project(d)) =>
        Float64Pipeline.sumFPPP(batch, pred(a), proj(b), proj(c), proj(d))
      case List(Project(a), Project(b), Project(c), Project(d)) =>
        Float64Pipeline.sumPPPP(batch, proj(a), proj(b), proj(c), proj(d))
      case List(Project(a)) => Float64Pipeline.sumProjected(batch, proj(a))
      case _ =>
        ColumnReduce.sumFloat64(
          Vector(floats(Morsel(batch, 0, batch.length), steps)),
        )

  /**
   * The 28 filter/project patterns for one element pipeline. The match is outside the row loop.
   * [[ints]], [[floats]], and [[strings]] fuse up to four steps; longer chains run in four-step
   * groups. [[longs]] runs the [[Int64Pipeline]] scan.
   */
  /** Scans the morsel. The output batch covers only that range. */
  def ints(morsel: Morsel, steps: List[ColumnarPlanner.ElementStep]): ColumnBatch =
    chunked(morsel, steps)(fusedInts)

  def floats(morsel: Morsel, steps: List[ColumnarPlanner.ElementStep]): ColumnBatch =
    chunked(morsel, steps)(fusedFloats)

  def strings(morsel: Morsel, steps: List[ColumnarPlanner.ElementStep]): ColumnBatch =
    chunked(morsel, steps)(fusedStrings)

  /** A chain past four steps runs as fused four-step groups, each over the last group's batch. */
  private def chunked(morsel: Morsel, steps: List[ColumnarPlanner.ElementStep])(
      fused: (Morsel, List[ColumnarPlanner.ElementStep]) => ColumnBatch,
  ): ColumnBatch =
    if steps.sizeIs <= 4 then fused(morsel, steps)
    else
      steps.grouped(4).drop(1).foldLeft(fused(morsel, steps.take(4))) { (batch, group) =>
        fused(Morsel(batch, 0, batch.length), group)
      }

  private def fusedInts(morsel: Morsel, steps: List[ColumnarPlanner.ElementStep]): ColumnBatch =
    import ColumnarPlanner.ElementStep.*

    def pred(fn: Any): ColumnKernel.Int32Predicate =
      val function = fn.asInstanceOf[Int => Boolean]
      value => function(value)

    def proj(fn: Any): ColumnKernel.Int32Map =
      val function = fn.asInstanceOf[Int => Int]
      value => function(value)

    steps match
      case List(Filter(a)) =>
        ColumnKernel.filterInt32(morsel.batch, 0, morsel.start, morsel.length, pred(a))
      case List(Project(a)) =>
        ColumnKernel.projectInt32(morsel.batch, 0, morsel.start, morsel.length, proj(a))
      case List(Filter(a), Filter(b)) =>
        Int32Fuse.FF(morsel, pred(a), pred(b))
      case List(Project(a), Filter(b)) =>
        Int32Fuse.PF(morsel, proj(a), pred(b))
      case List(Filter(a), Project(b)) =>
        Int32Fuse.FP(morsel, pred(a), proj(b))
      case List(Project(a), Project(b)) =>
        Int32Fuse.PP(morsel, proj(a), proj(b))
      case List(Filter(a), Filter(b), Filter(c)) =>
        Int32Fuse.FFF(morsel, pred(a), pred(b), pred(c))
      case List(Project(a), Filter(b), Filter(c)) =>
        Int32Fuse.PFF(morsel, proj(a), pred(b), pred(c))
      case List(Filter(a), Project(b), Filter(c)) =>
        Int32Fuse.FPF(morsel, pred(a), proj(b), pred(c))
      case List(Project(a), Project(b), Filter(c)) =>
        Int32Fuse.PPF(morsel, proj(a), proj(b), pred(c))
      case List(Filter(a), Filter(b), Project(c)) =>
        Int32Fuse.FFP(morsel, pred(a), pred(b), proj(c))
      case List(Project(a), Filter(b), Project(c)) =>
        Int32Fuse.PFP(morsel, proj(a), pred(b), proj(c))
      case List(Filter(a), Project(b), Project(c)) =>
        Int32Fuse.FPP(morsel, pred(a), proj(b), proj(c))
      case List(Project(a), Project(b), Project(c)) =>
        Int32Fuse.PPP(morsel, proj(a), proj(b), proj(c))
      case List(Filter(a), Filter(b), Filter(c), Filter(d)) =>
        Int32Fuse.FFFF(morsel, pred(a), pred(b), pred(c), pred(d))
      case List(Project(a), Filter(b), Filter(c), Filter(d)) =>
        Int32Fuse.PFFF(morsel, proj(a), pred(b), pred(c), pred(d))
      case List(Filter(a), Project(b), Filter(c), Filter(d)) =>
        Int32Fuse.FPFF(morsel, pred(a), proj(b), pred(c), pred(d))
      case List(Project(a), Project(b), Filter(c), Filter(d)) =>
        Int32Fuse.PPFF(morsel, proj(a), proj(b), pred(c), pred(d))
      case List(Filter(a), Filter(b), Project(c), Filter(d)) =>
        Int32Fuse.FFPF(morsel, pred(a), pred(b), proj(c), pred(d))
      case List(Project(a), Filter(b), Project(c), Filter(d)) =>
        Int32Fuse.PFPF(morsel, proj(a), pred(b), proj(c), pred(d))
      case List(Filter(a), Project(b), Project(c), Filter(d)) =>
        Int32Fuse.FPPF(morsel, pred(a), proj(b), proj(c), pred(d))
      case List(Project(a), Project(b), Project(c), Filter(d)) =>
        Int32Fuse.PPPF(morsel, proj(a), proj(b), proj(c), pred(d))
      case List(Filter(a), Filter(b), Filter(c), Project(d)) =>
        Int32Fuse.FFFP(morsel, pred(a), pred(b), pred(c), proj(d))
      case List(Project(a), Filter(b), Filter(c), Project(d)) =>
        Int32Fuse.PFFP(morsel, proj(a), pred(b), pred(c), proj(d))
      case List(Filter(a), Project(b), Filter(c), Project(d)) =>
        Int32Fuse.FPFP(morsel, pred(a), proj(b), pred(c), proj(d))
      case List(Project(a), Project(b), Filter(c), Project(d)) =>
        Int32Fuse.PPFP(morsel, proj(a), proj(b), pred(c), proj(d))
      case List(Filter(a), Filter(b), Project(c), Project(d)) =>
        Int32Fuse.FFPP(morsel, pred(a), pred(b), proj(c), proj(d))
      case List(Project(a), Filter(b), Project(c), Project(d)) =>
        Int32Fuse.PFPP(morsel, proj(a), pred(b), proj(c), proj(d))
      case List(Filter(a), Project(b), Project(c), Project(d)) =>
        Int32Fuse.FPPP(morsel, pred(a), proj(b), proj(c), proj(d))
      case List(Project(a), Project(b), Project(c), Project(d)) =>
        Int32Fuse.PPPP(morsel, proj(a), proj(b), proj(c), proj(d))
      case _ =>
        throw new IllegalStateException(s"unsupported ints pipeline of length ${steps.length}")

  /** Scans the morsel. The first step reads that range. Later steps read the owned batch. */
  def longs(morsel: Morsel, steps: List[ColumnarPlanner.ElementStep]): ColumnBatch =
    import ColumnarPlanner.ElementStep.*

    Int64Pipeline(
      morsel,
      steps.map {
        case Filter(fn) =>
          // Named erasure boundary. A long filter is a runtime cast.
          val predicate = fn.asInstanceOf[Long => Boolean]
          Int64Pipeline.Step.Filter(value => predicate(value))
        case Project(fn) =>
          // Named erasure boundary. declaredElement required apply$mcJJ$sp before lowering.
          val mapper = fn.asInstanceOf[Long => Long]
          Int64Pipeline.Step.Project(value => mapper(value))
      },
    )

  /** One fused scan of the morsel. The output batch covers only that range. */
  private def fusedFloats(morsel: Morsel, steps: List[ColumnarPlanner.ElementStep]): ColumnBatch =
    import ColumnarPlanner.ElementStep.*

    def pred(fn: Any): ColumnKernel.Float64Predicate =
      val function = fn.asInstanceOf[Double => Boolean]
      value => function(value)

    def proj(fn: Any): ColumnKernel.Float64Map =
      val function = fn.asInstanceOf[Double => Double]
      value => function(value)

    steps match
      case List(Filter(a)) =>
        ColumnKernel.filterFloat64(morsel.batch, 0, morsel.start, morsel.length, pred(a))
      case List(Project(a)) =>
        ColumnKernel.projectFloat64(morsel.batch, 0, morsel.start, morsel.length, proj(a))
      case List(Filter(a), Filter(b)) =>
        Float64Pipeline.FF(morsel, pred(a), pred(b))
      case List(Project(a), Filter(b)) =>
        Float64Pipeline.PF(morsel, proj(a), pred(b))
      case List(Filter(a), Project(b)) =>
        Float64Pipeline.FP(morsel, pred(a), proj(b))
      case List(Project(a), Project(b)) =>
        Float64Pipeline.PP(morsel, proj(a), proj(b))
      case List(Filter(a), Filter(b), Filter(c)) =>
        Float64Pipeline.FFF(morsel, pred(a), pred(b), pred(c))
      case List(Project(a), Filter(b), Filter(c)) =>
        Float64Pipeline.PFF(morsel, proj(a), pred(b), pred(c))
      case List(Filter(a), Project(b), Filter(c)) =>
        Float64Pipeline.FPF(morsel, pred(a), proj(b), pred(c))
      case List(Project(a), Project(b), Filter(c)) =>
        Float64Pipeline.PPF(morsel, proj(a), proj(b), pred(c))
      case List(Filter(a), Filter(b), Project(c)) =>
        Float64Pipeline.FFP(morsel, pred(a), pred(b), proj(c))
      case List(Project(a), Filter(b), Project(c)) =>
        Float64Pipeline.PFP(morsel, proj(a), pred(b), proj(c))
      case List(Filter(a), Project(b), Project(c)) =>
        Float64Pipeline.FPP(morsel, pred(a), proj(b), proj(c))
      case List(Project(a), Project(b), Project(c)) =>
        Float64Pipeline.PPP(morsel, proj(a), proj(b), proj(c))
      case List(Filter(a), Filter(b), Filter(c), Filter(d)) =>
        Float64Pipeline.FFFF(morsel, pred(a), pred(b), pred(c), pred(d))
      case List(Project(a), Filter(b), Filter(c), Filter(d)) =>
        Float64Pipeline.PFFF(morsel, proj(a), pred(b), pred(c), pred(d))
      case List(Filter(a), Project(b), Filter(c), Filter(d)) =>
        Float64Pipeline.FPFF(morsel, pred(a), proj(b), pred(c), pred(d))
      case List(Project(a), Project(b), Filter(c), Filter(d)) =>
        Float64Pipeline.PPFF(morsel, proj(a), proj(b), pred(c), pred(d))
      case List(Filter(a), Filter(b), Project(c), Filter(d)) =>
        Float64Pipeline.FFPF(morsel, pred(a), pred(b), proj(c), pred(d))
      case List(Project(a), Filter(b), Project(c), Filter(d)) =>
        Float64Pipeline.PFPF(morsel, proj(a), pred(b), proj(c), pred(d))
      case List(Filter(a), Project(b), Project(c), Filter(d)) =>
        Float64Pipeline.FPPF(morsel, pred(a), proj(b), proj(c), pred(d))
      case List(Project(a), Project(b), Project(c), Filter(d)) =>
        Float64Pipeline.PPPF(morsel, proj(a), proj(b), proj(c), pred(d))
      case List(Filter(a), Filter(b), Filter(c), Project(d)) =>
        Float64Pipeline.FFFP(morsel, pred(a), pred(b), pred(c), proj(d))
      case List(Project(a), Filter(b), Filter(c), Project(d)) =>
        Float64Pipeline.PFFP(morsel, proj(a), pred(b), pred(c), proj(d))
      case List(Filter(a), Project(b), Filter(c), Project(d)) =>
        Float64Pipeline.FPFP(morsel, pred(a), proj(b), pred(c), proj(d))
      case List(Project(a), Project(b), Filter(c), Project(d)) =>
        Float64Pipeline.PPFP(morsel, proj(a), proj(b), pred(c), proj(d))
      case List(Filter(a), Filter(b), Project(c), Project(d)) =>
        Float64Pipeline.FFPP(morsel, pred(a), pred(b), proj(c), proj(d))
      case List(Project(a), Filter(b), Project(c), Project(d)) =>
        Float64Pipeline.PFPP(morsel, proj(a), pred(b), proj(c), proj(d))
      case List(Filter(a), Project(b), Project(c), Project(d)) =>
        Float64Pipeline.FPPP(morsel, pred(a), proj(b), proj(c), proj(d))
      case List(Project(a), Project(b), Project(c), Project(d)) =>
        Float64Pipeline.PPPP(morsel, proj(a), proj(b), proj(c), proj(d))
      case _ =>
        throw new IllegalStateException(s"unsupported floats pipeline of length ${steps.length}")

  /**
   * One fused scan of the morsel. A project runs on empty cells and builds a new dictionary. A
   * filter-only chain shares the input dictionary.
   */
  private def fusedStrings(morsel: Morsel, steps: List[ColumnarPlanner.ElementStep]): ColumnBatch =
    import ColumnarPlanner.ElementStep.*

    def pred(fn: Any): ColumnKernel.Utf8Predicate =
      val function = fn.asInstanceOf[String => Boolean]
      value => function(value)

    def proj(fn: Any): ColumnKernel.Utf8Map =
      val function = fn.asInstanceOf[String => Any]
      value => ColumnarPlanner.stringResult(function(value))

    steps match
      case List(Filter(a)) =>
        ColumnKernel.filterUtf8(morsel.batch, 0, morsel.start, morsel.length, pred(a))
      case List(Project(a)) =>
        ColumnKernel.projectUtf8(morsel.batch, 0, morsel.start, morsel.length, proj(a))
      case List(Filter(a), Filter(b)) =>
        Utf8Pipeline.FF(morsel, pred(a), pred(b))
      case List(Project(a), Filter(b)) =>
        Utf8Pipeline.PF(morsel, proj(a), pred(b))
      case List(Filter(a), Project(b)) =>
        Utf8Pipeline.FP(morsel, pred(a), proj(b))
      case List(Project(a), Project(b)) =>
        Utf8Pipeline.PP(morsel, proj(a), proj(b))
      case List(Filter(a), Filter(b), Filter(c)) =>
        Utf8Pipeline.FFF(morsel, pred(a), pred(b), pred(c))
      case List(Project(a), Filter(b), Filter(c)) =>
        Utf8Pipeline.PFF(morsel, proj(a), pred(b), pred(c))
      case List(Filter(a), Project(b), Filter(c)) =>
        Utf8Pipeline.FPF(morsel, pred(a), proj(b), pred(c))
      case List(Project(a), Project(b), Filter(c)) =>
        Utf8Pipeline.PPF(morsel, proj(a), proj(b), pred(c))
      case List(Filter(a), Filter(b), Project(c)) =>
        Utf8Pipeline.FFP(morsel, pred(a), pred(b), proj(c))
      case List(Project(a), Filter(b), Project(c)) =>
        Utf8Pipeline.PFP(morsel, proj(a), pred(b), proj(c))
      case List(Filter(a), Project(b), Project(c)) =>
        Utf8Pipeline.FPP(morsel, pred(a), proj(b), proj(c))
      case List(Project(a), Project(b), Project(c)) =>
        Utf8Pipeline.PPP(morsel, proj(a), proj(b), proj(c))
      case List(Filter(a), Filter(b), Filter(c), Filter(d)) =>
        Utf8Pipeline.FFFF(morsel, pred(a), pred(b), pred(c), pred(d))
      case List(Project(a), Filter(b), Filter(c), Filter(d)) =>
        Utf8Pipeline.PFFF(morsel, proj(a), pred(b), pred(c), pred(d))
      case List(Filter(a), Project(b), Filter(c), Filter(d)) =>
        Utf8Pipeline.FPFF(morsel, pred(a), proj(b), pred(c), pred(d))
      case List(Project(a), Project(b), Filter(c), Filter(d)) =>
        Utf8Pipeline.PPFF(morsel, proj(a), proj(b), pred(c), pred(d))
      case List(Filter(a), Filter(b), Project(c), Filter(d)) =>
        Utf8Pipeline.FFPF(morsel, pred(a), pred(b), proj(c), pred(d))
      case List(Project(a), Filter(b), Project(c), Filter(d)) =>
        Utf8Pipeline.PFPF(morsel, proj(a), pred(b), proj(c), pred(d))
      case List(Filter(a), Project(b), Project(c), Filter(d)) =>
        Utf8Pipeline.FPPF(morsel, pred(a), proj(b), proj(c), pred(d))
      case List(Project(a), Project(b), Project(c), Filter(d)) =>
        Utf8Pipeline.PPPF(morsel, proj(a), proj(b), proj(c), pred(d))
      case List(Filter(a), Filter(b), Filter(c), Project(d)) =>
        Utf8Pipeline.FFFP(morsel, pred(a), pred(b), pred(c), proj(d))
      case List(Project(a), Filter(b), Filter(c), Project(d)) =>
        Utf8Pipeline.PFFP(morsel, proj(a), pred(b), pred(c), proj(d))
      case List(Filter(a), Project(b), Filter(c), Project(d)) =>
        Utf8Pipeline.FPFP(morsel, pred(a), proj(b), pred(c), proj(d))
      case List(Project(a), Project(b), Filter(c), Project(d)) =>
        Utf8Pipeline.PPFP(morsel, proj(a), proj(b), pred(c), proj(d))
      case List(Filter(a), Filter(b), Project(c), Project(d)) =>
        Utf8Pipeline.FFPP(morsel, pred(a), pred(b), proj(c), proj(d))
      case List(Project(a), Filter(b), Project(c), Project(d)) =>
        Utf8Pipeline.PFPP(morsel, proj(a), pred(b), proj(c), proj(d))
      case List(Filter(a), Project(b), Project(c), Project(d)) =>
        Utf8Pipeline.FPPP(morsel, pred(a), proj(b), proj(c), proj(d))
      case List(Project(a), Project(b), Project(c), Project(d)) =>
        Utf8Pipeline.PPPP(morsel, proj(a), proj(b), proj(c), proj(d))
      case _ =>
        throw new IllegalStateException(s"unsupported strings pipeline of length ${steps.length}")
