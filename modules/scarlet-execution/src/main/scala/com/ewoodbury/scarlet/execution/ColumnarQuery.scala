package com.ewoodbury.scarlet.execution

import scala.annotation.tailrec

import com.ewoodbury.scarlet.columnar.internal.*

/**
 * Fused element kernels: the kernel table rows a [[PhysicalOp.Pipeline]] dispatches to, and the
 * element-chain sums and counts the planner folds without writing a column.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Throw",
  ),
)
private[execution] object ColumnarQuery:

  /**
   * Sum an element chain without writing its output column. The match is outside the row loop. A
   * chain longer than four stays in that fold: five int maps call [[Int32Pipeline.sumPPPPP]], and
   * any other longer int chain walks its steps. [[countLonger]] counts two or more steps the same
   * way. [[countMapped]] counts one trailing int project. Survivors use [[Int32Pipeline.encoded]].
   * [[sumLongs]] unrolls the same arities as the int sums and does not match a step per row.
   * [[countLongs]] stays one walk. Neither writes the column, including a chain of five or six
   * steps.
   */
  def sumInts(morsel: Morsel, steps: List[PlanNarrow.ElementStep]): Long =
    val column = Int32Pipeline.singleInt(morsel.batch)
    val start = morsel.start
    val length = morsel.length
    import PlanNarrow.ElementStep.*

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
  def sumLonger(morsel: Morsel, steps: List[PlanNarrow.ElementStep]): Long =
    val column = Int32Pipeline.singleInt(morsel.batch)
    val start = morsel.start
    val length = morsel.length
    import PlanNarrow.ElementStep.*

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
  def countLonger(morsel: Morsel, steps: List[PlanNarrow.ElementStep]): Long =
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

  private def hasFilter(steps: List[PlanNarrow.ElementStep]): Boolean =
    steps.exists {
      case PlanNarrow.ElementStep.Filter(_) => true
      case PlanNarrow.ElementStep.Project(_) => false
    }

  private def compile(steps: List[PlanNarrow.ElementStep]): List[Int => Long] =
    steps.map {
      case PlanNarrow.ElementStep.Filter(fn) =>
        val predicate = fn.asInstanceOf[Int => Boolean]
        (value: Int) => if (predicate(value)) then Int32Pipeline.encoded(value) else 0L
      case PlanNarrow.ElementStep.Project(fn) =>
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
  def sumLongs(morsel: Morsel, steps: List[PlanNarrow.ElementStep]): Long =
    val column = Int64Pipeline.single(morsel.batch)
    Int64Pipeline.sum(column, morsel.start, morsel.length, longSteps(steps))

  /** Long count without writing the chain. A map-only chain keeps null slots. */
  def countLongs(morsel: Morsel, steps: List[PlanNarrow.ElementStep]): Long =
    val column = Int64Pipeline.single(morsel.batch)
    Int64Pipeline.count(column, morsel.start, morsel.length, longSteps(steps))

  private def longSteps(steps: List[PlanNarrow.ElementStep]): List[Int64Pipeline.Step] =
    steps.map {
      case PlanNarrow.ElementStep.Filter(fn) =>
        // Named erasure boundary. A long filter is a runtime cast. A mistyped predicate throws
        // ClassCastException when the action runs, and that exception propagates.
        val predicate = fn.asInstanceOf[Long => Boolean]
        Int64Pipeline.Step.Filter(value => predicate(value))
      case PlanNarrow.ElementStep.Project(fn) =>
        // Named erasure boundary. declaredElement required apply$mcJJ$sp before this plan lowered.
        val mapper = fn.asInstanceOf[Long => Long]
        Int64Pipeline.Step.Project(value => mapper(value))
    }

  def sumFloats(batch: ColumnBatch, steps: List[PlanNarrow.ElementStep]): Double =
    import PlanNarrow.ElementStep.*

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
   * The 28 filter/project patterns for one element pipeline. The shared shape classification is
   * outside the row loop; each type calls its typed unrolled kernel directly. [[ints]],
   * [[floats]], and [[strings]] fuse up to four steps; longer chains run in four-step groups.
   * [[longs]] runs the [[Int64Pipeline]] scan. An int or float scan covers only the morsel range.
   */
  def ints(morsel: Morsel, steps: List[PlanNarrow.ElementStep]): ColumnBatch =
    chunked(morsel, steps)(fusedInts)

  def floats(morsel: Morsel, steps: List[PlanNarrow.ElementStep]): ColumnBatch =
    chunked(morsel, steps)(fusedFloats)

  def strings(morsel: Morsel, steps: List[PlanNarrow.ElementStep]): ColumnBatch =
    chunked(morsel, steps)(fusedStrings)

  /** A chain past four steps runs as fused four-step groups, each over the last group's batch. */
  private def chunked(morsel: Morsel, steps: List[PlanNarrow.ElementStep])(
      fused: (Morsel, List[PlanNarrow.ElementStep]) => ColumnBatch,
  ): ColumnBatch =
    if steps.sizeIs <= 4 then fused(morsel, steps)
    else
      steps.grouped(4).drop(1).foldLeft(fused(morsel, steps.take(4))) { (batch, group) =>
        fused(Morsel(batch, 0, batch.length), group)
      }

  /**
   * The filter/project shape of one fused element chain of up to four steps. Ordinals follow the
   * bit code from `1` then one bit per step (filter 0, project 1); `Unsupported` is never a code.
   */
  private enum FusedShape:
    case F, P, FF, FP, PF, PP, FFF, FFP, FPF, FPP, PFF, PFP, PPF, PPP
    case FFFF, FFFP, FFPF, FFPP, FPFF, FPFP, FPPF, FPPP
    case PFFF, PFFP, PFPF, PFPP, PPFF, PPFP, PPPF, PPPP
    case Unsupported

  import FusedShape.*

  private def shapeOf(steps: List[PlanNarrow.ElementStep]): FusedShape =
    import PlanNarrow.ElementStep.*

    @tailrec
    def codeOf(remaining: List[PlanNarrow.ElementStep], code: Int): Int =
      remaining match
        case Nil => code
        case Filter(_) :: rest => codeOf(rest, code << 1)
        case Project(_) :: rest => codeOf(rest, (code << 1) | 1)

    val code = codeOf(steps, 1)
    if code >= 2 && code <= 31 then FusedShape.fromOrdinal(code - 2)
    else Unsupported

  private def fusedInts(morsel: Morsel, steps: List[PlanNarrow.ElementStep]): ColumnBatch =
    import PlanNarrow.ElementStep.*

    def pred(fn: Any): ColumnKernel.Int32Predicate =
      val function = fn.asInstanceOf[Int => Boolean]
      value => function(value)

    def proj(fn: Any): ColumnKernel.Int32Map =
      val function = fn.asInstanceOf[Int => Int]
      value => function(value)

    def at(index: Int): Any =
      steps.drop(index) match
        case Filter(fn) :: _ => fn
        case Project(fn) :: _ => fn
        case Nil => throw new IllegalStateException(s"missing step $index")

    shapeOf(steps) match
      case F => ColumnKernel.filterInt32(morsel.batch, 0, morsel.start, morsel.length, pred(at(0)))
      case P =>
        ColumnKernel.projectInt32(morsel.batch, 0, morsel.start, morsel.length, proj(at(0)))
      case FF => Int32Fuse.FF(morsel, pred(at(0)), pred(at(1)))
      case PF => Int32Fuse.PF(morsel, proj(at(0)), pred(at(1)))
      case FP => Int32Fuse.FP(morsel, pred(at(0)), proj(at(1)))
      case PP => Int32Fuse.PP(morsel, proj(at(0)), proj(at(1)))
      case FFF => Int32Fuse.FFF(morsel, pred(at(0)), pred(at(1)), pred(at(2)))
      case PFF => Int32Fuse.PFF(morsel, proj(at(0)), pred(at(1)), pred(at(2)))
      case FPF => Int32Fuse.FPF(morsel, pred(at(0)), proj(at(1)), pred(at(2)))
      case PPF => Int32Fuse.PPF(morsel, proj(at(0)), proj(at(1)), pred(at(2)))
      case FFP => Int32Fuse.FFP(morsel, pred(at(0)), pred(at(1)), proj(at(2)))
      case PFP => Int32Fuse.PFP(morsel, proj(at(0)), pred(at(1)), proj(at(2)))
      case FPP => Int32Fuse.FPP(morsel, pred(at(0)), proj(at(1)), proj(at(2)))
      case PPP => Int32Fuse.PPP(morsel, proj(at(0)), proj(at(1)), proj(at(2)))
      case FFFF => Int32Fuse.FFFF(morsel, pred(at(0)), pred(at(1)), pred(at(2)), pred(at(3)))
      case PFFF => Int32Fuse.PFFF(morsel, proj(at(0)), pred(at(1)), pred(at(2)), pred(at(3)))
      case FPFF => Int32Fuse.FPFF(morsel, pred(at(0)), proj(at(1)), pred(at(2)), pred(at(3)))
      case PPFF => Int32Fuse.PPFF(morsel, proj(at(0)), proj(at(1)), pred(at(2)), pred(at(3)))
      case FFPF => Int32Fuse.FFPF(morsel, pred(at(0)), pred(at(1)), proj(at(2)), pred(at(3)))
      case PFPF => Int32Fuse.PFPF(morsel, proj(at(0)), pred(at(1)), proj(at(2)), pred(at(3)))
      case FPPF => Int32Fuse.FPPF(morsel, pred(at(0)), proj(at(1)), proj(at(2)), pred(at(3)))
      case PPPF => Int32Fuse.PPPF(morsel, proj(at(0)), proj(at(1)), proj(at(2)), pred(at(3)))
      case FFFP => Int32Fuse.FFFP(morsel, pred(at(0)), pred(at(1)), pred(at(2)), proj(at(3)))
      case PFFP => Int32Fuse.PFFP(morsel, proj(at(0)), pred(at(1)), pred(at(2)), proj(at(3)))
      case FPFP => Int32Fuse.FPFP(morsel, pred(at(0)), proj(at(1)), pred(at(2)), proj(at(3)))
      case PPFP => Int32Fuse.PPFP(morsel, proj(at(0)), proj(at(1)), pred(at(2)), proj(at(3)))
      case FFPP => Int32Fuse.FFPP(morsel, pred(at(0)), pred(at(1)), proj(at(2)), proj(at(3)))
      case PFPP => Int32Fuse.PFPP(morsel, proj(at(0)), pred(at(1)), proj(at(2)), proj(at(3)))
      case FPPP => Int32Fuse.FPPP(morsel, pred(at(0)), proj(at(1)), proj(at(2)), proj(at(3)))
      case PPPP => Int32Fuse.PPPP(morsel, proj(at(0)), proj(at(1)), proj(at(2)), proj(at(3)))
      case Unsupported =>
        throw new IllegalStateException(s"unsupported ints pipeline of length ${steps.length}")

  /** Scans the morsel. The first step reads that range. Later steps read the owned batch. */
  def longs(morsel: Morsel, steps: List[PlanNarrow.ElementStep]): ColumnBatch =
    import PlanNarrow.ElementStep.*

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
  private def fusedFloats(morsel: Morsel, steps: List[PlanNarrow.ElementStep]): ColumnBatch =
    import PlanNarrow.ElementStep.*

    def pred(fn: Any): ColumnKernel.Float64Predicate =
      val function = fn.asInstanceOf[Double => Boolean]
      value => function(value)

    def proj(fn: Any): ColumnKernel.Float64Map =
      val function = fn.asInstanceOf[Double => Double]
      value => function(value)

    def at(index: Int): Any =
      steps.drop(index) match
        case Filter(fn) :: _ => fn
        case Project(fn) :: _ => fn
        case Nil => throw new IllegalStateException(s"missing step $index")

    shapeOf(steps) match
      case F =>
        ColumnKernel.filterFloat64(morsel.batch, 0, morsel.start, morsel.length, pred(at(0)))
      case P =>
        ColumnKernel.projectFloat64(morsel.batch, 0, morsel.start, morsel.length, proj(at(0)))
      case FF => Float64Pipeline.FF(morsel, pred(at(0)), pred(at(1)))
      case PF => Float64Pipeline.PF(morsel, proj(at(0)), pred(at(1)))
      case FP => Float64Pipeline.FP(morsel, pred(at(0)), proj(at(1)))
      case PP => Float64Pipeline.PP(morsel, proj(at(0)), proj(at(1)))
      case FFF => Float64Pipeline.FFF(morsel, pred(at(0)), pred(at(1)), pred(at(2)))
      case PFF => Float64Pipeline.PFF(morsel, proj(at(0)), pred(at(1)), pred(at(2)))
      case FPF => Float64Pipeline.FPF(morsel, pred(at(0)), proj(at(1)), pred(at(2)))
      case PPF => Float64Pipeline.PPF(morsel, proj(at(0)), proj(at(1)), pred(at(2)))
      case FFP => Float64Pipeline.FFP(morsel, pred(at(0)), pred(at(1)), proj(at(2)))
      case PFP => Float64Pipeline.PFP(morsel, proj(at(0)), pred(at(1)), proj(at(2)))
      case FPP => Float64Pipeline.FPP(morsel, pred(at(0)), proj(at(1)), proj(at(2)))
      case PPP => Float64Pipeline.PPP(morsel, proj(at(0)), proj(at(1)), proj(at(2)))
      case FFFF => Float64Pipeline.FFFF(morsel, pred(at(0)), pred(at(1)), pred(at(2)), pred(at(3)))
      case PFFF => Float64Pipeline.PFFF(morsel, proj(at(0)), pred(at(1)), pred(at(2)), pred(at(3)))
      case FPFF => Float64Pipeline.FPFF(morsel, pred(at(0)), proj(at(1)), pred(at(2)), pred(at(3)))
      case PPFF => Float64Pipeline.PPFF(morsel, proj(at(0)), proj(at(1)), pred(at(2)), pred(at(3)))
      case FFPF => Float64Pipeline.FFPF(morsel, pred(at(0)), pred(at(1)), proj(at(2)), pred(at(3)))
      case PFPF => Float64Pipeline.PFPF(morsel, proj(at(0)), pred(at(1)), proj(at(2)), pred(at(3)))
      case FPPF => Float64Pipeline.FPPF(morsel, pred(at(0)), proj(at(1)), proj(at(2)), pred(at(3)))
      case PPPF => Float64Pipeline.PPPF(morsel, proj(at(0)), proj(at(1)), proj(at(2)), pred(at(3)))
      case FFFP => Float64Pipeline.FFFP(morsel, pred(at(0)), pred(at(1)), pred(at(2)), proj(at(3)))
      case PFFP => Float64Pipeline.PFFP(morsel, proj(at(0)), pred(at(1)), pred(at(2)), proj(at(3)))
      case FPFP => Float64Pipeline.FPFP(morsel, pred(at(0)), proj(at(1)), pred(at(2)), proj(at(3)))
      case PPFP => Float64Pipeline.PPFP(morsel, proj(at(0)), proj(at(1)), pred(at(2)), proj(at(3)))
      case FFPP => Float64Pipeline.FFPP(morsel, pred(at(0)), pred(at(1)), proj(at(2)), proj(at(3)))
      case PFPP => Float64Pipeline.PFPP(morsel, proj(at(0)), pred(at(1)), proj(at(2)), proj(at(3)))
      case FPPP => Float64Pipeline.FPPP(morsel, pred(at(0)), proj(at(1)), proj(at(2)), proj(at(3)))
      case PPPP => Float64Pipeline.PPPP(morsel, proj(at(0)), proj(at(1)), proj(at(2)), proj(at(3)))
      case Unsupported =>
        throw new IllegalStateException(s"unsupported floats pipeline of length ${steps.length}")

  /**
   * One fused scan of the morsel. A project runs on empty cells and builds a new dictionary. A
   * filter-only chain shares the input dictionary.
   */
  private def fusedStrings(morsel: Morsel, steps: List[PlanNarrow.ElementStep]): ColumnBatch =
    import PlanNarrow.ElementStep.*

    def pred(fn: Any): ColumnKernel.Utf8Predicate =
      val function = fn.asInstanceOf[String => Boolean]
      value => function(value)

    def proj(fn: Any): ColumnKernel.Utf8Map =
      val function = fn.asInstanceOf[String => Any]
      value => PlanInfo.stringResult(function(value))

    def at(index: Int): Any =
      steps.drop(index) match
        case Filter(fn) :: _ => fn
        case Project(fn) :: _ => fn
        case Nil => throw new IllegalStateException(s"missing step $index")

    shapeOf(steps) match
      case F => ColumnKernel.filterUtf8(morsel.batch, 0, morsel.start, morsel.length, pred(at(0)))
      case P => ColumnKernel.projectUtf8(morsel.batch, 0, morsel.start, morsel.length, proj(at(0)))
      case FF => Utf8Pipeline.FF(morsel, pred(at(0)), pred(at(1)))
      case PF => Utf8Pipeline.PF(morsel, proj(at(0)), pred(at(1)))
      case FP => Utf8Pipeline.FP(morsel, pred(at(0)), proj(at(1)))
      case PP => Utf8Pipeline.PP(morsel, proj(at(0)), proj(at(1)))
      case FFF => Utf8Pipeline.FFF(morsel, pred(at(0)), pred(at(1)), pred(at(2)))
      case PFF => Utf8Pipeline.PFF(morsel, proj(at(0)), pred(at(1)), pred(at(2)))
      case FPF => Utf8Pipeline.FPF(morsel, pred(at(0)), proj(at(1)), pred(at(2)))
      case PPF => Utf8Pipeline.PPF(morsel, proj(at(0)), proj(at(1)), pred(at(2)))
      case FFP => Utf8Pipeline.FFP(morsel, pred(at(0)), pred(at(1)), proj(at(2)))
      case PFP => Utf8Pipeline.PFP(morsel, proj(at(0)), pred(at(1)), proj(at(2)))
      case FPP => Utf8Pipeline.FPP(morsel, pred(at(0)), proj(at(1)), proj(at(2)))
      case PPP => Utf8Pipeline.PPP(morsel, proj(at(0)), proj(at(1)), proj(at(2)))
      case FFFF => Utf8Pipeline.FFFF(morsel, pred(at(0)), pred(at(1)), pred(at(2)), pred(at(3)))
      case PFFF => Utf8Pipeline.PFFF(morsel, proj(at(0)), pred(at(1)), pred(at(2)), pred(at(3)))
      case FPFF => Utf8Pipeline.FPFF(morsel, pred(at(0)), proj(at(1)), pred(at(2)), pred(at(3)))
      case PPFF => Utf8Pipeline.PPFF(morsel, proj(at(0)), proj(at(1)), pred(at(2)), pred(at(3)))
      case FFPF => Utf8Pipeline.FFPF(morsel, pred(at(0)), pred(at(1)), proj(at(2)), pred(at(3)))
      case PFPF => Utf8Pipeline.PFPF(morsel, proj(at(0)), pred(at(1)), proj(at(2)), pred(at(3)))
      case FPPF => Utf8Pipeline.FPPF(morsel, pred(at(0)), proj(at(1)), proj(at(2)), pred(at(3)))
      case PPPF => Utf8Pipeline.PPPF(morsel, proj(at(0)), proj(at(1)), proj(at(2)), pred(at(3)))
      case FFFP => Utf8Pipeline.FFFP(morsel, pred(at(0)), pred(at(1)), pred(at(2)), proj(at(3)))
      case PFFP => Utf8Pipeline.PFFP(morsel, proj(at(0)), pred(at(1)), pred(at(2)), proj(at(3)))
      case FPFP => Utf8Pipeline.FPFP(morsel, pred(at(0)), proj(at(1)), pred(at(2)), proj(at(3)))
      case PPFP => Utf8Pipeline.PPFP(morsel, proj(at(0)), proj(at(1)), pred(at(2)), proj(at(3)))
      case FFPP => Utf8Pipeline.FFPP(morsel, pred(at(0)), pred(at(1)), proj(at(2)), proj(at(3)))
      case PFPP => Utf8Pipeline.PFPP(morsel, proj(at(0)), pred(at(1)), proj(at(2)), proj(at(3)))
      case FPPP => Utf8Pipeline.FPPP(morsel, pred(at(0)), proj(at(1)), proj(at(2)), proj(at(3)))
      case PPPP => Utf8Pipeline.PPPP(morsel, proj(at(0)), proj(at(1)), proj(at(2)), proj(at(3)))
      case Unsupported =>
        throw new IllegalStateException(s"unsupported strings pipeline of length ${steps.length}")
