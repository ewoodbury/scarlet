package com.ewoodbury.scarlet.columnar.internal

import java.util.concurrent.atomic.AtomicInteger

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.Check.require
import com.ewoodbury.scarlet.core.internal.{
  ColumnCompare,
  ColumnExpr,
  ColumnLiteral,
  CompareOp,
  DecimalRules,
}

/**
 * Runs a partition's narrow steps: filter, project, and compute.
 *
 * A run of int, long, and double arithmetic and compares, bool `AND`/`OR`/`NOT`, scalar literals,
 * and filters on those kinds is one pass over chunks of [[ChunkRows]] rows. A chunk keeps a
 * selection of chunk rows. A filter narrows the selection and copies no column. A literal is a
 * constant, not a column per row. Long add, subtract, multiply, and divide by a literal of
 * magnitude at least 2 build one per-row function, not a scratch column each: a filter on a long
 * `k - k / 3 * 3 <> 0` is one test per row with a multiply-shift quotient. That function is
 * written to a column only when a step other than such an op or a compare reads it. A step reads
 * only selected rows, so a divide by a present zero fails on exactly the rows the column-at-a-time
 * order reaches. Values and nulls follow [[WideExpr]]: a null input gives a null, `WHERE` keeps
 * only true, and a null slot of an output column stores 0. Survivors are copied out once, at the
 * end of the run. Decimal add, subtract, and multiply are exact, by [[NarrowDecimal]]. Consecutive
 * int, long, and double user calls run in one loop, including a numeric cast between two of them.
 * A text, decimal divide, float, cast, case, or list step, or one on a decimal kind of more than
 * 18 digits, runs alone through [[WideExpr]] or [[WideBatch]], and the next run starts after it.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.Equals",
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.SeqApply",
    "org.wartremover.warts.SeqUpdated",
  ),
)
private[scarlet] object NarrowPipeline:
  import NarrowKernels.*

  enum Step:
    case Filter(column: Int, compare: ColumnCompare)
    case Project(spec: Vector[(Int, String)])
    case Compute(expr: ColumnExpr, name: String)

  /** Rows per chunk. A chunk's scratch columns stay in the core's cache. */
  val ChunkRows: Int = 4096

  def run(
      fields: Vector[ColumnField],
      batch: ColumnBatch,
      steps: Vector[Step],
  ): (Vector[ColumnField], ColumnBatch) = run(fields, batch, steps, 0, batch.length)

  /** Runs `steps` on rows `[from, until)` of `batch` only. */
  def run(
      fields: Vector[ColumnField],
      batch: ColumnBatch,
      steps: Vector[Step],
      from: Int,
      until: Int,
  ): (Vector[ColumnField], ColumnBatch) =
    try runSteps(fields, batch, steps, from, until)
    catch
      case failure: ScarletUserFailure => throw failure
      case failure: IllegalArgumentException if failure.getMessage == "integer overflow" =>
        throw com.ewoodbury.scarlet.core.internal.ScarletFailure.user(failure.getMessage)

  /** [[run]], before a raw integer overflow is a named refusal. */
  private def runSteps(
      fields: Vector[ColumnField],
      batch: ColumnBatch,
      steps: Vector[Step],
      from: Int,
      until: Int,
  ): (Vector[ColumnField], ColumnBatch) =
    require(0 <= from && from <= until && until <= batch.length, s"rows $from until $until")
    var names = fields
    var rows = batch
    var start = from
    var end = until
    var at = 0
    while at < steps.length || start != 0 || end != rows.length do
      val whole = start == 0 && end == rows.length
      // A whole batch whose next step cannot start a pass builds no plan.
      val plan =
        if whole && (!opens(names, steps(at)) || picksOnly(steps, at)) then null
        else new Plan(names, rows, start, end)
      // A piece is copied out in any case, so its plan also takes steps that only choose columns.
      val taken =
        if plan == null then 0 else if whole then plan.take(steps, at) else plan.takeAny(steps, at)
      val next =
        if taken > 0 then
          at += taken
          plan.execute()
        else if !whole then plan.execute()
        else
          val (skip, out) = fusedOrSingle(names, rows, steps, at)
          at += skip
          out
      names = next._1
      rows = next._2
      start = 0
      end = rows.length
    (names, rows)

  /**
   * [[run]] of the same steps on one small batch after another, as a scan's chunks. A plan and its
   * scratch columns serve every batch whose columns have the shape of the first one's. A step that
   * no plan takes, as one on text, only ends the plan before it. For one thread.
   */
  final class Repeated(fields: Vector[ColumnField], steps: Vector[Step]):
    // The plan that starts at each step, if one does, and how many steps it takes.
    private val plans = new Array[Plan](steps.length)
    private val taken = new Array[Int](steps.length)
    // The plans that made the last result.
    private val ran = new Array[Boolean](steps.length)
    // The columns to keep when that is all the steps do.
    private val picks: Option[Vector[Int]] =
      Option.when(picksOnly(steps, 0)) {
        steps.foldLeft(fields.indices.toVector) {
          case (now, Step.Project(spec)) => spec.flatMap((from, _) => now.lift(from))
          case (now, _) => now
        }
      }

    /** Nothing reads the last result again, so the next one may take its arrays. */
    def reuse(): Unit = plans.indices.foreach(at => if ran(at) then plans(at).reuse())

    def run(batch: ColumnBatch): ColumnBatch =
      java.util.Arrays.fill(ran, false)
      picks.fold(planned(batch))(WideBatch.project(batch, _))

    private def planned(batch: ColumnBatch): ColumnBatch =
      var names = fields
      var rows = batch
      var at = 0
      while at < steps.length && rows.length > 0 do
        val plan = planAt(names, rows, at)
        val (skip, next) =
          if plan != null then (taken(at), plan.execute())
          else fusedOrSingle(names, rows, steps, at)
        ran(at) = plan != null && (plan eq plans(at))
        at += skip
        names = next._1
        rows = next._2
      if at == steps.length then rows else NarrowPipeline.run(names, rows, steps.drop(at))._2

    /** A plan of the steps from `at` on for `rows`, or null when none takes the first of them. */
    private def planAt(names: Vector[ColumnField], rows: ColumnBatch, at: Int): Plan =
      val old = plans(at)
      if old != null && old.rebind(rows) then old
      else if !opens(names, steps(at)) || picksOnly(steps, at) then null
      else
        val next = new Plan(names, rows, 0, rows.length)
        taken(at) = next.take(steps, at)
        plans(at) = if taken(at) > 0 && next.repeats then next else null
        if taken(at) > 0 then next else null

  /**
   * Rows of `[from, until)` that survive `steps`, without copying them out, when one chunked pass
   * runs every step. Every step is still evaluated, so errors match [[run]].
   */
  def count(
      fields: Vector[ColumnField],
      batch: ColumnBatch,
      steps: Vector[Step],
      from: Int,
      until: Int,
  ): Option[Long] =
    val plan = new Plan(fields, batch, from, until)
    Option.when(steps.nonEmpty && plan.take(steps, 0) == steps.length)(plan.count())

  private val countKeptCalls = new AtomicInteger

  /** [[countKept]] entries since [[resetCountKeptCallsForTest]]. */
  def countKeptCallsForTest: Int = countKeptCalls.get()

  def resetCountKeptCallsForTest(): Unit = countKeptCalls.set(0)

  /**
   * Count of the rows of a null-free int pair batch that survive opaque int keeps, such as a typed
   * `filterKeys` or `filterValues`: the same chunked kernels [[count]] runs, with the keeps as
   * narrow kernels and the last one tallying the survivors. Nothing is copied out.
   */
  def countKept(
      batch: ColumnBatch,
      keeps: List[(Int, Int => Boolean)],
      from: Int,
      until: Int,
  ): Long =
    val _ = countKeptCalls.incrementAndGet()
    val plan = new Plan(PairFold.PairFields, batch, from, until)
    keeps.foreach(plan.keepInts)
    plan.count()

  /** True when one chunked pass runs every one of `steps`, so [[count]] and [[sum]] apply. */
  def fusesAll(fields: Vector[ColumnField], batch: ColumnBatch, steps: Vector[Step]): Boolean =
    steps.nonEmpty && new Plan(fields, batch, 0, batch.length).take(steps, 0) == steps.length

  /**
   * Sum of long column `ordinal` over the survivors of `steps`, when [[fusesAll]] holds. Nulls are
   * skipped and the total wraps, like [[ColumnReduce.sumInt64]]. Nothing is copied out.
   */
  def sum(
      fields: Vector[ColumnField],
      batch: ColumnBatch,
      steps: Vector[Step],
      ordinal: Int,
      from: Int,
      until: Int,
  ): Option[Long] =
    val plan = new Plan(fields, batch, from, until)
    if steps.nonEmpty && plan.take(steps, 0) == steps.length then plan.sum(ordinal) else None

  /** Receives the survivors of a [[fold]]: an int or long key and an int or long value. */
  trait RowSink:
    def add(key: Long, keyPresent: Boolean, value: Long, valuePresent: Boolean): Unit

    /** Called once before the pass when the key is an unchanged batch column. */
    def keyColumn(column: Column, from: Int, until: Int): Unit

  /**
   * Feeds every survivor's key and value to `sink` in one chunked pass, when [[fusesAll]] holds
   * and both columns are int or long after the steps. Every step is still evaluated, so errors
   * match [[run]]. False, with nothing evaluated, otherwise.
   */
  def fold(
      fields: Vector[ColumnField],
      batch: ColumnBatch,
      steps: Vector[Step],
      key: Int,
      value: Int,
      from: Int,
      until: Int,
      sink: RowSink,
  ): Boolean =
    val plan = new Plan(fields, batch, from, until)
    steps.nonEmpty && plan.take(steps, 0) == steps.length && plan.fold(key, value, sink)

  /** One int or long batch column's chunk arrays for [[foldAffine]]: presence, and base offset. */
  final class AffineSource(
      val ints: Array[Int],
      val longs: Array[Long],
      val pres: Array[Boolean],
      val off: Int,
  )

  /** Receives each chunk's survivors for [[foldAffine]], one view per requested source. */
  trait AffineSink:
    def chunk(sources: Array[AffineSource], dense: Boolean, sel: Array[Int], n: Int): Unit

  /**
   * Feeds each survivor's source values to `sink` in one chunked pass over `filterSteps` only.
   * `sources` are field ordinals of int or long batch columns. The compute steps that would read
   * them are not planned here: a caller fusing sums of `source + literal` applies the literal
   * itself, so no computed column is ever materialized. False, with nothing evaluated, when a
   * filter step does not fuse or a source is not an int or long batch column.
   */
  def foldAffine(
      fields: Vector[ColumnField],
      batch: ColumnBatch,
      filterSteps: Vector[Step],
      sources: Vector[Int],
      from: Int,
      until: Int,
      sink: AffineSink,
  ): Boolean =
    val plan = new Plan(fields, batch, from, until)
    (filterSteps.isEmpty || plan.take(filterSteps, 0) == filterSteps.length) &&
    plan.foldSources(sources, sink)

  /**
   * [[fold]] of key 0 and value 1 of a null-free int pair batch under opaque int filters, such as
   * a typed `filterKeys` or `filterValues`. Each `(ordinal, keep)` narrows the chunk selection as
   * a fused compare does, and the survivors go to `sink`.
   */
  def foldKept(
      batch: ColumnBatch,
      keeps: List[(Int, Int => Boolean)],
      from: Int,
      until: Int,
      sink: RowSink,
  ): Unit =
    val plan = new Plan(PairFold.PairFields, batch, from, until)
    keeps.foreach(plan.keepInts)
    val _ = plan.fold(0, 1, sink)

  /** True when [[run]] evaluates `expr` in a chunked pass rather than through [[WideExpr]]. */
  def fuses(fields: Vector[ColumnField], expr: ColumnExpr): Boolean =
    computable(expr, fields.map(field => code(field.kind)))

  /** False when `step` cannot be the first fused step, judged from field kinds alone. */
  private def opens(fields: Vector[ColumnField], step: Step): Boolean = step match
    case Step.Filter(column, _) =>
      fields.lift(column).map(field => code(field.kind)).exists(k => k != Other)
    case Step.Compute(expr, _) => computable(expr, fields.map(field => code(field.kind)))
    case Step.Project(_) => true

  /** True when the steps from `from` on only choose and rename columns. */
  private[scarlet] def picksOnly(steps: Vector[Step], from: Int): Boolean =
    steps.lastIndexWhere {
      case Step.Project(_) => false
      case Step.Filter(_, _) | Step.Compute(_, _) => true
    } < from

  /** One fused user-call run, or the single step at `at` when that run does not apply. */
  private def fusedOrSingle(
      names: Vector[ColumnField],
      rows: ColumnBatch,
      steps: Vector[Step],
      at: Int,
  ): (Int, (Vector[ColumnField], ColumnBatch)) =
    val fused = FusedUserCalls.take(names, steps, at)
    if fused > 0 then (fused, FusedUserCalls.run(names, rows, steps.slice(at, at + fused)))
    else (1, single(names, rows, steps(at)))

  private def single(
      fields: Vector[ColumnField],
      batch: ColumnBatch,
      step: Step,
  ): (Vector[ColumnField], ColumnBatch) = step match
    case Step.Filter(column, compare) => (fields, WideBatch.filter(batch, column, compare))
    case Step.Project(spec) =>
      (renamed(fields, spec), WideBatch.project(batch, spec.map((ordinal, _) => ordinal)))
    case Step.Compute(expr, name) => WideExpr.append(batch, fields, expr, name)

  private[internal] def renamed(fields: Vector[ColumnField], spec: Vector[(Int, String)]) =
    spec.map { (ordinal, name) =>
      fields
        .lift(ordinal)
        .getOrElse(
          throw new IllegalArgumentException(
            s"project column $ordinal outside width ${fields.size}",
          ),
        )
        .copy(name = name)
    }

  private[internal] def code(kind: ColumnKind): Int = kind match
    case ColumnKind.Unsupported(_) | _: ColumnKind.Nested => Other
    case ColumnKind.Int32 => I
    case ColumnKind.Int64 => L
    case ColumnKind.Float64 => D
    case ColumnKind.Bool => B
    case ColumnKind.Float32 => F
    case ColumnKind.Decimal(precision, _) =>
      if precision > DecimalRules.MaxPrecision then W else M
    case ColumnKind.Utf8 => U
    case ColumnKind.Date => A
    case ColumnKind.Timestamp => S
    case ColumnKind.Time => T
    case ColumnKind.Binary => N
    case ColumnKind.Uuid => Q

  private[internal] def numeric(kind: Int): Boolean = kind == I || kind == L || kind == D

  private def readable(kind: Int): Boolean = numeric(kind) || kind == F || kind == M

  /** The kind both sides are read at, when this pass can compute `op` on them. */
  private[internal] def common(left: Int, right: Int): Option[Int] =
    if left == M || right == M then
      if (left == M && (right == F || right == D)) || (right == M && (left == F || left == D))
      then Some(D)
      else None
    else if numeric(left) && numeric(right) then Some(math.max(left, right))
    else if (left == F && right == D) || (left == D && right == F) then Some(D)
    else None

  private[internal] def computable(expr: ColumnExpr, kinds: Vector[Int]): Boolean =
    def at(ordinal: Int) = kinds.lift(ordinal).getOrElse(Other)
    def arithmetic(left: Int, right: Int) =
      readable(at(left)) && readable(at(right)) && common(at(left), at(right)).isDefined
    def exact(left: Int, right: Int) = (at(left), at(right)) match
      case (M, M | I) | (I, M) => true
      case _ => arithmetic(left, right)
    expr match
      case ColumnExpr.Add(left, right) => exact(left, right)
      case ColumnExpr.Sub(left, right) => exact(left, right)
      case ColumnExpr.Mul(left, right) => exact(left, right)
      case ColumnExpr.Div(left, right) => arithmetic(left, right)
      case ColumnExpr.Rem(left, right) => arithmetic(left, right)
      case ColumnExpr.Compare(CompareOp.Like | CompareOp.Unlike, _, _) => false
      case ColumnExpr.Compare(_, left, right) => arithmetic(left, right)
      case ColumnExpr.And(left, right) => at(left) == B && at(right) == B
      case ColumnExpr.Or(left, right) => at(left) == B && at(right) == B
      case ColumnExpr.Not(input) => at(input) == B
      case ColumnExpr.Lit(literal) => constant(literal).isDefined
      case ColumnExpr.Cast(input, to) =>
        val (from, kind) = (at(input), code(to))
        numeric(kind) && (numeric(from) || from == F || from == M)
      case ColumnExpr.IsNull(input) => kinds.lift(input).exists(_ != Other)
      case ColumnExpr.IsTrue(input) => at(input) == B
      case ColumnExpr.Half(input, _) => at(input) == L
      case ColumnExpr.UserCall(_, _, _) => false
      case _ => false

  /** A scalar literal as (kind, bits). A double keeps its raw bits. */
  private[internal] def constant(literal: ColumnLiteral): Option[(Int, Long)] = literal match
    case ColumnLiteral.Int32(value) => Some((I, value.toLong))
    case ColumnLiteral.Int64(value) => Some((L, value))
    case ColumnLiteral.Float64(value) => Some((D, java.lang.Double.doubleToRawLongBits(value)))
    case ColumnLiteral.Bool(value) => Some((B, if value then 1L else 0L))
    case ColumnLiteral.Decimal(precision, _, value) if precision <= DecimalRules.MaxPrecision =>
      Some((M, value))
    case _ => None

  /**
   * The plan a fused run executes; defined in [[NarrowPlan]]-adjacent file, kept here so existing
   * `NarrowPipeline.Plan` call sites need no change.
   */
  type Plan = NarrowPlan.Plan
