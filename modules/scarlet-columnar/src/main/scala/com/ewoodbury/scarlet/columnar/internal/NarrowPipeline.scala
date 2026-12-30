package com.ewoodbury.scarlet.columnar.internal

import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable.ArrayBuffer

import com.ewoodbury.scarlet.core.*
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
 * end of the run. Decimal add, subtract, and multiply are exact, by [[NarrowDecimal]]. A text,
 * decimal divide, float, cast, case, or list step, or one on a decimal kind of more than 18
 * digits, runs alone through [[WideExpr]] or
 * [[WideBatch]], and the next run starts after it.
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
        else Plan(names, rows, start, end)
      // A piece is copied out in any case, so its plan also takes steps that only choose columns.
      val taken =
        if plan == null then 0 else if whole then plan.take(steps, at) else plan.takeAny(steps, at)
      val next =
        if taken > 0 then
          at += taken
          plan.execute()
        else if !whole then plan.execute()
        else
          at += 1
          single(names, rows, steps(at - 1))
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
        val next = if plan == null then single(names, rows, steps(at)) else plan.execute()
        ran(at) = plan != null && (plan eq plans(at))
        at += (if plan == null then 1 else taken(at))
        names = next._1
        rows = next._2
      if at == steps.length then rows else NarrowPipeline.run(names, rows, steps.drop(at))._2

    /** A plan of the steps from `at` on for `rows`, or null when none takes the first of them. */
    private def planAt(names: Vector[ColumnField], rows: ColumnBatch, at: Int): Plan =
      val old = plans(at)
      if old != null && old.rebind(rows) then old
      else if !opens(names, steps(at)) || picksOnly(steps, at) then null
      else
        val next = Plan(names, rows, 0, rows.length)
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
    val plan = Plan(fields, batch, from, until)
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
    val plan = Plan(PairFold.PairFields, batch, from, until)
    keeps.foreach(plan.keepInts)
    plan.count()

  /** True when one chunked pass runs every one of `steps`, so [[count]] and [[sum]] apply. */
  def fusesAll(fields: Vector[ColumnField], batch: ColumnBatch, steps: Vector[Step]): Boolean =
    steps.nonEmpty && Plan(fields, batch, 0, batch.length).take(steps, 0) == steps.length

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
    val plan = Plan(fields, batch, from, until)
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
    val plan = Plan(fields, batch, from, until)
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
    val plan = Plan(fields, batch, from, until)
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
    val plan = Plan(PairFold.PairFields, batch, from, until)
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
  private def picksOnly(steps: Vector[Step], from: Int): Boolean =
    steps.lastIndexWhere {
      case Step.Project(_) => false
      case Step.Filter(_, _) | Step.Compute(_, _) => true
    } < from

  private def single(
      fields: Vector[ColumnField],
      batch: ColumnBatch,
      step: Step,
  ): (Vector[ColumnField], ColumnBatch) = step match
    case Step.Filter(column, compare) => (fields, WideBatch.filter(batch, column, compare))
    case Step.Project(spec) =>
      (renamed(fields, spec), WideBatch.project(batch, spec.map((ordinal, _) => ordinal)))
    case Step.Compute(expr, name) => WideExpr.append(batch, fields, expr, name)

  private def renamed(fields: Vector[ColumnField], spec: Vector[(Int, String)]) =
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

  private def code(kind: ColumnKind): Int = kind match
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

  private def numeric(kind: Int): Boolean = kind == I || kind == L || kind == D

  private def readable(kind: Int): Boolean = numeric(kind) || kind == F || kind == M

  /** The kind both sides are read at, when this pass can compute `op` on them. */
  private def common(left: Int, right: Int): Option[Int] =
    if left == M || right == M then
      if (left == M && (right == F || right == D)) || (right == M && (left == F || left == D))
      then Some(D)
      else None
    else if numeric(left) && numeric(right) then Some(math.max(left, right))
    else if (left == F && right == D) || (left == D && right == F) then Some(D)
    else None

  private def computable(expr: ColumnExpr, kinds: Vector[Int]): Boolean =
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
      case _ => false

  /** A scalar literal as (kind, bits). A double keeps its raw bits. */
  private def constant(literal: ColumnLiteral): Option[(Int, Long)] = literal match
    case ColumnLiteral.Int32(value) => Some((I, value.toLong))
    case ColumnLiteral.Int64(value) => Some((L, value))
    case ColumnLiteral.Float64(value) => Some((D, java.lang.Double.doubleToRawLongBits(value)))
    case ColumnLiteral.Bool(value) => Some((B, if value then 1L else 0L))
    case ColumnLiteral.Decimal(precision, _, value) if precision <= DecimalRules.MaxPrecision =>
      Some((M, value))
    case _ => None

  /** A value register: a batch column, a chunk scratch column, a constant, or a widened copy. */
  private enum Reg:
    case Src(column: Column, kind: Int, nulls: Boolean)
    case Tmp(kind: Int, nulls: Boolean)
    case Lit(kind: Int, bits: Long)
    case Cast(from: Int, kind: Int, nulls: Boolean)

    def kind: Int
    def nullable: Boolean = this match
      case Src(_, _, nulls) => nulls
      case Tmp(_, nulls) => nulls
      case Lit(_, _) => false
      case Cast(_, _, nulls) => nulls

  /** Plans the longest run of steps from one start and executes it. */
  private[columnar] final class Plan(
      start: Vector[ColumnField],
      batch: ColumnBatch,
      from: Int,
      last: Int,
  ):
    private var until = last
    private val ranged = from > 0 || until < batch.length
    // True when a kernel holds the contents of a batch column.
    private var tied = false
    private var held: State = null

    /** Whether [[rebind]] can give this plan another batch: one chunk, and no batch's contents. */
    def repeats: Boolean = !tied && !ranged && until <= ChunkRows

    /** Reads the columns of `next` from now on, or false when the plan does not fit them. */
    def rebind(next: ColumnBatch): Boolean =
      val rows = next.length
      val fit = rows > 0 && rows <= ChunkRows && next.columns.length == start.length &&
        next.columns.iterator.zipWithIndex.forall((column, r) => fits(regs(r), column))
      if fit then
        until = rows
        next.columns.iterator.zipWithIndex.foreach { (column, r) =>
          regs(r) = Reg.Src(column, regs(r).kind, regs(r).nullable)
        }
      fit

    /** What a plan reads of a batch column besides its values. */
    private def fits(reg: Reg, column: Column): Boolean = reg match
      case Reg.Src(old, _, nulls) =>
        nulls != Validity.livePresent(column.validity, column.length) && ((old, column) match
          case (a: DecimalColumn, b: DecimalColumn) =>
            a.precision == b.precision && a.scale == b.scale
          case (a: Int32Column, b: Int32Column) => a.absence.isDefined == b.absence.isDefined
          case (a: Int64Column, b: Int64Column) => a.absence.isDefined == b.absence.isDefined
          case (a, b) => a.logicalType == b.logicalType)
      case _ => false

    private val regs = ArrayBuffer.from(batch.columns.zip(start).map { (column, field) =>
      Reg.Src(column, code(field.kind), !Validity.livePresent(column.validity, column.length))
    })
    private val read = ArrayBuffer.fill(regs.length)(false)
    private val kernels = ArrayBuffer.empty[Kernel]
    private var slots: Vector[Int] = regs.indices.toVector
    private var fields = start
    private var filters = 0

    /**
     * [[takeAny]], but 0 when the steps it took only choose columns. The plan has those steps all
     * the same, so a caller that gets 0 must not execute it.
     */
    def take(steps: Vector[Step], from: Int): Int =
      val taken = takeAny(steps, from)
      if picksOnly(steps.slice(from, from + taken), 0) then 0 else taken

    /** Plans steps from `from`. Returns how many it took; 0 when the first is not fused. */
    def takeAny(steps: Vector[Step], from: Int): Int =
      var at = from
      while at < steps.length && plan(steps(at)) do at += 1
      at - from

    private def kindAt(slot: Int): Int = slots.lift(slot).map(regs(_).kind).getOrElse(Other)

    /** The last step's compare, as its kernel for an output register and that output. */
    private var tested: Option[(Int => Kernel, Int)] = None

    /** Long registers not yet written: each one's function and the nullable regs read. */
    private val fused = scala.collection.mutable.Map.empty[Int, Leafed]

    /** Precision and scale of each decimal register that is not a batch column. */
    private val decimals = scala.collection.mutable.Map.empty[Int, (Int, Int)]

    /** Literal columns. One that every reader took as a constant is never filled. */
    private val literals = scala.collection.mutable.Set.empty[Int]

    private def digits(reg: Int): (Int, Int) = regs(reg) match
      case Reg.Src(decimal: DecimalColumn, _, _) => (decimal.precision, decimal.scale)
      case _ => decimals.getOrElse(reg, (DecimalRules.MaxPrecision, 0))

    /** `reg` as an operand of exact decimal arithmetic. An int is a decimal of scale 0. */
    private def side(reg: Int): NarrowDecimal.Side =
      val (precision, scale) =
        if regs(reg).kind == I then (DecimalRules.Int32Precision, 0) else digits(reg)
      regs(reg) match
        case Reg.Lit(_, bits) => NarrowDecimal.Side(-1, bits, precision, scale)
        case found =>
          val at = if found.kind == I then widen(reg, L) else use(reg)
          NarrowDecimal.Side(at, 0L, precision, scale)

    /** How a pending int register is written when read: op, its two inputs, the divisor. */
    private val recipes = scala.collection.mutable.Map.empty[Int, (Int, Int, Int, Long)]

    private def fnOf(reg: Int): Leafed = fused.get(reg) match
      case Some(found) => found
      case None =>
        regs(reg) match
          case Reg.Lit(_, bits) => (ConstFn(bits), Vector.empty[Int])
          case found =>
            val leaf = if found.kind == I then IntsFn(use(reg)) else LongsFn(use(reg))
            (leaf, if found.nullable then Vector(reg) else Vector.empty[Int])

    /** A pending `a - a / b * b` (or `b * (a / b)`) for a literal `b`: `a` and `b`. */
    private def modulo(reg: Int): Option[(Int, Int)] = recipes.get(reg) match
      case Some((1, a, m, _)) if regs(reg).kind == I =>
        val products = recipes.get(m).toSeq.flatMap {
          case (2, x, y, _) => Seq((x, y), (y, x))
          case _ => Nil
        }
        products.flatMap { (q, b) =>
          recipes.get(q).collect {
            case (3, n, _, divisor) if n == a && regs(b) == Reg.Lit(I, divisor) =>
              (a, divisor.toInt)
          }
        }.headOption
      case _ => None

    private def integral(reg: Int): Boolean = regs(reg).kind == I || regs(reg).kind == L

    private def plan(step: Step): Boolean =
      val last = tested
      tested = None
      step match
        case Step.Filter(column, compare) if kindAt(column) == B =>
          last.filter(_._2 == slots(column)) match
            case Some((test, _))
                if compare.literal == ColumnLiteral.Bool(true) &&
                  compare.op == CompareOp.Eq =>
              // WHERE on the compare just computed: keep its passing rows. Every survivor's flag
              // is a present true, so the column becomes that constant.
              filters += 1
              kernels(kernels.length - 1) = test(-1)
              slots = slots.updated(column, add(Reg.Lit(B, 1L)))
              true
            case _ => planStep(step)
        case _ => planStep(step)

    private def planStep(step: Step): Boolean = step match
      case Step.Project(spec) =>
        val next = renamed(fields, spec)
        require(spec.map(_._1).distinct.size == spec.size, "project ordinals must be unique")
        require(spec.nonEmpty, "project needs a column")
        fields = next
        slots = spec.map((ordinal, _) => slots(ordinal))
        true
      case Step.Filter(column, compare) =>
        fields.lift(column) match
          case Some(field) =>
            planFilter(slots(column), kindAt(column), field, compare)
          case None => false
      case Step.Compute(expr, name) =>
        if !computable(expr, slots.map(regs(_).kind)) then false
        else
          val kind = ColumnExpr.checked(expr, fields, name)
          val shape = kind match
            case ColumnKind.Decimal(precision, scale) => (precision, scale)
            case _ => (DecimalRules.MaxPrecision, 0)
          val out = compute(expr, code(kind), shape)
          fields = fields :+ ColumnField(name, kind)
          slots = slots :+ out
          true

    private def add(reg: Reg): Int =
      regs += reg
      read += false
      regs.length - 1

    private def use(reg: Int): Int =
      read(reg) = true
      // A pending long writes its per-row function. A pending int runs the plain vector kernel for
      // its one op, inputs written first; a modulo is one remainder kernel, its quotient and
      // product left pending.
      val mod = modulo(reg)
      fused.remove(reg).foreach((fn, leaves) => kernels += written(fn, leaves.toArray, reg))
      recipes.remove(reg).foreach { (op, l, r, divisor) =>
        val a = widen(l, I)
        kernels += (if mod.nonEmpty then remainder(a, reg, mod.fold(0)(_._2))
                    else if op < 3 then arithmetic(I, op, a, widen(r, I), reg)
                    else divide(a, widen(r, I), reg, divisor.toInt))
      }
      reg

    private def filter(slot: Int, kind: Int, op: CompareOp, bits: Long): Unit =
      filters += 1
      if kind == B then
        val want: Byte = if (op == CompareOp.Eq) == (bits == 1L) then 1 else 0
        kernels += keep(use(slot), want)
      else kernels += compare(kind, op, use(slot), add(Reg.Lit(kind, bits)), -1)

    /** Plans one filter on `slot`, or false when the compare is not fused. */
    private def planFilter(
        slot: Int,
        kind: Int,
        field: ColumnField,
        compare: ColumnCompare,
    ): Boolean =
      val source = regs(slot) match
        case Reg.Src(column, _, _) => Some(column)
        case _ => None
      val marked = source.exists {
        case c: Int32Column => c.absence.isDefined
        case c: Int64Column => c.absence.isDefined
        case _ => false
      }
      if compare.keepsAbsent(field.kind) then
        if marked then false
        else
          filters += 1
          kernels += absent(use(slot))
          true
      else if !compare.allows(field.kind) then false
      else
        val op = compare.op
        compare.literal match
          case ColumnLiteral.Float32(constant) if kind == F =>
            filters += 1
            kernels += filterFloat32(use(slot), op, constant)
            true
          case ColumnLiteral.Float32s(values) if kind == F && op == CompareOp.Eq =>
            filters += 1
            kernels += filterFloat32List(use(slot), values)
            true
          case ColumnLiteral.Date(constant) if kind == A =>
            filters += 1
            kernels += filterIntLiteral(use(slot), op, constant)
            true
          case ColumnLiteral.Dates(values) if kind == A && op == CompareOp.Eq =>
            filters += 1
            kernels += filterIntList(use(slot), values)
            true
          case ColumnLiteral.Timestamp(constant) if kind == S =>
            filters += 1
            kernels += filterLongLiteral(use(slot), op, constant)
            true
          case ColumnLiteral.Timestamps(values) if kind == S && op == CompareOp.Eq =>
            filters += 1
            kernels += filterLongList(use(slot), values)
            true
          case ColumnLiteral.Time(constant) if kind == T =>
            filters += 1
            kernels += filterLongLiteral(use(slot), op, constant)
            true
          case ColumnLiteral.Times(values) if kind == T && op == CompareOp.Eq =>
            filters += 1
            kernels += filterLongList(use(slot), values)
            true
          case ColumnLiteral.Decimal(precision, scale, constant) if kind == M =>
            DecimalRules.check(precision, scale)
            if !DecimalRules.fits(constant, precision) then
              throw new IllegalArgumentException(
                s"decimal value does not fit precision $precision",
              )
            val columnScale = field.kind match
              case ColumnKind.Decimal(_, columnScale) => columnScale
              case _ => 0
            filters += 1
            kernels += filterDecimal(use(slot), op, columnScale, constant, scale)
            true
          case ColumnLiteral.Decimals(precision, scale, values)
              if kind == M && op == CompareOp.Eq =>
            DecimalRules.check(precision, scale)
            if values.exists(value => !DecimalRules.fits(value, precision)) then
              throw new IllegalArgumentException(
                s"decimal value does not fit precision $precision",
              )
            val columnScale = field.kind match
              case ColumnKind.Decimal(_, columnScale) => columnScale
              case _ => 0
            filters += 1
            kernels += filterDecimalList(use(slot), columnScale, values, scale)
            true
          case ColumnLiteral.Utf8(constant)
              if kind == U && (op == CompareOp.Eq || op == CompareOp.Ne) =>
            source match
              case Some(column: DictUtf8Column) =>
                filters += 1
                kernels += filterDict(
                  use(slot),
                  dictMask(column, Vector(constant)),
                  op == CompareOp.Eq,
                )
                true
              case _ => false
          case ColumnLiteral.Utf8s(values) if kind == U && op == CompareOp.Eq =>
            source match
              case Some(column: DictUtf8Column) =>
                filters += 1
                kernels += filterDict(use(slot), dictMask(column, values), equal = true)
                true
              case _ => false
          case ColumnLiteral.Binary(constant) if kind == N =>
            source match
              case Some(column: BinaryColumn) =>
                tied = true
                filters += 1
                kernels += filterBinary(
                  use(slot),
                  column,
                  Array(constant.toArray),
                  op == CompareOp.Eq,
                )
                true
              case _ => false
          case ColumnLiteral.Binaries(values) if kind == N && op == CompareOp.Eq =>
            source match
              case Some(column: BinaryColumn) =>
                tied = true
                filters += 1
                kernels += filterBinary(
                  use(slot),
                  column,
                  values.map(_.toArray).toArray,
                  equal = true,
                )
                true
              case _ => false
          case ColumnLiteral.Uuid(msb, lsb) if kind == Q =>
            source match
              case Some(column: UuidColumn) =>
                tied = true
                filters += 1
                kernels += filterUuid(
                  use(slot),
                  column,
                  Vector(msb),
                  Vector(lsb),
                  op == CompareOp.Eq,
                )
                true
              case _ => false
          case ColumnLiteral.Uuids(msbs, lssbs) if kind == Q && op == CompareOp.Eq =>
            source match
              case Some(column: UuidColumn) =>
                tied = true
                filters += 1
                kernels += filterUuid(use(slot), column, msbs, lssbs, equal = true)
                true
              case _ => false
          case _ =>
            val scalar = constant(compare.literal)
            val fits = (kind == B || numeric(kind)) && scalar.exists(_._1 == kind)
            if fits then filter(slot, kind, op, scalar.map(_._2).getOrElse(0L))
            fits

    private def dictMask(column: DictUtf8Column, values: Iterable[String]): Array[Boolean] =
      tied = true
      val mask = new Array[Boolean](column.texts.length)
      values.iterator.foreach { value =>
        val code = column.codeOf(value)
        if code >= 0 then mask(code) = true
      }
      mask

    /** Key and value keeps are separate kernel classes, so each call site sees one function. */
    def keepInts(ordinal: Int, f: Int => Boolean): Unit =
      filters += 1
      val a = use(slots(ordinal))
      kernels += (if ordinal == 0 then kept(a, f) else kept(a, f))

    /** Narrows to the selected rows of int column `ordinal` that pass `f`. Null rows drop. */
    def keepPairs(ordinal: Int, f: Int => Boolean): Unit =
      filters += 1
      val a = use(slots(ordinal))
      kernels += keptOn(a, f)

    /** Writes `f` over the selected rows of int column `ordinal` into chunk scratch. */
    def mapPairs(ordinal: Int, f: Int => Int): Unit =
      val a = use(slots(ordinal))
      val out = add(Reg.Tmp(I, regs(a).nullable))
      slots = slots.updated(ordinal, out)
      kernels += mapped(a, out, f)

    /** Narrows to the selected rows of long column `ordinal` that pass `f`. Null rows drop. */
    def keepPairsLong(ordinal: Int, f: Long => Boolean): Unit =
      filters += 1
      val a = use(slots(ordinal))
      kernels += keptOnLong(a, f)

    /** Writes `f` over the selected rows of long column `ordinal` into chunk scratch. */
    def mapPairsLong(ordinal: Int, f: Long => Long): Unit =
      val a = use(slots(ordinal))
      val out = add(Reg.Tmp(L, regs(a).nullable))
      slots = slots.updated(ordinal, out)
      kernels += mappedLong(a, out, f)

    /** `decimal` is the result's precision and scale when `kind` is a decimal. */
    private def compute(expr: ColumnExpr, kind: Int, decimal: (Int, Int)): Int =
      def bin(left: Int, right: Int, as: Int) =
        val a = widen(slots(left), as)
        val b = widen(slots(right), as)
        (a, b, regs(a).nullable || regs(b).nullable)
      def arith(left: Int, right: Int, op: Int) =
        val (l, r) = (slots(left), slots(right))
        val divisor = regs(r) match
          case Reg.Lit(I | L, bits) if bits >= 2 || bits <= -2 => bits
          case _ => 0L
        // Only long ops fuse: an int op that cannot throw waits for a reader, then is one column
        // kernel, which beats the per-row function.
        if kind == I && (op < 3 || divisor != 0L) then
          val out = add(Reg.Tmp(I, regs(l).nullable || regs(r).nullable))
          recipes(out) = (op, l, r, divisor)
          out
        else if kind == M then
          val (a, b) = (side(l), side(r))
          val rule = op match
            case 0 => DecimalRules.Op.AddCapped
            case 1 => DecimalRules.Op.SubtractCapped
            case _ => DecimalRules.Op.Multiply
          val nulls = regs(l).nullable || regs(r).nullable
          val out = add(Reg.Tmp(M, nulls))
          decimals(out) = decimal
          kernels += NarrowDecimal.arithmetic(rule, a, b, decimal._1, decimal._2, out)
          out
        else if kind == L && integral(l) && integral(r) && (op < 3 || divisor != 0L) then
          val ((x, xs), (y, ys)) = (fnOf(l), fnOf(r))
          val fn = op match
            case 0 => AddFn(x, y)
            case 1 => SubFn(x, y)
            case 2 => MulFn(x, y)
            case _ => DivFn(x, divisor)
          val leaves = (xs ++ ys).distinct
          val out = add(Reg.Tmp(kind, leaves.nonEmpty))
          fused(out) = (fn, leaves)
          out
        else
          val (a, b, nulls) = bin(left, right, kind)
          val out = add(Reg.Tmp(kind, nulls))
          kernels += arithmetic(kind, op, a, b, out)
          out
      def logic(left: Int, right: Int, and: Boolean) =
        val (a, b) = (use(slots(left)), use(slots(right)))
        val out = add(Reg.Tmp(B, regs(a).nullable || regs(b).nullable))
        kernels += bools(a, b, out, and)
        out
      expr match
        case ColumnExpr.Add(left, right) => arith(left, right, 0)
        case ColumnExpr.Sub(left, right) => arith(left, right, 1)
        case ColumnExpr.Mul(left, right) => arith(left, right, 2)
        case ColumnExpr.Div(left, right) => arith(left, right, 3)
        case ColumnExpr.Compare(op, left, right) =>
          val (test, nulls) = (slots(left), slots(right)) match
            case (l, r)
                if integral(l) && integral(r) && (fused.contains(l) || fused.contains(r)) =>
              val (x, y) = (fnOf(l), fnOf(r))
              ((d: Int) => fnCompare(op, x, y, d), x._2.nonEmpty || y._2.nonEmpty)
            case _ =>
              val (a, b, n) = bin(left, right, common(kindAt(left), kindAt(right)).getOrElse(D))
              ((d: Int) => compare(regs(a).kind, op, a, b, d), n)
          val out = add(Reg.Tmp(B, nulls))
          kernels += test(out)
          tested = Some((test, out))
          out
        case ColumnExpr.And(left, right) => logic(left, right, and = true)
        case ColumnExpr.Or(left, right) => logic(left, right, and = false)
        case ColumnExpr.Not(input) =>
          val a = use(slots(input))
          val out = add(Reg.Tmp(B, regs(a).nullable))
          kernels += negate(a, out)
          out
        case ColumnExpr.Cast(input, _) => widen(slots(input), kind)
        case ColumnExpr.IsNull(input) =>
          val a = use(slots(input))
          val out = add(Reg.Tmp(B, false))
          kernels += isNull(a, out)
          out
        case ColumnExpr.IsTrue(input) =>
          val a = use(slots(input))
          val out = add(Reg.Tmp(B, false))
          kernels += isTrue(a, out)
          out
        case ColumnExpr.Half(input, high) =>
          val a = use(slots(input))
          val out = add(Reg.Tmp(L, regs(a).nullable))
          kernels += half(a, out, high)
          out
        case other =>
          val (litKind, bits) = other match
            case ColumnExpr.Lit(literal) => constant(literal).getOrElse((Other, 0L))
            case _ => (Other, 0L)
          val out = add(Reg.Lit(litKind, bits))
          literals += out
          if litKind == M then decimals(out) = decimal
          out

    /** `reg` read at `kind`: itself, a converted constant, or a cast register. */
    private def widen(reg: Int, kind: Int): Int =
      regs(reg) match
        case found if found.kind == kind => use(reg)
        case Reg.Lit(M, bits) =>
          val scale = digits(reg)._2
          val plain =
            if kind == D then
              java.lang.Double.doubleToRawLongBits(DecimalRules.toDouble(bits, scale))
            else DecimalRules.toLong(bits, scale)
          add(Reg.Lit(kind, plain))
        case Reg.Lit(from, bits) => add(Reg.Lit(kind, convert(from, kind, bits)))
        case found =>
          val scale = if found.kind == M then digits(reg)._2 else 0
          val out = add(Reg.Cast(use(reg), kind, found.nullable))
          kernels += cast(reg, found.kind, out, kind, scale)
          out

    /**
     * Surviving rows, with every step evaluated (so errors match a full run) and nothing copied.
     */
    def count(): Long =
      val s = state()
      var total = 0L
      var base = from
      while base < until do
        val rows = math.min(s.rows, until - base)
        load(s, base, rows)
        var k = 0
        while k < kernels.length do
          s.tally = k == kernels.length - 1
          kernels(k).run(s)
          k += 1
        s.tally = false
        total += s.n
        base += rows
      total

    def sum(ordinal: Int): Option[Long] =
      slots.lift(ordinal).filter(regs(_).kind == L).map { reg =>
        val _ = use(reg)
        val s = state()
        var total = 0L
        val _ = sweep(s) { (_, _) =>
          val (values, o, present) = (s.longs(reg), s.off(reg), s.pres(reg))
          var i = 0
          while i < s.n do
            val r = if s.dense then i else s.sel(i)
            if present == null || present(r) then total += values(o + r)
            i += 1
        }
        total
      }

    def fold(key: Int, value: Int, sink: RowSink): Boolean =
      val wide = (reg: Int) => regs(reg).kind == I || regs(reg).kind == L
      (slots.lift(key).filter(wide), slots.lift(value).filter(wide)) match
        case (Some(k), Some(v)) =>
          regs(k) match
            case Reg.Src(column, _, _) => sink.keyColumn(column, from, until)
            case _ => ()
          val _ = use(k)
          val _ = use(v)
          val s = state()
          val _ = sweep(s) { (_, _) =>
            val (kp, ko, ki, kl) = (s.pres(k), s.off(k), s.ints(k), s.longs(k))
            val (vp, vo, vi, vl) = (s.pres(v), s.off(v), s.ints(v), s.longs(v))
            var i = 0
            while i < s.n do
              val r = if s.dense then i else s.sel(i)
              sink.add(
                if ki != null then ki(ko + r).toLong else kl(ko + r),
                kp == null || kp(r),
                if vi != null then vi(vo + r).toLong else vl(vo + r),
                vp == null || vp(r),
              )
              i += 1
          }
          true
        case _ => false

    /** [[foldAffine]]'s pass: every chunk's survivors, with each source's chunk arrays. */
    def foldSources(sources: Vector[Int], sink: AffineSink): Boolean =
      val wide = (reg: Int) => regs(reg).kind == I || regs(reg).kind == L
      val resolved = sources.map(ordinal => slots.lift(ordinal).filter(wide))
      if resolved.exists(_.isEmpty) then false
      else
        resolved.flatten.foreach(use)
        val s = state()
        val _ = sweep(s) { (_, _) =>
          val views = resolved.flatten
            .map(reg => new AffineSource(s.ints(reg), s.longs(reg), s.pres(reg), s.off(reg)))
            .toArray
          sink.chunk(views, s.dense, s.sel, s.n)
        }
        true

    private def state(): State =
      val s = new State(regs.length, math.max(1, math.min(ChunkRows, until - from)))
      regs.indices.foreach(setup(s, _))
      s

    /** [[state]] for [[execute]], which keeps it when the plan [[repeats]]. */
    private def stateFor(outputs: Array[Int]): State =
      if !repeats then state()
      else
        val opened = held == null
        if opened then held = new State(regs.length, ChunkRows)
        val s = held
        var r = 0
        while r < regs.length do
          if opened || regs(r).isInstanceOf[Reg.Src] then
            s.whole(r) = null
            setup(s, r)
          r += 1
        // The last batch's result may have taken these arrays. Unless its reader is finished they
        // are new, at this batch's length.
        outputs.foreach { reg =>
          if !regs(reg).isInstanceOf[Reg.Src] && !(free && ownLength(s, reg) == until) then
            scratch(s, reg, until)
        }
        free = false
        s

    // Whether the arrays of the last result can be written again.
    private var free = false

    def reuse(): Unit = free = true

    /** The length of `reg`'s array, or -1 when a null row must find a zero in it. */
    private def ownLength(s: State, reg: Int): Int =
      if s.pres(reg) != null then -1
      else
        regs(reg).kind match
          case I => s.ints(reg).length
          case L | M => s.longs(reg).length
          case D => s.doubles(reg).length
          case _ => s.bytes(reg).length

    /** Runs the kernels chunk by chunk; `chunk(base, total)` sees each chunk's survivors. */
    private inline def sweep(s: State)(inline chunk: (Int, Int) => Unit): Int =
      var total = 0
      var base = from
      while base < until do
        val rows = math.min(s.rows, until - base)
        load(s, base, rows)
        kernels.foreach(_.run(s))
        chunk(base, total)
        total += s.n
        base += rows
      total

    def execute(): (Vector[ColumnField], ColumnBatch) =
      val length = until - from
      val outputs = slots.distinct.filter(reg => copied(reg)).toArray
      outputs.foreach(use)
      val outs = outputs.map(reg => Out(regs(reg).kind, regs(reg).nullable, length, digits(reg)))
      val gathered =
        slots.exists(reg => regs(reg).isInstanceOf[Reg.Src] && !copied(reg) && !absentSource(reg))
      val needsGlobal = (filters > 0 || ranged) && gathered
      var global = if needsGlobal then new Array[Int](math.min(length, 4096)) else null
      var globalAt = 0
      // A scan often tested the same filter already. While every row passes, source columns are
      // not copied, and they are the result if that lasts to the end.
      var whole = !ranged
      val s = stateFor(outputs)
      val total = sweep(s) { (base, total) =>
        if whole && !s.dense then
          whole = false
          var o = 0
          while o < outputs.length do
            regs(outputs(o)) match
              case Reg.Src(column, _, _) => outs(o).prefix(column, total)
              case _ => ()
            o += 1
          if needsGlobal then
            if total + s.n > global.length then
              global = new Array[Int](math.min(length, (total + s.n) * 2))
            while globalAt < total do
              global(globalAt) = globalAt
              globalAt += 1
        var o = 0
        while o < outputs.length do
          val reg = outputs(o)
          val scratch = !regs(reg).isInstanceOf[Reg.Src]
          // The only chunk's scratch is not written again, so it can be the column itself.
          if scratch && s.dense && s.n == length && s.pres(reg) == null then outs(o).adopt(s, reg)
          else if !whole || scratch then outs(o).append(s, reg, total)
          o += 1
        if needsGlobal && !whole then
          if globalAt + s.n > global.length then
            var width = math.max(16, global.length * 2)
            while width < globalAt + s.n do width *= 2
            global = java.util.Arrays.copyOf(global, width)
          var i = 0
          while i < s.n do
            global(globalAt + i) = base + (if s.dense then i else s.sel(i))
            i += 1
          globalAt += s.n
      }
      val placeholders = new AbsentColumns(total)
      val columns = slots.map { reg =>
        regs(reg) match
          case Reg.Src(column, _, _) if whole => column
          case Reg.Src(column, _, _) if !copied(reg) =>
            if absentSource(reg) then placeholders.column(column, total)
            else ColumnKernel.compact(column, global, total, total)
          case Reg.Lit(kind, bits) => filled(kind, bits, total, digits(reg))
          case _ => outs(outputs.indexOf(reg)).column(total)
      }
      (fields, new ColumnBatch(columns.map(_.logicalType), columns, total))

    /**
     * True when chunks copy `reg`'s survivors out: a scratch column, or a filtered batch column of
     * a pass kind with no outer-join absence marks. Other batch columns are gathered at the end.
     */
    private def copied(reg: Int): Boolean = regs(reg) match
      case Reg.Tmp(_, _) | Reg.Cast(_, _, _) => true
      case Reg.Src(column, kind, _) =>
        if absentSource(reg) then false
        else
          val marked = column match
            case c: Int32Column => c.absence.isDefined
            case c: Int64Column => c.absence.isDefined
            case _ => false
          (filters > 0 || ranged) && (kind == B || numeric(kind)) && !marked
      case _ => false

    private def absentSource(reg: Int): Boolean = regs(reg) match
      case Reg.Src(column, _, _) => !Validity.anySet(column.validity.words, column.length)
      case _ => false

    private def bind(s: State, r: Int, column: Column): Unit = column match
      case c: Int32Column => s.ints(r) = c.values
      case c: Int64Column => s.longs(r) = c.values
      case c: Float64Column => s.doubles(r) = c.values
      case c: BoolColumn => s.bytes(r) = c.values
      case c: Float32Column => s.floats(r) = c.values
      case c: DecimalColumn => if !c.isWide then s.longs(r) = c.values
      case c: DictUtf8Column => s.ints(r) = c.codes
      case c: DateColumn => s.ints(r) = c.values
      case c: TimestampColumn => s.longs(r) = c.values
      case c: TimeColumn => s.longs(r) = c.values
      case _ => ()

    private def setup(s: State, r: Int): Unit =
      val m = s.rows
      regs(r) match
        case Reg.Src(column, _, nulls) =>
          bind(s, r, column)
          column match
            // One chunk is the whole column, which remembers its magnitude.
            case whole: DecimalColumn if from == 0 && until == whole.length && until <= m =>
              s.whole(r) = whole
            case _ => ()
          if nulls && read(r) && s.pres(r) == null then s.pres(r) = new Array[Boolean](m)
        case Reg.Lit(kind, bits) =>
          if read(r) || !literals(r) then bind(s, r, filled(kind, bits, m, digits(r)))
        case reg =>
          scratch(s, r, m)
          reg match
            case Reg.Cast(from, _, _) => s.pres(r) = s.pres(from)
            case _ => if reg.nullable then s.pres(r) = new Array[Boolean](m)

    private def scratch(s: State, r: Int, rows: Int): Unit = regs(r).kind match
      case I => s.ints(r) = new Array[Int](rows)
      case L | M => s.longs(r) = new Array[Long](rows)
      case D => s.doubles(r) = new Array[Double](rows)
      case _ => s.bytes(r) = new Array[Byte](rows)

    private def load(s: State, base: Int, rows: Int): Unit =
      s.n = rows
      s.dense = true
      var r = 0
      while r < regs.length do
        s.high(r) = 0L
        regs(r) match
          case Reg.Src(column, _, _) =>
            s.off(r) = base
            val bits = s.pres(r)
            if bits != null then
              val words = column.validity.words
              var row = 0
              var word = words(base >>> 6)
              var shift = base & 63
              while row < rows do
                bits(row) = ((word >>> shift) & 1L) != 0L
                row += 1
                shift += 1
                if shift == 64 then
                  shift = 0
                  if row < rows then word = words((base + row) >>> 6)
          case _ => ()
        r += 1
