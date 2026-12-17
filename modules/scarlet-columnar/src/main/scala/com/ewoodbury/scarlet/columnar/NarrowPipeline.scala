package com.ewoodbury.scarlet.columnar

import scala.collection.mutable.ArrayBuffer

import com.ewoodbury.scarlet.core.*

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
 * end of the run. A text, decimal, float, cast, case, or list step runs alone through [[WideExpr]]
 * or [[WideBatch]], and the next run starts after it.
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
object NarrowPipeline:

  enum Step:
    case Filter(column: Int, compare: ColumnCompare)
    case Project(spec: Vector[(Int, String)])
    case Compute(expr: ColumnExpr, name: String)

  /**
   * One opaque per-column operation of a typed pair stack, in stack order: a keep narrows the
   * chunk selection, a map rewrites its column. A keep drops a null component without running its
   * predicate, a map leaves a null component null without running its function. The field is
   * `column`, not `ordinal`: a Scala 3 enum already defines `ordinal` as the case index.
   */
  enum PairOp:
    case Keep(column: Int, keep: Int => Boolean)
    case Map(column: Int, map: Int => Int)
    case KeepLong(column: Int, keep: Long => Boolean)
    case MapLong(column: Int, map: Long => Long)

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
      val plan = if whole && !opens(names, steps(at)) then null else Plan(names, rows, start, end)
      val taken = if plan == null then 0 else plan.take(steps, at)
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
    val plan = Plan(PairFields, batch, from, until)
    keeps.foreach(plan.keepInts)
    val _ = plan.fold(0, 1, sink)

  /**
   * Feeds the survivors of a typed pair stack to `sink` in one chunked pass: `ops` run in stack
   * order, each keep narrowing the chunk selection and each map rewriting its column into chunk
   * scratch. Key and value read at `key` and `value`, which a count group gives the same column.
   * An int op on a long column, or the other way round, is a bug in the caller's stack, not a
   * decline.
   */
  def foldPairs(
      batch: ColumnBatch,
      ops: List[PairOp],
      key: Int,
      value: Int,
      from: Int,
      until: Int,
      sink: RowSink,
  ): Unit =
    val long = batch.columns.headOption.exists(_.logicalType == LogicalType.Int64)
    val plan = Plan(if long then PairFieldsLong else PairFields, batch, from, until)
    ops.foreach {
      case PairOp.Keep(column, keep) => plan.keepPairs(column, keep)
      case PairOp.Map(column, map) => plan.mapPairs(column, map)
      case PairOp.KeepLong(column, keep) => plan.keepPairsLong(column, keep)
      case PairOp.MapLong(column, map) => plan.mapPairsLong(column, map)
    }
    val _ = plan.fold(key, value, sink)

  private val PairFields =
    Vector(ColumnField("key", ColumnKind.Int32), ColumnField("value", ColumnKind.Int32))

  private val PairFieldsLong =
    Vector(ColumnField("key", ColumnKind.Int64), ColumnField("value", ColumnKind.Int64))

  /** True when [[run]] evaluates `expr` in a chunked pass rather than through [[WideExpr]]. */
  def fuses(fields: Vector[ColumnField], expr: ColumnExpr): Boolean =
    computable(expr, fields.map(field => code(field.kind)))

  /** False when `step` cannot be the first fused step, judged from field kinds alone. */
  private def opens(fields: Vector[ColumnField], step: Step): Boolean = step match
    case Step.Filter(column, _) =>
      fields.lift(column).map(field => code(field.kind)).exists(k => k == B || numeric(k))
    case Step.Compute(expr, _) => computable(expr, fields.map(field => code(field.kind)))
    case Step.Project(_) => true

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

  // Kind codes. F (float) and M (decimal) are read only through a cast to double.
  private val I = 0
  private val L = 1
  private val D = 2
  private val B = 3
  private val F = 4
  private val M = 5
  private val Other = 6

  private def code(kind: ColumnKind): Int = kind match
    case ColumnKind.Int32 => I
    case ColumnKind.Int64 => L
    case ColumnKind.Float64 => D
    case ColumnKind.Bool => B
    case ColumnKind.Float32 => F
    case ColumnKind.Decimal(_, _) => M
    case _ => Other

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
    expr match
      case ColumnExpr.Add(left, right) => arithmetic(left, right)
      case ColumnExpr.Sub(left, right) => arithmetic(left, right)
      case ColumnExpr.Mul(left, right) => arithmetic(left, right)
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
      case _ => false

  /** A scalar literal as (kind, bits). A double keeps its raw bits. */
  private def constant(literal: ColumnLiteral): Option[(Int, Long)] = literal match
    case ColumnLiteral.Int32(value) => Some((I, value.toLong))
    case ColumnLiteral.Int64(value) => Some((L, value))
    case ColumnLiteral.Float64(value) => Some((D, java.lang.Double.doubleToRawLongBits(value)))
    case ColumnLiteral.Bool(value) => Some((B, if value then 1L else 0L))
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

  /** One chunk's working set. Arrays are indexed by register. */
  private final class State(count: Int, val rows: Int):
    val ints = new Array[Array[Int]](count)
    val longs = new Array[Array[Long]](count)
    val doubles = new Array[Array[Double]](count)
    val floats = new Array[Array[Float]](count)
    val bytes = new Array[Array[Byte]](count)
    val off = new Array[Int](count)
    val pres = new Array[Array[Boolean]](count)
    val sel = new Array[Int](rows)
    var n = 0
    var dense = true

    /** Set while a count runs its last kernel: a filter then counts and writes no selection. */
    var tally = false

  private trait Kernel:
    def run(s: State): Unit

  /** Plans the longest run of steps from one start and executes it. */
  private final class Plan(start: Vector[ColumnField], batch: ColumnBatch, from: Int, until: Int):
    private val ranged = from > 0 || until < batch.length
    private val regs = ArrayBuffer.from(batch.columns.zip(start).map { (column, field) =>
      Reg.Src(column, code(field.kind), !Validity.livePresent(column.validity, column.length))
    })
    private val read = ArrayBuffer.fill(regs.length)(false)
    private val kernels = ArrayBuffer.empty[Kernel]
    private var slots: Vector[Int] = regs.indices.toVector
    private var fields = start
    private var filters = 0

    /** Plans steps from `from`. Returns how many it took; 0 when the first is not fused. */
    def take(steps: Vector[Step], from: Int): Int =
      var at = from
      var work = 0
      var open = true
      while open && at < steps.length do
        if plan(steps(at)) then
          if !steps(at).isInstanceOf[Step.Project] then work += 1
          at += 1
        else open = false
      if work == 0 then 0 else at - from

    private def kindAt(slot: Int): Int = slots.lift(slot).map(regs(_).kind).getOrElse(Other)

    /** The last step's compare, as its kernel for an output register and that output. */
    private var tested: Option[(Int => Kernel, Int)] = None

    /** Long registers not yet written: each one's function and the nullable regs read. */
    private val fused = scala.collection.mutable.Map.empty[Int, Leafed]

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
        val kind = kindAt(column)
        val scalar = constant(compare.literal)
        val fits = (kind == B || numeric(kind)) && scalar.exists(_._1 == kind) &&
          compare.allows(fields(column).kind) && !compare.keepsAbsent(fields(column).kind)
        if fits then filter(slots(column), kind, compare.op, scalar.map(_._2).getOrElse(0L))
        fits
      case Step.Compute(expr, name) =>
        if !computable(expr, slots.map(regs(_).kind)) then false
        else
          val kind = ColumnExpr.checked(expr, fields, name)
          val out = compute(expr, code(kind))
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

    private def compute(expr: ColumnExpr, kind: Int): Int =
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
        case other =>
          val (litKind, bits) = other match
            case ColumnExpr.Lit(literal) => constant(literal).getOrElse((Other, 0L))
            case _ => (Other, 0L)
          add(Reg.Lit(litKind, bits))

    /** `reg` read at `kind`: itself, a converted constant, or a cast register. */
    private def widen(reg: Int, kind: Int): Int =
      regs(reg) match
        case found if found.kind == kind => use(reg)
        case Reg.Lit(from, bits) => add(Reg.Lit(kind, convert(from, kind, bits)))
        case found =>
          val scale = found match
            case Reg.Src(decimal: DecimalColumn, _, _) => decimal.scale
            case _ => 0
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
        use(reg)
        val s = state()
        var total = 0L
        sweep(s) { (_, _) =>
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
          use(k)
          use(v)
          val s = state()
          sweep(s) { (_, _) =>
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

    private def state(): State =
      val s = new State(regs.length, math.max(1, math.min(ChunkRows, until - from)))
      regs.indices.foreach(setup(s, _))
      s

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
      val outs = outputs.map(reg => Out(regs(reg).kind, regs(reg).nullable, length))
      val gathered = slots.exists(reg => regs(reg).isInstanceOf[Reg.Src] && !copied(reg))
      val global = if (filters > 0 || ranged) && gathered then new Array[Int](length) else null
      val s = state()
      val total = sweep(s) { (base, total) =>
        var o = 0
        while o < outputs.length do
          outs(o).append(s, outputs(o), total)
          o += 1
        if global != null then
          var i = 0
          while i < s.n do
            global(total + i) = base + (if s.dense then i else s.sel(i))
            i += 1
      }
      val columns = slots.map { reg =>
        regs(reg) match
          case Reg.Src(column, _, _) if filters == 0 && !ranged => column
          case Reg.Src(column, _, _) if !copied(reg) =>
            ColumnKernel.compact(column, global, total, total)
          case Reg.Lit(kind, bits) => filled(kind, bits, total)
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
        val marked = column match
          case c: Int32Column => c.absence.isDefined
          case c: Int64Column => c.absence.isDefined
          case _ => false
        (filters > 0 || ranged) && (kind == B || numeric(kind)) && !marked
      case _ => false

    private def bind(s: State, r: Int, column: Column): Unit = column match
      case c: Int32Column => s.ints(r) = c.values
      case c: Int64Column => s.longs(r) = c.values
      case c: Float64Column => s.doubles(r) = c.values
      case c: BoolColumn => s.bytes(r) = c.values
      case c: Float32Column => s.floats(r) = c.values
      case c: DecimalColumn => s.longs(r) = c.values
      case _ => ()

    private def setup(s: State, r: Int): Unit =
      val m = s.rows
      regs(r) match
        case Reg.Src(column, _, nulls) =>
          bind(s, r, column)
          if nulls && read(r) then s.pres(r) = new Array[Boolean](m)
        case Reg.Lit(kind, bits) => bind(s, r, filled(kind, bits, m))
        case reg =>
          reg.kind match
            case I => s.ints(r) = new Array[Int](m)
            case L => s.longs(r) = new Array[Long](m)
            case D => s.doubles(r) = new Array[Double](m)
            case _ => s.bytes(r) = new Array[Byte](m)
          reg match
            case Reg.Cast(from, _, _) => s.pres(r) = s.pres(from)
            case _ => if reg.nullable then s.pres(r) = new Array[Boolean](m)

    private def load(s: State, base: Int, rows: Int): Unit =
      s.n = rows
      s.dense = true
      var r = 0
      while r < regs.length do
        regs(r) match
          case Reg.Src(column, _, _) =>
            s.off(r) = base
            val bits = s.pres(r)
            if bits != null then
              val words = column.validity.words
              var row = 0
              while row < rows do
                bits(row) = Validity.isSet(words, base + row)
                row += 1
          case _ => ()
        r += 1

  /** One output column, filled with each chunk's survivors in order. */
  private final class Out(kind: Int, nullable: Boolean, capacity: Int):
    private val ints = if kind == I then new Array[Int](capacity) else null
    private val longs = if kind == L then new Array[Long](capacity) else null
    private val doubles = if kind == D then new Array[Double](capacity) else null
    private val bytes = if kind == B then new Array[Byte](capacity) else null
    private val present = if nullable then new Array[Boolean](capacity) else null

    /** A null slot stores 0: a scratch column may hold an earlier chunk's value there. */
    def append(s: State, r: Int, at: Int): Unit =
      val (p, o, n, sel) = (s.pres(r), s.off(r), s.n, s.sel)
      var i = 0
      if present != null then
        while i < n do
          present(at + i) = p == null || p(if s.dense then i else sel(i))
          i += 1
      kind match
        case I => copy(s, at, ints, s.ints(r), o, 0)
        case L => copy(s, at, longs, s.longs(r), o, 0L)
        case D => copy(s, at, doubles, s.doubles(r), o, 0.0)
        case _ => copy(s, at, bytes, s.bytes(r), o, 0.toByte)

    private inline def copy[A](s: State, at: Int, out: Array[A], in: Array[A], o: Int, zero: A) =
      val (n, sel) = (s.n, s.sel)
      var i = 0
      if present == null && s.dense then System.arraycopy(in, o, out, at, n)
      else if present == null then
        while i < n do
          out(at + i) = in(o + sel(i))
          i += 1
      else
        while i < n do
          out(at + i) = if present(at + i) then in(o + (if s.dense then i else sel(i))) else zero
          i += 1

    def column(total: Int): Column =
      val valid =
        if present == null then Validity.allValid(total)
        else Validity.packed(fit(present, total))
      kind match
        case I => Int32Column.of(fit(ints, total), valid, total)
        case L => Int64Column.of(fit(longs, total), valid, total)
        case D => Float64Column.of(fit(doubles, total), valid, total)
        case _ => BoolColumn.of(fit(bytes, total), valid, total)

    private inline def fit[A](values: Array[A], total: Int): Array[A] =
      if values.length == total then values else values.slice(0, total)

  private def filled(kind: Int, bits: Long, total: Int): Column =
    val valid = Validity.allValid(total)
    kind match
      case I =>
        val values = new Array[Int](total)
        java.util.Arrays.fill(values, bits.toInt)
        Int32Column.of(values, valid, total)
      case L =>
        val values = new Array[Long](total)
        java.util.Arrays.fill(values, bits)
        Int64Column.of(values, valid, total)
      case D =>
        val values = new Array[Double](total)
        java.util.Arrays.fill(values, java.lang.Double.longBitsToDouble(bits))
        Float64Column.of(values, valid, total)
      case _ =>
        val values = new Array[Byte](total)
        java.util.Arrays.fill(values, bits.toByte)
        BoolColumn.of(values, valid, total)

  private def convert(from: Int, to: Int, bits: Long): Long =
    val double = java.lang.Double.longBitsToDouble(bits)
    (from, to) match
      case (I | L, D) => java.lang.Double.doubleToRawLongBits(bits.toDouble)
      case (D, I) => double.toInt.toLong
      case (D, _) => double.toLong
      case (_, I) => bits.toInt.toLong
      case _ => bits

  private def refuseZero(): Nothing = throw new IllegalArgumentException("divide by zero")

  // Loop shapes. Until a chunk's first filter drops a row the selection is every row, and a loop
  // walks the rows directly. A null-free pair skips the presence arrays. Otherwise a row is
  // computed only when both inputs are present, and the output presence records it.

  private inline def rows(s: State, inline body: Int => Unit): Unit =
    val n = s.n
    var i = 0
    if s.dense then
      while i < n do
        body(i)
        i += 1
    else
      val sel = s.sel
      while i < n do
        body(sel(i))
        i += 1

  private inline def each1(s: State, a: Int, inline write: Int => Unit): Unit =
    val pa = s.pres(a)
    if pa == null then rows(s, write) else rows(s, r => if pa(r) then write(r))

  private inline def each2(s: State, a: Int, b: Int, d: Int, inline write: Int => Unit): Unit =
    val (pa, pb, pd) = (s.pres(a), s.pres(b), s.pres(d))
    if pa == null && pb == null then rows(s, write)
    else
      rows(
        s,
        r =>
          val on = (pa == null || pa(r)) && (pb == null || pb(r))
          pd(r) = on
          if on then write(r),
      )

  /**
   * Narrows the selection to rows where `pass` holds, without a branch on the test. All kept
   * leaves a dense chunk dense.
   */
  private inline def narrow(s: State, inline pass: Int => Boolean): Unit =
    val (n, sel) = (s.n, s.sel)
    var kept = 0
    var i = 0
    if s.tally && s.dense then
      while i < n do
        kept += (if pass(i) then 1 else 0)
        i += 1
    else if s.dense then
      while i < n do
        sel(kept) = i
        kept += (if pass(i) then 1 else 0)
        i += 1
    else
      while i < n do
        val r = sel(i)
        sel(kept) = r
        kept += (if pass(r) then 1 else 0)
        i += 1
    s.dense = s.dense && kept == n
    s.n = kept

  /** Writes a test's 0/1 into `z`, or with `d < 0` keeps the passing rows in the selection. */
  private inline def test2(
      s: State,
      a: Int,
      b: Int,
      d: Int,
      inline test: Int => Boolean,
      z: Array[Byte],
  ): Unit =
    if d >= 0 then each2(s, a, b, d, r => z(r) = if test(r) then 1 else 0)
    else
      val (pa, pb) = (s.pres(a), s.pres(b))
      if pa == null && pb == null then narrow(s, test)
      else narrow(s, r => (pa == null || pa(r)) && (pb == null || pb(r)) && test(r))

  private inline def ints(a: Int, b: Int, d: Int, inline f: (Int, Int) => Int): Kernel = s =>
    val (x, xo, y, yo, z) = (s.ints(a), s.off(a), s.ints(b), s.off(b), s.ints(d))
    each2(s, a, b, d, r => z(r) = f(x(xo + r), y(yo + r)))

  private inline def longs(a: Int, b: Int, d: Int, inline f: (Long, Long) => Long): Kernel = s =>
    val (x, xo, y, yo, z) = (s.longs(a), s.off(a), s.longs(b), s.off(b), s.longs(d))
    each2(s, a, b, d, r => z(r) = f(x(xo + r), y(yo + r)))

  private inline def doubles(
      a: Int,
      b: Int,
      d: Int,
      inline f: (Double, Double) => Double,
  ): Kernel =
    s =>
      val (x, xo, y, yo, z) = (s.doubles(a), s.off(a), s.doubles(b), s.off(b), s.doubles(d))
      each2(s, a, b, d, r => z(r) = f(x(xo + r), y(yo + r)))

  private def arithmetic(kind: Int, op: Int, a: Int, b: Int, d: Int): Kernel = (kind, op) match
    case (I, 0) => ints(a, b, d, _ + _)
    case (I, 1) => ints(a, b, d, _ - _)
    case (I, 2) => ints(a, b, d, _ * _)
    case (I, _) => ints(a, b, d, (x, y) => if y == 0 then refuseZero() else x / y)
    case (L, _) => longs(a, b, d, (x, y) => if y == 0L then refuseZero() else x / y)
    case (_, 0) => doubles(a, b, d, _ + _)
    case (_, 1) => doubles(a, b, d, _ - _)
    case (_, 2) => doubles(a, b, d, _ * _)
    case _ => doubles(a, b, d, (x, y) => if y == 0.0 then refuseZero() else x / y)

  /**
   * `x / divisor` for a fixed int `divisor` with magnitude at least 2, by multiply and shift. With
   * `k = 31 + ceil(log2 |divisor|)` and `m = ceil(2^k / |divisor|)`, `(|x| * m) >>> k` is
   * `|x| / |divisor|` for every `|x| <= 2^31`, and the product stays below `2^63`. The sign is
   * applied after, so the quotient truncates toward zero like `/`.
   */
  private def divide(a: Int, b: Int, d: Int, divisor: Int): Kernel =
    val (m, k) = magic(divisor)
    ints(a, b, d, (x, _) => quotient(x, divisor, m, k))

  /** `x % divisor` as `x - x / divisor * divisor`, the quotient by [[divide]]'s multiply-shift. */
  private def remainder(a: Int, d: Int, divisor: Int): Kernel =
    val (m, k) = magic(divisor)
    ints(a, a, d, (x, _) => x - quotient(x, divisor, m, k) * divisor)

  private def magic(divisor: Int): (Long, Int) =
    val magnitude = math.abs(divisor.toLong)
    val k = 31 + 64 - java.lang.Long.numberOfLeadingZeros(magnitude - 1)
    (((1L << k) + magnitude - 1) / magnitude, k)

  private inline def quotient(x: Int, divisor: Int, m: Long, k: Int): Int =
    val q = ((math.abs(x.toLong) * m) >>> k).toInt
    val sign = (x ^ divisor) >> 31
    (q ^ sign) - sign

  private inline def intTest(a: Int, b: Int, d: Int, inline f: (Int, Int) => Boolean): Kernel =
    s =>
      val (x, xo, y, yo, z) =
        (s.ints(a), s.off(a), s.ints(b), s.off(b), if d < 0 then null else s.bytes(d))
      test2(s, a, b, d, r => f(x(xo + r), y(yo + r)), z)

  private inline def longTest(a: Int, b: Int, d: Int, inline f: (Long, Long) => Boolean): Kernel =
    s =>
      val (x, xo, y, yo, z) =
        (s.longs(a), s.off(a), s.longs(b), s.off(b), if d < 0 then null else s.bytes(d))
      test2(s, a, b, d, r => f(x(xo + r), y(yo + r)), z)

  private inline def doubleTest(
      a: Int,
      b: Int,
      d: Int,
      inline f: (Double, Double) => Boolean,
  ): Kernel = s =>
    val (x, xo, y, yo, z) =
      (s.doubles(a), s.off(a), s.doubles(b), s.off(b), if d < 0 then null else s.bytes(d))
    test2(s, a, b, d, r => f(x(xo + r), y(yo + r)), z)

  /** `a < b` runs as `b > a`, and `<=` as `>=`, so four tests cover the six operators. */
  private def compare(kind: Int, op: CompareOp, a: Int, b: Int, d: Int): Kernel =
    val (x, y) = op match
      case CompareOp.Lt | CompareOp.Le => (b, a)
      case _ => (a, b)
    (kind, op) match
      case (_, CompareOp.Like | CompareOp.Unlike) =>
        throw new IllegalArgumentException("a pattern is not ordered")
      case (I, CompareOp.Gt | CompareOp.Lt) => intTest(x, y, d, _ > _)
      case (I, CompareOp.Ge | CompareOp.Le) => intTest(x, y, d, _ >= _)
      case (I, CompareOp.Eq) => intTest(x, y, d, _ == _)
      case (I, _) => intTest(x, y, d, _ != _)
      case (L, CompareOp.Gt | CompareOp.Lt) => longTest(x, y, d, _ > _)
      case (L, CompareOp.Ge | CompareOp.Le) => longTest(x, y, d, _ >= _)
      case (L, CompareOp.Eq) => longTest(x, y, d, _ == _)
      case (L, _) => longTest(x, y, d, _ != _)
      case (_, CompareOp.Gt | CompareOp.Lt) => doubleTest(x, y, d, _ > _)
      case (_, CompareOp.Ge | CompareOp.Le) => doubleTest(x, y, d, _ >= _)
      case (_, CompareOp.Eq) => doubleTest(x, y, d, _ == _)
      case _ => doubleTest(x, y, d, _ != _)

  /** Copies `a` into `d` at kind `to`, with Java's conversions. `d` shares `a`'s presence. */
  private def cast(a: Int, from: Int, d: Int, to: Int, scale: Int): Kernel = (from, to) match
    case (I, L) => s => each1(s, a, r => s.longs(d)(r) = s.ints(a)(s.off(a) + r).toLong)
    case (I, _) => s => each1(s, a, r => s.doubles(d)(r) = s.ints(a)(s.off(a) + r).toDouble)
    case (L, I) => s => each1(s, a, r => s.ints(d)(r) = s.longs(a)(s.off(a) + r).toInt)
    case (L, _) => s => each1(s, a, r => s.doubles(d)(r) = s.longs(a)(s.off(a) + r).toDouble)
    case (D, I) => s => each1(s, a, r => s.ints(d)(r) = s.doubles(a)(s.off(a) + r).toInt)
    case (D, _) => s => each1(s, a, r => s.longs(d)(r) = s.doubles(a)(s.off(a) + r).toLong)
    case (F, I) => s => each1(s, a, r => s.ints(d)(r) = s.floats(a)(s.off(a) + r).toInt)
    case (F, L) => s => each1(s, a, r => s.longs(d)(r) = s.floats(a)(s.off(a) + r).toLong)
    case (F, _) => s => each1(s, a, r => s.doubles(d)(r) = s.floats(a)(s.off(a) + r).toDouble)
    case (_, L) =>
      s => each1(s, a, r => s.longs(d)(r) = DecimalRules.toLong(s.longs(a)(s.off(a) + r), scale))
    case _ =>
      s =>
        each1(s, a, r => s.doubles(d)(r) = DecimalRules.toDouble(s.longs(a)(s.off(a) + r), scale))

  /** Three-valued `AND`/`OR`: a present false (`AND`) or true (`OR`) decides; else null. */
  private def bools(a: Int, b: Int, d: Int, and: Boolean): Kernel = s =>
    val (x, xo, y, yo, z) = (s.bytes(a), s.off(a), s.bytes(b), s.off(b), s.bytes(d))
    val (pa, pb, pd) = (s.pres(a), s.pres(b), s.pres(d))
    val decides: Byte = if and then 0 else 1
    if pa == null && pb == null then
      if and then rows(s, r => z(r) = (x(xo + r) & y(yo + r)).toByte)
      else rows(s, r => z(r) = (x(xo + r) | y(yo + r)).toByte)
    else
      rows(
        s,
        r =>
          val (on, other) = (pa == null || pa(r), pb == null || pb(r))
          pd(r) = (on && x(xo + r) == decides) || (other && y(yo + r) == decides) || (on && other)
          z(r) =
            if (on && x(xo + r) == decides) || (other && y(yo + r) == decides) then decides
            else if on && other then (1 - decides).toByte
            else 0,
      )

  private def negate(a: Int, d: Int): Kernel = s =>
    val (x, xo, z, pa) = (s.bytes(a), s.off(a), s.bytes(d), s.pres(a))
    each1(s, a, r => z(r) = (1 - x(xo + r)).toByte)
    if pa != null then rows(s, r => s.pres(d)(r) = pa(r))

  /** Keeps selected rows of null-free int register `a` that pass `f`. */
  private inline def kept(a: Int, f: Int => Boolean): Kernel = s =>
    val (x, xo) = (s.ints(a), s.off(a))
    narrow(s, r => f(x(xo + r)))

  /** Keeps selected rows of int register `a` that pass `f`. A null row drops, `f` not run. */
  private inline def keptOn(a: Int, f: Int => Boolean): Kernel = s =>
    val (x, xo, pa) = (s.ints(a), s.off(a), s.pres(a))
    if pa == null then narrow(s, r => f(x(xo + r)))
    else narrow(s, r => pa(r) && f(x(xo + r)))

  /** Writes `f` over the selected present rows of int register `a` into `d`. Nulls stay null. */
  private inline def mapped(a: Int, d: Int, f: Int => Int): Kernel = s =>
    val (x, xo, z, pa, pd) = (s.ints(a), s.off(a), s.ints(d), s.pres(a), s.pres(d))
    if pa == null then rows(s, r => z(r) = f(x(xo + r)))
    else
      rows(
        s,
        r =>
          val on = pa(r)
          pd(r) = on
          if on then z(r) = f(x(xo + r)),
      )

  /** Keeps selected rows of long register `a` that pass `f`. A null row drops, `f` not run. */
  private inline def keptOnLong(a: Int, f: Long => Boolean): Kernel = s =>
    val (x, xo, pa) = (s.longs(a), s.off(a), s.pres(a))
    if pa == null then narrow(s, r => f(x(xo + r)))
    else narrow(s, r => pa(r) && f(x(xo + r)))

  /** Writes `f` over the selected present rows of long register `a` into `d`. Nulls stay null. */
  private inline def mappedLong(a: Int, d: Int, f: Long => Long): Kernel = s =>
    val (x, xo, z, pa, pd) = (s.longs(a), s.off(a), s.longs(d), s.pres(a), s.pres(d))
    if pa == null then rows(s, r => z(r) = f(x(xo + r)))
    else
      rows(
        s,
        r =>
          val on = pa(r)
          pd(r) = on
          if on then z(r) = f(x(xo + r)),
      )

  /** Keeps selected rows where `a` is present and equal to `want`. */
  private def keep(a: Int, want: Byte): Kernel = s =>
    val (x, xo, pa) = (s.bytes(a), s.off(a), s.pres(a))
    if pa == null then narrow(s, r => x(xo + r) == want)
    else narrow(s, r => pa(r) && x(xo + r) == want)

  /** A long computed per row: an int or long register, a constant, or a long op on two such. */
  private abstract class Fn:
    def bind(s: State): Unit
    def at(r: Int): Long

  private final class IntsFn(reg: Int) extends Fn:
    private var x = Array.emptyIntArray
    private var o = 0
    def bind(s: State): Unit =
      x = s.ints(reg)
      o = s.off(reg)
    def at(r: Int): Long = x(o + r).toLong

  private final class LongsFn(reg: Int) extends Fn:
    private var x = Array.emptyLongArray
    private var o = 0
    def bind(s: State): Unit =
      x = s.longs(reg)
      o = s.off(reg)
    def at(r: Int): Long = x(o + r)

  private final class ConstFn(value: Long) extends Fn:
    def bind(s: State): Unit = ()
    def at(r: Int): Long = value

  private abstract class BinFn(x: Fn, y: Fn) extends Fn:
    def bind(s: State): Unit =
      x.bind(s)
      y.bind(s)

  private final class AddFn(x: Fn, y: Fn) extends BinFn(x, y):
    def at(r: Int): Long = x.at(r) + y.at(r)

  private final class SubFn(x: Fn, y: Fn) extends BinFn(x, y):
    def at(r: Int): Long = x.at(r) - y.at(r)

  private final class MulFn(x: Fn, y: Fn) extends BinFn(x, y):
    def at(r: Int): Long = x.at(r) * y.at(r)

  /**
   * `x / divisor` for a fixed `divisor` with magnitude at least 2, by multiply and shift, for a
   * long `x`. With `l = ceil(log2 |divisor|)` and `m = ceil(2^(63 + l) / |divisor|)`, which fits
   * 64 unsigned bits, the high word of `|x| * m` shifted right by `l - 1` is `|x| / |divisor|` for
   * every `|x| <= 2^63`. The sign is applied after, so the quotient truncates toward zero like
   * `/`.
   */
  private final class DivFn(x: Fn, divisor: Long) extends Fn:
    private val magnitude = BigInt(divisor).abs
    private val shift = (magnitude - 1).bitLength - 1
    private val multiplier = (((BigInt(1) << (64 + shift)) + magnitude - 1) / magnitude).toLong
    def bind(s: State): Unit = x.bind(s)
    def at(r: Int): Long =
      val v = x.at(r)
      val a = math.abs(v)
      // The unsigned high word from the signed one (Java 17 has no unsignedMultiplyHigh).
      val high = Math.multiplyHigh(a, multiplier) + (if a < 0 then multiplier else 0L) +
        (if multiplier < 0 then a else 0L)
      val q = high >>> shift
      val sign = (v ^ divisor) >> 63
      (q ^ sign) - sign

  /** The presence arrays of `leaves` this chunk, or null when none can hold a null. */
  private def presences(s: State, leaves: Array[Int]): Array[Array[Boolean]] =
    if leaves.isEmpty then null else leaves.map(s.pres(_))

  private def live(pres: Array[Array[Boolean]], r: Int): Boolean =
    var i = 0
    while i < pres.length && pres(i)(r) do i += 1
    i == pres.length

  /** Writes `fn` into register `d` on the selected rows where every leaf is present. */
  private def written(fn: Fn, leaves: Array[Int], d: Int): Kernel = s =>
    fn.bind(s)
    val (ints, longs, pd, pl) = (s.ints(d), s.longs(d), s.pres(d), presences(s, leaves))
    rows(
      s,
      r =>
        val on = pl == null || live(pl, r)
        if pd != null then pd(r) = on
        if on then if ints != null then ints(r) = fn.at(r).toInt else longs(r) = fn.at(r),
    )

  /** A per-row function and the nullable registers it reads. */
  private type Leafed = (Fn, Vector[Int])

  private def fnCompare(op: CompareOp, a: Leafed, b: Leafed, d: Int): Kernel =
    val ((x, _), (y, _)) = op match
      case CompareOp.Lt | CompareOp.Le => (b, a)
      case _ => (a, b)
    val leaves = (a._2 ++ b._2).distinct.toArray
    op match
      case CompareOp.Gt | CompareOp.Lt => fnTest(x, y, leaves, d, _ > _)
      case CompareOp.Ge | CompareOp.Le => fnTest(x, y, leaves, d, _ >= _)
      case CompareOp.Eq => fnTest(x, y, leaves, d, _ == _)
      case CompareOp.Ne => fnTest(x, y, leaves, d, _ != _)
      case CompareOp.Like | CompareOp.Unlike =>
        throw new IllegalArgumentException("a pattern is not ordered")

  /** A compare of two per-row ints, written as 0/1 into `d`, or with `d < 0` as a selection. */
  private inline def fnTest(
      x: Fn,
      y: Fn,
      leaves: Array[Int],
      d: Int,
      inline f: (Long, Long) => Boolean,
  ): Kernel = s =>
    x.bind(s)
    y.bind(s)
    val pl = presences(s, leaves)
    if d >= 0 then
      val (z, pd) = (s.bytes(d), s.pres(d))
      rows(
        s,
        r =>
          val on = pl == null || live(pl, r)
          if pd != null then pd(r) = on
          if on then z(r) = if f(x.at(r), y.at(r)) then 1 else 0,
      )
    else if pl == null then narrow(s, r => f(x.at(r), y.at(r)))
    else narrow(s, r => live(pl, r) && f(x.at(r), y.at(r)))
