package com.ewoodbury.scarlet.columnar.internal

import scala.collection.mutable.ArrayBuffer

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

import NarrowPipeline.*
import NarrowKernels.*

object NarrowPlan:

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

    /** Scratch reserved for the pass that is running, or nothing between passes. */
    private var scratchRoom: Reservation = new Reservation(None)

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
        case ColumnExpr.Rem(left, right) =>
          val (a, b, nulls) = bin(left, right, kind)
          val out = add(Reg.Tmp(kind, nulls))
          kernels += (if kind == L then remainderByLong(a, b, out) else remainderBy(a, b, out))
          out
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
            else if kind == I then DecimalRules.roundToInt(bits, scale).toLong
            else DecimalRules.roundToLong(bits, scale)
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
    def count(): Long = withScratch {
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
    }

    def sum(ordinal: Int): Option[Long] = withScratch {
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
    }

    def fold(key: Int, value: Int, sink: RowSink): Boolean = withScratch {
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
    }

    /** [[foldAffine]]'s pass: every chunk's survivors, with each source's chunk arrays. */
    def foldSources(sources: Vector[Int], sink: AffineSink): Boolean = withScratch {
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
    }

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

    def execute(): (Vector[ColumnField], ColumnBatch) = withScratch {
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
    }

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

    /**
     * Reserves this pass's scratch until the pass returns. One reservation covers the state, not
     * each row. Outside a query nothing is counted.
     */
    private def withScratch[A](body: => A): A =
      val room = new Reservation(MemoryScope.current)
      val previous = scratchRoom
      scratchRoom = room
      try body
      finally
        scratchRoom = previous
        room.close()

    private def scratch(s: State, r: Int, rows: Int): Unit =
      // A full chunk is what ran out of memory. A shorter plan, including the chunk-sized buffer a
      // repeated plan keeps for a few rows, stays uncounted: an empty result still finishes at a
      // 1-byte limit.
      val track = rows >= ChunkRows && until - from >= ChunkRows
      regs(r).kind match
        case I =>
          if track then scratchRoom.add(HeapArrays.bytes(rows, 4))
          s.ints(r) = new Array[Int](rows)
        case L | M =>
          if track then scratchRoom.add(HeapArrays.bytes(rows, 8))
          s.longs(r) = new Array[Long](rows)
        case D =>
          if track then scratchRoom.add(HeapArrays.bytes(rows, 8))
          s.doubles(r) = new Array[Double](rows)
        case _ =>
          if track then scratchRoom.add(HeapArrays.bytes(rows, 1))
          s.bytes(r) = new Array[Byte](rows)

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
