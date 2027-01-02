package com.ewoodbury.scarlet.columnar.internal

import java.lang.invoke.{MethodHandle, MethodHandles, MethodType}
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

import com.ewoodbury.scarlet.core.internal.{ColumnExpr, UserFunction, UserType}
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

import NarrowPipeline.Step

/**
 * Evaluates a run of numeric user calls in one loop.
 *
 * Int, long, and double calls share input reads. A numeric cast between two calls stays in the
 * loop, so its column is not a separate pass. A single-argument boolean call may close a run, so
 * its predicate is evaluated in the same pass instead of reading the materialized chain result.
 * Other calls keep [[WideUserCall]]. Each call still runs once per row whose mask is true and
 * whose primitive arguments are present. Hidden classes are cached and dropped after
 * [[MaxClasses]], so a plan that is no longer referenced can unload.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.Any",
    "org.wartremover.warts.Equals",
  ),
)
private[scarlet] object FusedUserCalls:
  private val MaxClasses = 32
  private val groups = new AtomicInteger
  private val cache = new ConcurrentHashMap[Key, FusedUserTemplates.Pass]

  /** Fused runs since [[resetGroupsForTest]]. One run is one loop, however many calls it holds. */
  def groupsForTest: Int = groups.get()

  def resetGroupsForTest(): Unit =
    groups.set(0)

  /**
   * Steps from `from` that form one fused run, or 0 when fewer than two user calls qualify. A
   * numeric cast may sit between calls. The count ends on a call and is at most
   * [[FusedUserTemplates.MAX]].
   */
  def take(fields0: Vector[ColumnField], steps: Vector[Step], from: Int): Int =
    val limit = math.min(steps.length, from + FusedUserTemplates.MAX)
    var fields = fields0
    var at = from
    var users = 0
    var end = from
    while at < limit do
      steps.lift(at) match
        case Some(Step.Compute(call: ColumnExpr.UserCall, name)) if accepts(call, fields) =>
          fields = fields :+ ColumnField(name, call.function.resultKind)
          users += 1
          at += 1
          if users >= 2 then end = at
        case Some(Step.Compute(call: ColumnExpr.UserCall, name)) if acceptsBool(call, fields) =>
          // A boolean predicate may close a numeric run, but never start one.
          if users >= 1 then end = at + 1
          at = limit
        case Some(Step.Compute(ColumnExpr.Cast(input, to), name)) if users > 0 =>
          (
            castCode(fields, input, to),
            ColumnExpr.resultKind(ColumnExpr.Cast(input, to), fields),
          ) match
            case (Some(_), Some(kind)) =>
              fields = fields :+ ColumnField(name, kind)
              at += 1
            case _ =>
              at = limit
        case _ =>
          at = limit
    end - from

  /**
   * Runs `steps`, a result of [[take]]. A column this pass cannot read uses [[WideExpr]] instead.
   */
  def run(
      fields: Vector[ColumnField],
      batch: ColumnBatch,
      steps: Vector[Step],
  ): (Vector[ColumnField], ColumnBatch) =
    val named = declared(fields, steps)
    prepare(named, batch, steps) match
      case Some(ready) =>
        val _ = groups.incrementAndGet()
        val produced =
          try ready.pass.run(ready.banks, batch.length)
          catch
            case failed: FusedUserTemplates.StepFailed =>
              throw wrapped(steps, failed)
        val columns = batch.columns ++ produced.toVector
        (named, new ColumnBatch(columns.map(_.logicalType), columns, batch.length))
      case None =>
        sequential(fields, batch, steps)

  private def declared(
      fields: Vector[ColumnField],
      steps: Vector[Step],
  ): Vector[ColumnField] =
    steps.foldLeft(fields) { (acc, step) =>
      step match
        case Step.Compute(expr, name) =>
          acc :+ ColumnField(name, ColumnExpr.checked(expr, acc, name))
        case Step.Filter(_, _) | Step.Project(_) =>
          throw new IllegalArgumentException("a fused user run holds computes only")
    }

  private def sequential(
      fields: Vector[ColumnField],
      batch: ColumnBatch,
      steps: Vector[Step],
  ): (Vector[ColumnField], ColumnBatch) =
    steps.foldLeft((fields, batch)) { case ((accFields, accBatch), step) =>
      step match
        case Step.Compute(expr, name) => WideExpr.append(accBatch, accFields, expr, name)
        case Step.Filter(_, _) | Step.Project(_) =>
          throw new IllegalArgumentException("a fused user run holds computes only")
    }

  private def wrapped(steps: Vector[Step], failed: FusedUserTemplates.StepFailed): Throwable =
    val cause = failed.getCause match
      case null => failed
      case found => found
    steps.lift(failed.step) match
      case Some(Step.Compute(ColumnExpr.UserCall(function, _, _), _)) =>
        function.failure(cause)
      case _ => cause

  private def accepts(call: ColumnExpr.UserCall, fields: Vector[ColumnField]): Boolean =
    val expected = call.function.arguments
    callCode(call.function) != 0 &&
    call.args.length == expected.length &&
    call.args.zip(expected).forall { (ordinal, kind) =>
      fields.lift(ordinal).exists(field => matches(field.kind, kind))
    } &&
    call.mask.forall { ordinal =>
      fields.lift(ordinal).exists(_.kind == ColumnKind.Bool)
    }

  private def acceptsBool(call: ColumnExpr.UserCall, fields: Vector[ColumnField]): Boolean =
    val expected = call.function.arguments
    call.function.result == UserType.Bool &&
    call.args.length == expected.length &&
    call.args.zip(expected).forall { (ordinal, kind) =>
      fields.lift(ordinal).exists(field => matches(field.kind, kind))
    } &&
    call.mask.forall { ordinal =>
      fields.lift(ordinal).exists(_.kind == ColumnKind.Bool)
    }

  private def matches(kind: ColumnKind, expected: UserType): Boolean =
    (kind, expected) match
      case (ColumnKind.Int32, UserType.Int) => true
      case (ColumnKind.Int64, UserType.Long) => true
      case (ColumnKind.Float64, UserType.Double) => true
      case _ => false

  private def callCode(function: UserFunction): Int =
    (function.arguments, function.result) match
      case (Vector(UserType.Double), UserType.Double) => 1
      case (Vector(UserType.Double, UserType.Double), UserType.Double) => 2
      case (Vector(UserType.Long), UserType.Long) => 3
      case (Vector(UserType.Long, UserType.Long), UserType.Long) => 4
      case (Vector(UserType.Int), UserType.Int) => 5
      case (Vector(UserType.Int, UserType.Int), UserType.Int) => 6
      case (Vector(UserType.Double), UserType.Bool) => 7
      case (Vector(UserType.Long), UserType.Bool) => 8
      case (Vector(UserType.Int), UserType.Bool) => 9
      case _ => 0

  private def castCode(fields: Vector[ColumnField], input: Int, to: ColumnKind): Option[Int] =
    fields.lift(input).map(_.kind).flatMap { from =>
      (from, to) match
        case (ColumnKind.Int32, ColumnKind.Float64) => Some(11)
        case (ColumnKind.Int64, ColumnKind.Float64) => Some(12)
        case (ColumnKind.Float32, ColumnKind.Float64) => Some(14)
        case (ColumnKind.Decimal(_, _), ColumnKind.Float64) => Some(15)
        case (ColumnKind.Int32, ColumnKind.Int64) => Some(21)
        case (ColumnKind.Int64, ColumnKind.Int32) => Some(32)
        // Float, double, and decimal to an integer round half to even or half away from zero and
        // refuse a value that does not fit; the fused templates only truncate, so decline and let
        // the narrow and wide kernels run the cast.
        case _ => None
    }

  private final class Src(val kind: Int, val bank: Int, val presence: Int, val scale: Int)

  private final class Ready(val pass: FusedUserTemplates.Pass, val banks: FusedUserTemplates.Banks)

  /**
   * The per-batch binding: input references and fresh output arrays, plus the slot data the
   * descriptor is built from. Descriptor arrays and the hidden-class pass are cached by [[Shape]]
   * and reused while the shape is unchanged; only this binding runs per batch.
   */
  private final class Binding(
      val banks: FusedUserTemplates.Banks,
      val args: Array[Array[Src]],
      val mask: Array[Int],
      val outK: Array[Int],
      val outB: Array[Int],
  )

  /**
   * What the descriptor depends on: the steps, the input field kinds, the batch schema and whether
   * the batch is dense. Density decides whether an intermediate result gets a presence array
   * (`outputPresent()` gives null when dense), and that presence is baked into the descriptor's
   * `ap`/`bp` slots, so a dense and a non-dense batch need distinct descriptors.
   */
  private final class Shape(
      val fields: Vector[ColumnField],
      val steps: Vector[Step],
      val schema: IndexedSeq[LogicalType],
      val dense: Boolean,
  ):
    override def hashCode: Int =
      var hash = fields.hashCode
      hash = hash * 31 + steps.hashCode
      hash = hash * 31 + schema.hashCode
      hash * 31 + (if dense then 1 else 0)

    override def equals(other: Any): Boolean = other match
      case shape: Shape =>
        fields == shape.fields && steps == shape.steps && schema == shape.schema &&
        dense == shape.dense
      case _ => false

  private final class CachedShape(
      val plan: FusedUserTemplates.Plan,
      val pass: FusedUserTemplates.Pass,
  )

  private val MaxShapes = 64
  private val shapes = new ConcurrentHashMap[Shape, CachedShape]

  private def prepare(
      fields: Vector[ColumnField],
      batch: ColumnBatch,
      steps: Vector[Step],
  ): Option[Ready] =
    bind(fields, batch, steps).flatMap { binding =>
      val shape = new Shape(fields, steps, batch.schema, binding.banks.dense)
      val found = shapes.get(shape)
      if found != null then Some(new Ready(found.pass, binding.banks))
      else
        val plan = toPlan(binding, fields, steps)
        val pass = cached(new Key(plan), plan)
        val used =
          if shapes.size < MaxShapes then
            val raced = shapes.putIfAbsent(shape, new CachedShape(plan, pass))
            if raced != null then raced.pass else pass
          else pass
        Some(new Ready(used, binding.banks))
    }

  /** Descriptor arrays for a binding, from the steps and the slot data. */
  private def toPlan(
      binding: Binding,
      fields: Vector[ColumnField],
      steps: Vector[Step],
  ): FusedUserTemplates.Plan =
    val kind = new Array[Int](FusedUserTemplates.MAX)
    val handle = new Array[MethodHandle](FusedUserTemplates.MAX)
    val ak = new Array[Int](FusedUserTemplates.MAX)
    val ab = new Array[Int](FusedUserTemplates.MAX)
    val ap = new Array[Int](FusedUserTemplates.MAX)
    val bk = new Array[Int](FusedUserTemplates.MAX)
    val bb = new Array[Int](FusedUserTemplates.MAX)
    val bp = new Array[Int](FusedUserTemplates.MAX)
    val scale = new Array[Int](FusedUserTemplates.MAX)
    var slot = 0
    while slot < steps.length do
      steps.lift(slot) match
        case Some(Step.Compute(ColumnExpr.UserCall(function, _, _), _)) =>
          kind(slot) = callCode(function)
          handle(slot) = function.handle
          var arg = 0
          while arg < binding.args(slot).length do
            val src = binding.args(slot)(arg)
            if arg > 0 then
              bk(slot) = src.kind
              bb(slot) = src.bank
              bp(slot) = src.presence
            else
              ak(slot) = src.kind
              ab(slot) = src.bank
              ap(slot) = src.presence
            if src.kind == 5 then scale(slot) = src.scale
            arg += 1
        case Some(Step.Compute(ColumnExpr.Cast(input, to), _)) =>
          kind(slot) = castCode(fields, input, to).getOrElse(0)
          val src = binding.args(slot)(0)
          ak(slot) = src.kind
          ab(slot) = src.bank
          ap(slot) = src.presence
          if src.kind == 5 then scale(slot) = src.scale
        case _ =>
          throw new IllegalArgumentException("a fused user run holds computes only")
      slot += 1
    new FusedUserTemplates.Plan(
      steps.length,
      kind,
      handle,
      ak,
      ab,
      ap,
      bk,
      bb,
      bp,
      binding.mask,
      scale,
      binding.outK,
      binding.outB,
    )

  private def bind(
      fields: Vector[ColumnField],
      batch: ColumnBatch,
      steps: Vector[Step],
  ): Option[Binding] =
    val width = batch.columns.length
    val length = batch.length
    val dense = inputsDense(batch, steps, width, length)
    val doubles = scala.collection.mutable.ArrayBuffer.empty[Array[Double]]
    val doubleWords = scala.collection.mutable.ArrayBuffer.empty[Array[Long]]
    val doublePresent = scala.collection.mutable.ArrayBuffer.empty[Array[Boolean]]
    val longs = scala.collection.mutable.ArrayBuffer.empty[Array[Long]]
    val longWords = scala.collection.mutable.ArrayBuffer.empty[Array[Long]]
    val longPresent = scala.collection.mutable.ArrayBuffer.empty[Array[Boolean]]
    val ints = scala.collection.mutable.ArrayBuffer.empty[Array[Int]]
    val intWords = scala.collection.mutable.ArrayBuffer.empty[Array[Long]]
    val intPresent = scala.collection.mutable.ArrayBuffer.empty[Array[Boolean]]
    val floats = scala.collection.mutable.ArrayBuffer.empty[Array[Float]]
    val floatWords = scala.collection.mutable.ArrayBuffer.empty[Array[Long]]
    val decimals = scala.collection.mutable.ArrayBuffer.empty[Array[Long]]
    val decimalWords = scala.collection.mutable.ArrayBuffer.empty[Array[Long]]
    val maskValues = scala.collection.mutable.ArrayBuffer.empty[Array[Byte]]
    val maskWords = scala.collection.mutable.ArrayBuffer.empty[Array[Long]]
    val boolOut = scala.collection.mutable.ArrayBuffer.empty[Array[Byte]]
    val boolPresent = scala.collection.mutable.ArrayBuffer.empty[Array[Boolean]]
    val bound = new Array[Src](width + steps.length)
    val maskBound = new Array[Int](width + steps.length)
    java.util.Arrays.fill(maskBound, -1)
    // Plan arrays stay MAX long: the hidden class reads every slot at init.
    val argSlots = new Array[Array[Src]](steps.length)
    val maskSlots = new Array[Int](FusedUserTemplates.MAX)
    val outK = new Array[Int](FusedUserTemplates.MAX)
    val outB = new Array[Int](FusedUserTemplates.MAX)
    java.util.Arrays.fill(maskSlots, -1)

    def wordsOf(column: Column): Array[Long] =
      if Validity.livePresent(column.validity, length) then null else column.validity.words

    def remember(ordinal: Int, src: Src): Src =
      bound(ordinal) = src
      src

    def pushDouble(
        ordinal: Int,
        values: Array[Double],
        words: Array[Long],
        present: Array[Boolean],
    ): Src =
      val presence = if present == null then 0 else 1
      val src = Src(1, doubles.size, presence, 0)
      doubles += values
      doubleWords += words
      doublePresent += present
      remember(ordinal, src)

    def pushLong(
        ordinal: Int,
        values: Array[Long],
        words: Array[Long],
        present: Array[Boolean],
    ): Src =
      val presence = if present == null then 0 else 1
      val src = Src(2, longs.size, presence, 0)
      longs += values
      longWords += words
      longPresent += present
      remember(ordinal, src)

    def pushInt(
        ordinal: Int,
        values: Array[Int],
        words: Array[Long],
        present: Array[Boolean],
    ): Src =
      val presence = if present == null then 0 else 1
      val src = Src(3, ints.size, presence, 0)
      ints += values
      intWords += words
      intPresent += present
      remember(ordinal, src)

    def pushBool(
        ordinal: Int,
        values: Array[Byte],
        present: Array[Boolean],
    ): Src =
      val src = Src(6, boolOut.size, 0, 0)
      boolOut += values
      boolPresent += present
      remember(ordinal, src)

    def bindInput(ordinal: Int): Option[Src] =
      val saved = if ordinal >= 0 && ordinal < bound.length then bound(ordinal) else null
      if saved != null then Some(saved)
      else
        batch.columns.lift(ordinal).flatMap {
          case found: Float64Column =>
            Some(pushDouble(ordinal, found.values, wordsOf(found), null))
          case found: Int64Column =>
            Some(pushLong(ordinal, found.values, wordsOf(found), null))
          case found: Int32Column =>
            Some(pushInt(ordinal, found.values, wordsOf(found), null))
          case found: Float32Column =>
            val src = Src(4, floats.size, 0, 0)
            floats += found.values
            floatWords += wordsOf(found)
            Some(remember(ordinal, src))
          case found: DecimalColumn =>
            val src = Src(5, decimals.size, 0, found.scale)
            decimals += found.values
            decimalWords += wordsOf(found)
            Some(remember(ordinal, src))
          case _ => None
        }

    def bindMask(ordinal: Int): Option[Int] =
      if ordinal < 0 || ordinal >= maskBound.length then None
      else if maskBound(ordinal) >= 0 then Some(maskBound(ordinal))
      else
        batch.columns.lift(ordinal) match
          case Some(found: BoolColumn) =>
            val bank = maskValues.size
            maskValues += found.values
            maskWords += wordsOf(found)
            maskBound(ordinal) = bank
            Some(bank)
          case _ => None

    def outputPresent(): Array[Boolean] =
      if dense then null else new Array[Boolean](length)

    var slot = 0
    var failed = false
    while slot < steps.length && !failed do
      val ordinal = width + slot
      steps.lift(slot) match
        case Some(Step.Compute(ColumnExpr.UserCall(function, args, maskOrdinal), _)) =>
          val sources = args.map(bindInput)
          val maskBank = maskOrdinal match
            case None => Some(-1)
            case Some(at) => bindMask(at)
          (sources.forall(_.isDefined), maskBank, outKind(function.resultKind)) match
            case (true, Some(bank), out) if out != 0 && callCode(function) != 0 =>
              maskSlots(slot) = bank
              argSlots(slot) = sources.map(_.get).toArray
              val present = outputPresent()
              val src = function.resultKind match
                case ColumnKind.Float64 =>
                  pushDouble(ordinal, new Array[Double](length), null, present)
                case ColumnKind.Int64 =>
                  pushLong(ordinal, new Array[Long](length), null, present)
                case ColumnKind.Int32 =>
                  pushInt(ordinal, new Array[Int](length), null, present)
                case ColumnKind.Bool =>
                  pushBool(ordinal, new Array[Byte](length), present)
                case _ =>
                  failed = true
                  null
              if src != null then
                outK(slot) = out
                outB(slot) = src.bank
            case _ =>
              failed = true
        case Some(Step.Compute(ColumnExpr.Cast(input, to), _)) =>
          (bindInput(input), castCode(fields, input, to)) match
            case (Some(src), Some(_)) =>
              argSlots(slot) = Array(src)
              val present = outputPresent()
              val written = to match
                case ColumnKind.Float64 =>
                  pushDouble(ordinal, new Array[Double](length), null, present)
                case ColumnKind.Int64 =>
                  pushLong(ordinal, new Array[Long](length), null, present)
                case ColumnKind.Int32 =>
                  pushInt(ordinal, new Array[Int](length), null, present)
                case _ =>
                  failed = true
                  null
              if written != null then
                outK(slot) = outKind(to)
                outB(slot) = written.bank
            case _ =>
              failed = true
        case _ =>
          failed = true
      slot += 1

    if failed then None
    else
      val banks = new FusedUserTemplates.Banks
      banks.d = doubles.toArray
      banks.dv = doubleWords.toArray
      banks.dp = doublePresent.toArray
      banks.l = longs.toArray
      banks.lv = longWords.toArray
      banks.lp = longPresent.toArray
      banks.i = ints.toArray
      banks.iv = intWords.toArray
      banks.ip = intPresent.toArray
      banks.f = floats.toArray
      banks.fv = floatWords.toArray
      banks.m = decimals.toArray
      banks.mv = decimalWords.toArray
      banks.maskV = maskValues.toArray
      banks.maskW = maskWords.toArray
      banks.boolOut = boolOut.toArray
      banks.boolPresent = boolPresent.toArray
      banks.dense = dense
      Some(new Binding(banks, argSlots, maskSlots, outK, outB))

  private def inputsDense(
      batch: ColumnBatch,
      steps: Vector[Step],
      width: Int,
      length: Int,
  ): Boolean =
    steps.forall {
      case Step.Compute(ColumnExpr.UserCall(_, args, mask), _) =>
        mask.isEmpty && args.forall(ordinal =>
          beyond(ordinal, width) || present(batch, ordinal, length),
        )
      case Step.Compute(ColumnExpr.Cast(input, _), _) =>
        beyond(input, width) || present(batch, input, length)
      case _ => false
    }

  private def beyond(ordinal: Int, width: Int): Boolean = ordinal >= width

  private def present(batch: ColumnBatch, ordinal: Int, length: Int): Boolean =
    batch.columns.lift(ordinal).exists(column => Validity.livePresent(column.validity, length))

  private def outKind(kind: ColumnKind): Int = kind match
    case ColumnKind.Float64 => 1
    case ColumnKind.Int64 => 2
    case ColumnKind.Int32 => 3
    case ColumnKind.Bool => 4
    case _ => 0

  private def cached(key: Key, plan: FusedUserTemplates.Plan): FusedUserTemplates.Pass =
    val found = cache.get(key)
    if found != null then found
    else
      val created = define(plan)
      if cache.size >= MaxClasses then created
      else
        val raced = cache.putIfAbsent(key, created)
        if raced == null then created else raced

  private def define(plan: FusedUserTemplates.Plan): FusedUserTemplates.Pass =
    val template = classOf[FusedUserTemplates.Numeric]
    val resource =
      template.getResourceAsStream("/" + template.getName.replace('.', '/') + ".class")
    val bytes =
      try resource.readAllBytes()
      finally resource.close()
    val lookup = MethodHandles.lookup().defineHiddenClassWithClassData(bytes, plan, true)
    val ctor = lookup.findConstructor(
      lookup.lookupClass(),
      MethodType.methodType(java.lang.Void.TYPE),
    )
    ctor.invoke() match
      case pass: FusedUserTemplates.Pass => pass
      case _ => throw new IllegalStateException("fused user class")

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Var",
      "org.wartremover.warts.Equals",
      "org.wartremover.warts.Any",
    ),
  )
  private final class Key(private[internal] val plan: FusedUserTemplates.Plan):
    private val code: Int = hashed()

    private def hashed(): Int =
      var hash = plan.n
      def mix(values: Array[Int]): Unit =
        var index = 0
        while index < values.length do
          hash = hash * 31 + values(index)
          index += 1
      mix(plan.kind)
      mix(plan.ak)
      mix(plan.ab)
      mix(plan.ap)
      mix(plan.bk)
      mix(plan.bb)
      mix(plan.bp)
      mix(plan.mask)
      mix(plan.scale)
      mix(plan.outK)
      mix(plan.outB)
      var index = 0
      while index < plan.handle.length do
        val handle = plan.handle(index)
        hash = hash * 31 + (if handle == null then 0 else System.identityHashCode(handle))
        index += 1
      hash

    override def hashCode: Int = code

    override def equals(other: Any): Boolean = other match
      case key: Key =>
        code == key.code &&
        plan.n == key.plan.n &&
        same(plan.kind, key.plan.kind) &&
        same(plan.ak, key.plan.ak) &&
        same(plan.ab, key.plan.ab) &&
        same(plan.ap, key.plan.ap) &&
        same(plan.bk, key.plan.bk) &&
        same(plan.bb, key.plan.bb) &&
        same(plan.bp, key.plan.bp) &&
        same(plan.mask, key.plan.mask) &&
        same(plan.scale, key.plan.scale) &&
        same(plan.outK, key.plan.outK) &&
        same(plan.outB, key.plan.outB) &&
        handles(plan.handle, key.plan.handle)
      case _ => false

    private def same(left: Array[Int], right: Array[Int]): Boolean =
      java.util.Arrays.equals(left, right)

    private def handles(left: Array[MethodHandle], right: Array[MethodHandle]): Boolean =
      left.length == right.length &&
        {
          var index = 0
          var same = true
          while index < left.length && same do
            same = left(index) eq right(index)
            index += 1
          same
        }
