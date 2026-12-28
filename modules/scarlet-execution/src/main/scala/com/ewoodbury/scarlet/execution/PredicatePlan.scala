package com.ewoodbury.scarlet.execution

import scala.annotation.tailrec

import com.ewoodbury.scarlet.api.internal.IntJoinTriplePredicate
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{ColumnPick, Plan, Rel}

/**
 * One compiled filter stack.
 *
 * [[compile]] walks consecutive filters and stops at a map, the same cut as [[FilterChain]]. The
 * cast reads the erased function once and does not call it. [[applyAtom]] runs one existing kernel
 * on the given range. It does not take a [[Compiled]], so an encoder cannot apply the predicate a
 * second time. [[selectionSteps]] returns steps for a pair, triple, string-pair, or long-pair slot
 * stack, including a row atom and a stack of one. An element stack is `None`, and the caller
 * chains [[applyAtom]], one morsel visit per atom. [[pairSteps]] is the keep vector for a pair
 * stack. It is not a second compile, and it is not [[selectionSteps]].
 *
 * Named erasure boundary. The physical slot chose the function. A wrong erased type throws
 * [[ColumnarFallback]], and [[Executor.act]] returns `None`. A cast that fails while a predicate
 * runs is a plain `ClassCastException` and propagates.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Equals",
    "org.wartremover.warts.Throw",
  ),
)
private[execution] object PredicatePlan:

  /**
   * A Scala 3 enum already defines `ordinal` as the case index. This hierarchy keeps `ordinal` as
   * the column the kernel reads.
   */
  sealed trait Atom
  object Atom:

    final case class Int32(ordinal: Int, keep: ColumnKernel.Int32Predicate) extends Atom
    final case class Int64(ordinal: Int, keep: ColumnKernel.Int64Predicate) extends Atom
    final case class Float64(ordinal: Int, keep: ColumnKernel.Float64Predicate) extends Atom
    final case class Float32(ordinal: Int, keep: Float32Kernel.Float32Predicate) extends Atom
    final case class Bool(ordinal: Int, keep: ColumnKernel.BoolPredicate) extends Atom
    final case class Utf8(ordinal: Int, keep: ColumnKernel.Utf8Predicate) extends Atom
    final case class Utf8Literals(ordinal: Int, groups: Vector[Vector[String]]) extends Atom
    final case class PairRow(keep: PairKernel.IntPairPredicate) extends Atom
    final case class TripleRow(keep: PairKernel.IntTriplePredicate) extends Atom
    final case class LongPairRow(keep: LongPairKernel.LongPairPredicate) extends Atom
    final case class LongPairKey(keep: ColumnKernel.Int64Predicate) extends Atom
    final case class LongPairValue(ordinal: Int, keep: ColumnKernel.Int64Predicate) extends Atom
    final case class PairKey(keep: ColumnKernel.Int32Predicate) extends Atom
    final case class PairValue(ordinal: Int, keep: ColumnKernel.Int32Predicate) extends Atom

    /** A whole-row `(String, Int)` predicate. It selects with the key and value atoms. */
    final case class StringRow(keep: StringPairRow.Predicate) extends Atom

  final case class Compiled(atoms: Vector[Atom])

  /** `None` when `op` is not a filter stack. A mistyped predicate throws instead. */
  def compile(op: PhysicalOp): Option[Compiled] =
    val found = layers(op)
    if (found.isEmpty) then None
    else
      // A lone element filter keeps the old cast-only path: the cast succeeds and the kernel
      // raises on first use. The reflection check belongs to a stack, where a wrong atom would
      // otherwise run earlier user predicates before it fails.
      val strict = found.length > 1
      Some(Compiled(found.map(layer => toAtom(op.kind, layer, strict)).toVector))

  /**
   * One kernel on `[start, start + length)`. The predicate was adapted when the atom was built. An
   * int filter sizes the other columns to `length`, the window, not the parent batch.
   */
  def applyAtom(batch: ColumnBatch, start: Int, length: Int, atom: Atom): ColumnBatch =
    atom match
      case Atom.Int32(_, keep: JoinColumn) =>
        // The innermost filter runs first. A slot atom publishes stored zeros for itself. A
        // whole-row atom earlier in the stack still sees the clear bit and drops that row.
        val dense = ColumnBatches.presentStoredZeros(batch)
        PairKernel.filterTriple(dense, start, length, keep.onTriple)
      case Atom.Int32(ordinal, keep) =>
        ColumnKernel.filterInt32(batch, ordinal, start, length, keep, length)
      case Atom.Int64(ordinal, keep) =>
        ColumnKernel.filterInt64(batch, ordinal, start, length, keep)
      case Atom.Float64(ordinal, keep) =>
        ColumnKernel.filterFloat64(batch, ordinal, start, length, keep)
      case Atom.Float32(ordinal, keep) =>
        Float32Kernel.filter(batch, ordinal, start, length, keep)
      case Atom.Bool(ordinal, keep) =>
        ColumnKernel.filterBool(batch, ordinal, start, length, keep)
      case Atom.Utf8(ordinal, keep) =>
        ColumnKernel.filterUtf8(batch, ordinal, start, length, keep)
      case Atom.Utf8Literals(ordinal, groups) =>
        ColumnKernel.filterUtf8ByValues(batch, ordinal, start, length, oneGroup(groups))
      case Atom.PairRow(keep) =>
        PairKernel.filter(batch, start, length, keep)
      case Atom.TripleRow(keep) =>
        PairKernel.filterTripleRow(batch, start, length, keep)
      case Atom.LongPairRow(keep) =>
        LongPairKernel.filter(batch, start, length, keep)
      case Atom.LongPairKey(keep) =>
        ColumnKernel.filterInt64(batch, encodedOrdinal(batch, 0), start, length, keep)
      case Atom.LongPairValue(ordinal, keep) =>
        ColumnKernel.filterInt64(batch, encodedOrdinal(batch, ordinal), start, length, keep)
      case Atom.PairKey(keep) =>
        ColumnKernel.filterInt32(batch, encodedOrdinal(batch, 0), start, length, keep, length)
      case Atom.PairValue(ordinal, keep) =>
        ColumnKernel.filterInt32(
          batch,
          encodedOrdinal(batch, ordinal),
          start,
          length,
          keep,
          length,
        )
      case Atom.StringRow(keep) =>
        Selection(batch, start, length, Seq(Selection.Step.StringPair(keep)))

  /**
   * Pair, triple, string-pair, and long-pair slot steps, including a row atom. An element atom,
   * including an int filter at ordinal 0, is `None`, so that stack is not one [[Selection]] pass.
   * A long key is [[Selection.Step.Int64]] at ordinal 0. A long value is [[Selection.Step.Int64]]
   * at the compiled ordinal. A long row is [[Selection.Step.LongPair]]. Those key and value atoms
   * are not pair atoms, and [[encoded]] does not rewrite them. A string-pair key is
   * [[Selection.Step.Utf8]]. A string-pair value is [[Selection.Step.Int32]], the same step a pair
   * value already uses. A string-pair row is [[Selection.Step.StringPair]]. A whole-row step reads
   * both columns, and [[encoded]] does not move it to ordinal 0.
   */
  def selectionSteps(compiled: Compiled): Option[Vector[Selection.Step]] =
    val atoms = compiled.atoms
    if (atoms.isEmpty) then None
    else
      // Pair, then long pair, then triple, then string pair. A pair value also has the string
      // bit, so a stack of only pair values stays on the pair arm.
      val mask = atoms.foldLeft(AllFamilies)((bits, atom) => bits & atomFamilies(atom))
      if ((mask & PairFamily) != 0) then Some(atoms.map(pairSelection))
      else if ((mask & LongFamily) != 0) then Some(atoms.map(longSelection))
      else if ((mask & TripleFamily) != 0) then Some(atoms.map(tripleSelection))
      else if ((mask & StringFamily) != 0) then Some(atoms.map(stringPairSelection))
      else None

  /**
   * A one-column encode stores the demanded side at index 0. [[compile]] records logical ordinal 1
   * on [[Atom.PairValue]]. The root ordinal set decided the encode, and it is not on the atom. Any
   * other set keeps the compiled ordinals. A whole-row atom reads both columns, so a stack that
   * contains one does not move a value step onto ordinal 0.
   */
  def encoded(compiled: Compiled, ordinals: Set[Int]): Compiled =
    if (ordinals.size == 1 && !compiled.atoms.exists(wholeRow)) then
      Compiled(compiled.atoms.map {
        case Atom.PairValue(_, keep) => Atom.PairValue(0, keep)
        case atom => atom
      })
    else compiled

  /** A row step has no ordinal. A one-column demand must not rewrite the stack onto column 0. */
  private def wholeRow(atom: Atom): Boolean = atom match
    case Atom.PairRow(_) | Atom.TripleRow(_) | Atom.LongPairRow(_) | Atom.StringRow(_) => true
    case Atom.Int32(_, _) | Atom.Int64(_, _) | Atom.Float64(_, _) | Atom.Float32(_, _) |
        Atom.Bool(_, _) | Atom.Utf8(_, _) | Atom.Utf8Literals(_, _) | Atom.LongPairKey(_) |
        Atom.LongPairValue(_, _) | Atom.PairKey(_) | Atom.PairValue(_, _) =>
      false

  /**
   * Pair keep steps in source order. `None` unless every atom is a pair keep, so the vector is
   * only [[PairStep.KeepKey]], [[PairStep.KeepValue]], and [[PairStep.KeepRow]]. The predicate was
   * cast when the atom was built. This does not cast it again and does not run it. Interpreting
   * the filtered plan and also passing the vector to `sumByKey` applies it twice.
   */
  def pairSteps(compiled: Compiled): Option[Vector[PairStep]] =
    foldAtoms(compiled.atoms) { (steps, atom) =>
      atom match
        case Atom.PairKey(keep) => Some(steps :+ PairStep.KeepKey(value => keep(value)))
        case Atom.PairValue(_, keep) => Some(steps :+ PairStep.KeepValue(value => keep(value)))
        case Atom.PairRow(keep) =>
          Some(steps :+ PairStep.KeepRow((key, value) => keep(key, value)))
        case _ => None
    }

  /**
   * Keep steps for a contiguous pair-filter prefix, and the plan under that prefix.
   *
   * The physical child only carries [[PhysicalOp.Kind.Pairs]] so [[compile]] can read the slots.
   * It is not interpreted. The returned plan is [[childOf]]'s source.
   */
  private[execution] def pairKeeps(plan: Plan[?]): (Plan[?], Vector[PairStep]) =
    val compiled = compile(pairStack(plan)).getOrElse(missingStack)
    (filterBase(plan), pairSteps(compiled).getOrElse(missingStack))

  /**
   * The atom of the filter this arm matched, which is the outermost one. A stack below it is
   * interpreted by the fold's own `interpret(source, child)` call, so it is not applied here.
   */
  private[execution] def int32Filter(op: PhysicalOp): ColumnKernel.Int32Predicate =
    outerKeep(op) { case Atom.Int32(_, keep) => keep }

  /** The outermost atom. A mistyped predicate throws [[ColumnarFallback]] from [[compile]]. */
  private[execution] def int64Filter(op: PhysicalOp): ColumnKernel.Int64Predicate =
    outerKeep(op) { case Atom.Int64(_, keep) => keep }

  /** The outermost atom. A mistyped predicate throws [[ColumnarFallback]] from [[compile]]. */
  private[execution] def float64Filter(op: PhysicalOp): ColumnKernel.Float64Predicate =
    outerKeep(op) { case Atom.Float64(_, keep) => keep }

  /** Dictionary groups in source order. `None` unless every atom is a literal group. */
  def literalGroups(compiled: Compiled): Option[Vector[Vector[String]]] =
    foldAtoms(compiled.atoms) { (groups, atom) =>
      atom match
        case Atom.Utf8Literals(_, next) => Some(groups ++ next)
        case _ => None
    }

  /**
   * `None` on the first atom `read` declines, and `None` when nothing was kept. A keep closure
   * inside a successful arm is built once, at plan time.
   */
  private def foldAtoms[A](
      atoms: Vector[Atom],
  )(read: (Vector[A], Atom) => Option[Vector[A]]): Option[Vector[A]] =
    val seed: Option[Vector[A]] = Some(Vector.empty[A])
    atoms.foldLeft(seed)((acc, atom) => acc.flatMap(items => read(items, atom))).filter(_.nonEmpty)

  def accepts(op: PhysicalOp): Boolean = one(op).isDefined

  /**
   * Operator under the filter stack. An operator that is not a filter is returned as itself.
   */
  def childOf(op: PhysicalOp): PhysicalOp =
    @tailrec
    def loop(currentOp: PhysicalOp): PhysicalOp =
      one(currentOp) match
        case Some((child, _)) => loop(child)
        case None => currentOp

    loop(op)

  /** Slot of the filter nearest the source. `None` when there is no filter. */
  def openingSlot(op: PhysicalOp): Option[PhysicalOp.Slot] =
    layers(op).headOption.map(_.slot)

  /** [[ColumnarFallback]] for a batch this stack does not compact. The slot picks the message. */
  def unsupported(slot: PhysicalOp.Slot): Nothing =
    throw new ColumnarFallback(slotMessage(slot))

  private def outerAtom(op: PhysicalOp): Atom = compile(op) match
    case Some(Compiled(atoms)) => atoms.lastOption.getOrElse(missingFilter)
    case _ => missingFilter

  /** The outermost atom. A mismatch is the same fallback as a missing element filter. */
  private def outerKeep[A](op: PhysicalOp)(read: PartialFunction[Atom, A]): A =
    read.applyOrElse(outerAtom(op), (_: Atom) => missingFilter)

  private def pairStack(plan: Plan[?]): PhysicalOp = plan match
    case Plan.FilterOp(source, keep) =>
      PhysicalOp.Filter(pairStack(source), PhysicalOp.Slot.Row, keep)
    case Plan.RelOp(Rel.FilterOpaque(_, keep, Some(ColumnPick.Key)), Vector(source)) =>
      PhysicalOp.Filter(pairStack(source), PhysicalOp.Slot.Key, keep)
    case Plan.RelOp(Rel.FilterOpaque(_, keep, Some(ColumnPick.Value)), Vector(source)) =>
      PhysicalOp.Filter(pairStack(source), PhysicalOp.Slot.Value, keep)
    case _ => PhysicalOp.Scan(PhysicalOp.Kind.Pairs, Seq.empty)

  @tailrec
  private def filterBase(plan: Plan[?]): Plan[?] = plan match
    case Plan.FilterOp(source, _) => filterBase(source)
    case Plan.RelOp(Rel.FilterOpaque(_, _, Some(_)), Vector(source)) => filterBase(source)
    case _ => plan

  // Both are fallback signals: the planner catches ColumnarFallback and returns None, which
  // sends the plan to the row path.
  private def missingFilter: Nothing =
    throw new ColumnarFallback("element filter did not compile")

  private def missingStack: Nothing =
    throw new ColumnarFallback("pair filter stack has no predicate")

  private final class JoinColumn(recognized: IntJoinTriplePredicate[?], ordinal: Int)
      extends ColumnKernel.Int32Predicate:

    val onTriple: PairKernel.IntTriplePredicate = ordinal match
      case 0 => (key, _, _) => recognized.keep(key)
      case 1 => (_, left, _) => recognized.keep(left)
      case 2 => (_, _, right) => recognized.keep(right)
      case _ => throw new IllegalStateException("triple filter lost its slot predicate")

    def apply(value: Int): Boolean = recognized.keep(value)

  private final case class Layer(predicate: Any, slot: PhysicalOp.Slot)

  private def layers(op: PhysicalOp): List[Layer] =
    @tailrec
    def loop(currentOp: PhysicalOp, acc: List[Layer]): List[Layer] =
      one(currentOp) match
        case Some((child, layer)) => loop(child, layer :: acc)
        case None => acc

    loop(op, Nil)

  private def one(op: PhysicalOp): Option[(PhysicalOp, Layer)] =
    op match
      case PhysicalOp.Filter(child, slot, predicate) => Some((child, Layer(predicate, slot)))
      case _ => None

  private def toAtom(kind: PhysicalOp.Kind, layer: Layer, strict: Boolean): Atom =
    (kind, layer.slot) match
      case (PhysicalOp.Kind.Ints, PhysicalOp.Slot.Element) =>
        int32Atom(0, layer.predicate, strict)
      case (PhysicalOp.Kind.Longs, PhysicalOp.Slot.Element) =>
        int64Atom(0, layer.predicate, strict)
      case (PhysicalOp.Kind.Floats, PhysicalOp.Slot.Element) =>
        float64Atom(0, layer.predicate, strict)
      case (PhysicalOp.Kind.Float32s, PhysicalOp.Slot.Element) =>
        float32Atom(0, layer.predicate, strict)
      case (PhysicalOp.Kind.Bools, PhysicalOp.Slot.Element) =>
        boolAtom(0, layer.predicate, strict)
      case (PhysicalOp.Kind.Strings, PhysicalOp.Slot.Element) =>
        stringAtom(0, layer.predicate, strict)
      case (PhysicalOp.Kind.Pairs, PhysicalOp.Slot.Key) => pairKey(layer.predicate)
      case (PhysicalOp.Kind.Pairs, PhysicalOp.Slot.Value) => pairValue(layer.predicate)
      case (PhysicalOp.Kind.Pairs, PhysicalOp.Slot.Row) => pairRow(layer.predicate)
      case (PhysicalOp.Kind.LongPairs, PhysicalOp.Slot.Row) => longPairRow(layer.predicate)
      case (PhysicalOp.Kind.LongPairs, PhysicalOp.Slot.Key) => longPairKey(layer.predicate)
      case (PhysicalOp.Kind.LongPairs, PhysicalOp.Slot.Value) => longPairValue(layer.predicate)
      case (PhysicalOp.Kind.LongPairs, slot) => unsupported(slot)
      case (PhysicalOp.Kind.StringPairs, PhysicalOp.Slot.Key) =>
        stringAtom(0, layer.predicate, strict)
      case (PhysicalOp.Kind.StringPairs, PhysicalOp.Slot.Value) =>
        pairValue(layer.predicate)
      case (PhysicalOp.Kind.StringPairs, PhysicalOp.Slot.Row) =>
        stringPairRow(layer.predicate)
      case (PhysicalOp.Kind.Triples, PhysicalOp.Slot.TripleKey) => triple(0, layer.predicate)
      case (PhysicalOp.Kind.Triples, PhysicalOp.Slot.TripleLeftValue) =>
        triple(1, layer.predicate)
      case (PhysicalOp.Kind.Triples, PhysicalOp.Slot.TripleRightValue) =>
        triple(2, layer.predicate)
      case (PhysicalOp.Kind.Triples, PhysicalOp.Slot.TripleRow) => tripleRow(layer.predicate)
      case (PhysicalOp.Kind.Triples, PhysicalOp.Slot.Key | PhysicalOp.Slot.Value) =>
        throw new ColumnarFallback(
          "a key or value filter above a triple project is counted from the probe",
        )
      case (PhysicalOp.Kind.LongTriples, slot) => unsupported(slot)
      case (_, PhysicalOp.Slot.Element) =>
        throw new IllegalStateException(elementMessage)
      case (_, PhysicalOp.Slot.Row | PhysicalOp.Slot.Key | PhysicalOp.Slot.Value) =>
        throw new IllegalStateException(pairMessage)
      case (
            _,
            PhysicalOp.Slot.TripleKey | PhysicalOp.Slot.TripleLeftValue |
            PhysicalOp.Slot.TripleRightValue | PhysicalOp.Slot.TripleRow,
          ) =>
        layer.predicate match
          case _: IntJoinTriplePredicate[?] => throw new IllegalStateException(tripleMessage)
          case _ => throw new IllegalStateException("triple filter lost its slot predicate")

  private def int32Atom(ordinal: Int, predicate: Any, strict: Boolean): Atom =
    if (strict) then requireSpecialized(predicate, "apply$mcZI$sp", classOf[Int], classOf[Boolean])
    val keep = predicate.asInstanceOf[Int => Boolean]
    val adapted: ColumnKernel.Int32Predicate = value => keep(value)
    Atom.Int32(ordinal, adapted)

  private def int64Atom(ordinal: Int, predicate: Any, strict: Boolean): Atom =
    if (strict) then
      requireSpecialized(predicate, "apply$mcZJ$sp", classOf[Long], classOf[Boolean])
    Atom.Int64(ordinal, longKeep(predicate))

  private def float64Atom(ordinal: Int, predicate: Any, strict: Boolean): Atom =
    if (strict) then
      requireSpecialized(predicate, "apply$mcZD$sp", classOf[Double], classOf[Boolean])
    val keep = predicate.asInstanceOf[Double => Boolean]
    val adapted: ColumnKernel.Float64Predicate = value => keep(value)
    Atom.Float64(ordinal, adapted)

  private def float32Atom(ordinal: Int, predicate: Any, strict: Boolean): Atom =
    if (strict) then
      requireSpecialized(predicate, "apply$mcZF$sp", classOf[Float], classOf[Boolean])
    val keep = predicate.asInstanceOf[Float => Boolean]
    val adapted: Float32Kernel.Float32Predicate = value => keep(value)
    Atom.Float32(ordinal, adapted)

  private def boolAtom(ordinal: Int, predicate: Any, strict: Boolean): Atom =
    if (strict && !acceptsBoolean(predicate)) then rejectPredicate(predicate)
    val keep = predicate.asInstanceOf[Boolean => Boolean]
    val adapted: ColumnKernel.BoolPredicate = value => keep(value)
    Atom.Bool(ordinal, adapted)

  private def stringAtom(ordinal: Int, predicate: Any, strict: Boolean): Atom =
    PlanNarrow.dictionaryStringLiterals(predicate) match
      case Some(literals) => Atom.Utf8Literals(ordinal, Vector(literals))
      case None =>
        // Asymmetry with the primitive atoms is deliberate: a primitive-specialized `apply`
        // proves the function is not a `String => Boolean`. The primitive builders require that
        // proof; a string filter rejects it.
        if (strict && specializedApply(predicate)) then rejectPredicate(predicate)
        val keep = predicate.asInstanceOf[String => Boolean]
        val adapted: ColumnKernel.Utf8Predicate = value => keep(value)
        Atom.Utf8(ordinal, adapted)

  private def pairKey(predicate: Any): Atom =
    // The cast succeeds for any `Function1`. A long function throws when the kernel calls it.
    Atom.PairKey(storedInt32(predicate))

  private def pairValue(predicate: Any): Atom =
    Atom.PairValue(1, storedInt32(predicate))

  /** Stored directly. A dense count calls `call`, not a trait adapter around this function. */
  private def storedInt32(predicate: Any): Selection.Int32Function =
    new Selection.Int32Function(predicate.asInstanceOf[Int => Boolean])

  private def pairRow(predicate: Any): Atom =
    // `(Int, Int) => Boolean` boxes the pair. The adapter is built once, not per row.
    val keep = predicate.asInstanceOf[((Int, Int)) => Boolean]
    val adapted: PairKernel.IntPairPredicate = (key, value) => keep((key, value))
    Atom.PairRow(adapted)

  private def tripleRow(predicate: Any): Atom =
    // `(Int, (Int, Int)) => Boolean` boxes the row. The adapter is built once, not per row.
    // The cast succeeds for any `Function1`. A wrong function throws when the kernel calls it.
    val keep = predicate.asInstanceOf[((Int, (Int, Int))) => Boolean]
    val adapted: PairKernel.IntTriplePredicate = (key, left, right) => keep((key, (left, right)))
    Atom.TripleRow(adapted)

  private def longPairRow(predicate: Any): Atom =
    // The adapter is built once, not per row, but `(Long, Long) => Boolean` still boxes the two
    // longs and the pair on every call. That boundary is the same one `pairRow` pays.
    // The cast succeeds for any `Function1`. A wrong function throws when the kernel calls it.
    val keep = predicate.asInstanceOf[((Long, Long)) => Boolean]
    val adapted: LongPairKernel.LongPairPredicate = (key, value) => keep((key, value))
    Atom.LongPairRow(adapted)

  private def stringPairRow(predicate: Any): Atom =
    // `(String, Int) => Boolean` boxes the pair. The adapter is built once, not per row.
    // The cast succeeds for any `Function1`. A wrong function throws when the kernel calls it.
    val keep = predicate.asInstanceOf[((String, Int)) => Boolean]
    Atom.StringRow(new StringPairRow.Adapted(keep))

  private def longPairKey(predicate: Any): Atom =
    // The cast succeeds for any `Function1`. A wrong function throws when the kernel calls it.
    Atom.LongPairKey(longKeep(predicate))

  private def longPairValue(predicate: Any): Atom =
    Atom.LongPairValue(1, longKeep(predicate))

  /** One `Long => Boolean` adapter, built once per atom. [[int64Atom]] uses the same lambda. */
  private def longKeep(predicate: Any): ColumnKernel.Int64Predicate =
    val keep = predicate.asInstanceOf[Long => Boolean]
    value => keep(value)

  private def triple(ordinal: Int, predicate: Any): Atom =
    val recognized = predicate match
      case found: IntJoinTriplePredicate[?] => found
      case _ => throw new IllegalStateException("triple filter lost its slot predicate")
    Atom.Int32(ordinal, new JoinColumn(recognized, ordinal))

  // Checked in this order by [[selectionSteps]]. A pair value is both a pair and a string pair.
  private val PairFamily = 1
  private val LongFamily = 2
  private val TripleFamily = 4
  private val StringFamily = 8
  private val AllFamilies = -1

  /** A plain int atom is not a triple. Only a join-column int is. */
  private def atomFamilies(atom: Atom): Int = atom match
    case Atom.PairKey(_) | Atom.PairRow(_) => PairFamily
    case Atom.PairValue(_, _) => PairFamily | StringFamily
    case Atom.LongPairKey(_) | Atom.LongPairValue(_, _) | Atom.LongPairRow(_) => LongFamily
    case Atom.Int32(_, _: JoinColumn) => TripleFamily
    case Atom.Utf8(_, _) | Atom.Utf8Literals(_, _) | Atom.StringRow(_) => StringFamily
    case Atom.Int32(_, _) | Atom.Int64(_, _) | Atom.Float64(_, _) | Atom.Float32(_, _) |
        Atom.Bool(_, _) | Atom.TripleRow(_) =>
      0

  private def longSelection(atom: Atom): Selection.Step = atom match
    case Atom.LongPairKey(keep) => Selection.Step.Int64(0, keep)
    case Atom.LongPairValue(ordinal, keep) => Selection.Step.Int64(ordinal, keep)
    case Atom.LongPairRow(keep) => Selection.Step.LongPair(keep)
    case _ =>
      throw new IllegalStateException("long pair selection expected a key, a value, or a row")

  private def pairSelection(atom: Atom): Selection.Step = atom match
    case Atom.PairKey(keep) => Selection.Step.Int32(0, keep)
    case Atom.PairValue(ordinal, keep) => Selection.Step.Int32(ordinal, keep)
    case Atom.PairRow(keep) => Selection.Step.IntPair(keep)
    case _ => throw new IllegalStateException(pairMessage)

  private def tripleSelection(atom: Atom): Selection.Step = atom match
    case Atom.Int32(ordinal, keep) => Selection.Step.IntTriple(ordinal, keep)
    case _ => throw new IllegalStateException(tripleMessage)

  private def stringPairSelection(atom: Atom): Selection.Step = atom match
    case Atom.Utf8(ordinal, keep) => Selection.Step.Utf8(ordinal, keep)
    case Atom.Utf8Literals(ordinal, groups) =>
      val keep: ColumnKernel.Utf8Predicate = value => groups.exists(_.contains(value))
      Selection.Step.Utf8(ordinal, keep)
    case Atom.PairValue(ordinal, keep) => Selection.Step.Int32(ordinal, keep)
    case Atom.StringRow(keep) => Selection.Step.StringPair(keep)
    case _ =>
      throw new IllegalStateException("string pair selection expected a key, a value, or a row")

  /** A one-column encode stores the demanded ordinal at index 0. */
  private def encodedOrdinal(batch: ColumnBatch, ordinal: Int): Int =
    if (batch.columns.length == 1) then 0 else ordinal

  private def oneGroup(groups: Vector[Vector[String]]): Vector[String] = groups match
    case Vector(literals) => literals
    case _ => throw new IllegalStateException("a literal atom has one group")

  private val elementMessage =
    "columnar element filter expects ints, longs, floats, booleans, or strings"

  private val pairMessage = "columnar op expected int pairs"

  private[execution] val tripleMessage =
    "columnar op expected int triples"

  /** An outer batch carries an absent side, so the row predicate cannot read it as a triple. */
  private[execution] val outerMessage =
    "columnar filter does not support an outer-join batch"

  private def slotMessage(slot: PhysicalOp.Slot): String = slot match
    case PhysicalOp.Slot.Element => elementMessage
    case PhysicalOp.Slot.Row | PhysicalOp.Slot.Key | PhysicalOp.Slot.Value => pairMessage
    case PhysicalOp.Slot.TripleKey | PhysicalOp.Slot.TripleLeftValue |
        PhysicalOp.Slot.TripleRightValue | PhysicalOp.Slot.TripleRow =>
      tripleMessage

  private def requireSpecialized(
      predicate: Any,
      specialized: String,
      argument: Class[?],
      result: Class[?],
  ): Unit =
    if (!declaresSpecialized(predicate, specialized, argument, result)) then
      rejectPredicate(predicate)

  private def declaresSpecialized(
      predicate: Any,
      specialized: String,
      argument: Class[?],
      result: Class[?],
  ): Boolean =
    predicate.getClass.getDeclaredMethods.exists { method =>
      !method.isBridge &&
      method.getName == specialized &&
      method.getParameterCount == 1 &&
      method.getParameterTypes()(0).eq(argument) &&
      method.getReturnType.eq(result)
    }

  /** A primitive specialized `apply` is the implementation. A bridge does not count. */
  private def specializedApply(predicate: Any): Boolean =
    predicate.getClass.getDeclaredMethods.exists { method =>
      method.getName.startsWith("apply$mc") && !method.isBridge
    }

  /**
   * JDK 25 flags the extra `apply` overloads a LambdaMetafactory spin declares as bridges; JDK 21
   * did not. A spin is a hidden class, so its bridge flag is ignored, as before. A named class
   * keeps the no-bridge rule.
   */
  private def acceptsBoolean(predicate: Any): Boolean =
    val hidden = predicate.getClass.isHidden
    !specializedApply(predicate) &&
    predicate.getClass.getDeclaredMethods.exists(method => booleanApply(method, hidden))

  private def booleanApply(method: java.lang.reflect.Method, hidden: Boolean): Boolean =
    (hidden || !method.isBridge) &&
      method.getName == "apply" &&
      method.getParameterCount == 1 &&
      (primitiveBoolean(method) || erasedBoolean(method) || boxedBoolean(method))

  private def primitiveBoolean(method: java.lang.reflect.Method): Boolean =
    method.getParameterTypes()(0).eq(classOf[Boolean]) &&
      method.getReturnType.eq(classOf[Boolean])

  /** A lambda declares `apply(Object)` and returns a primitive boolean. */
  private def erasedBoolean(method: java.lang.reflect.Method): Boolean =
    method.getParameterTypes()(0).eq(classOf[Object]) &&
      method.getReturnType.eq(classOf[Boolean])

  private def boxedBoolean(method: java.lang.reflect.Method): Boolean =
    method.getParameterTypes()(0).eq(classOf[Object]) &&
      method.getReturnType.eq(classOf[java.lang.Boolean])

  private def rejectPredicate(predicate: Any): Nothing =
    throw new ColumnarFallback(s"columnar filter predicate is ${predicate.getClass.getName}")
