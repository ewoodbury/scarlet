package com.ewoodbury.scarlet.execution

import java.lang.ref.{ReferenceQueue, SoftReference, WeakReference}
import java.util.concurrent.ConcurrentHashMap

import scala.collection.immutable.ArraySeq

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.Partition

import Executor.Columns

/**
 * Encode, project, filter, and `mapValues` for `(String, Int)` batches.
 *
 * A batch is a UTF-8 dictionary key and an int value. A null key is a clear bit on the key and
 * stays in the batch. A null int is a clear value bit and is not stored as zero. `mapValues`
 * rewrites column 1 and copies both bits, so a null int stays null and the new value does not
 * inherit a clear key bit. A `(String, Int)` map writes a new dictionary and an int column, and
 * each output batch owns that dictionary. A value projection of a kept null int declines. A value
 * filter drops a clear bit first, so that projection stays columnar when every survivor is
 * present.
 *
 * [[encoded]] may publish a one-column batch when demand narrowed the read to the key or the
 * value. A [[PhysicalOp.Column]] or the filter path consumes that shape; a column wraps the batch
 * as [[Columns.Strings]] or [[Columns.Ints]]. [[BatchCodec.decodeStringPairs]] reads both columns
 * and is never called on a narrowed batch. A whole-row stack is one [[Selection]] pass over both
 * columns. A key or value stack stays on the dense kernels below.
 *
 * Named erasure boundary. The physical slot chose the predicate, and lowering checked that
 * `mapValues` declares `Int => Int`.
 */
private[execution] object StringPairWalk:

  def encoded(partitions: Seq[Partition[?]], ordinals: Set[Int]): Columns =
    val parts = partitions.toVector
    val batches = (ordinals.contains(0), ordinals.contains(1)) match
      case (true, false) =>
        encodeParts(parts) { rows =>
          EncodedCache.get(rows) match
            case Some(full) => projectSingle(full, 0)
            case None => keysOnly(rows)
        }
      case (false, true) =>
        encodeParts(parts) { rows =>
          EncodedCache.get(rows) match
            case Some(full) => projectSingle(full, 1)
            case None => valuesOnly(rows)
        }
      case _ =>
        encodeParts(parts)(fullBatch)
    Columns.StringPairs(batches)

  private def encodeParts(
      parts: Vector[Partition[?]],
  )(encode: Iterable[?] => ColumnBatch): Vector[ColumnBatch] =
    val parallelism = PhysicalPlanner.parallelism
    if (parts.length > 1 && parallelism > 1) then
      MorselScheduler.map(parts, parallelism)((_, partition) => encode(rowsOf(partition)))
    else parts.map(partition => encode(rowsOf(partition)))

  private def fullBatch(rows: Iterable[?]): ColumnBatch =
    EncodedCache.get(rows) match
      case Some(cached) =>
        // Wrap the cached column buffers in a fresh ColumnBatch so ColumnMetrics.batch() stays
        // consistent with wrapped primitive pair sources.
        new ColumnBatch(cached.schema, cached.columns, cached.length)
      case None =>
        val batch = BatchCodec.stringIntPairs(stringPairs(rows))
        EncodedCache.put(rows, batch)
        batch

  private def projectSingle(batch: ColumnBatch, ordinal: Int): ColumnBatch =
    (batch.schema.lift(ordinal), batch.columns.lift(ordinal)) match
      case (Some(tpe), Some(col)) => new ColumnBatch(Vector(tpe), Vector(col), batch.length)
      case _ =>
        throw new IllegalStateException(
          s"column $ordinal outside batch width ${batch.columns.size}",
        )

  /**
   * Weak-identity-keyed, soft-valued cache for immutable `Partition.data` iterables. Entries are
   * reclaimed automatically when the source partition is GC'd or under memory pressure. Mutable
   * iterables are never cached.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Equals",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Var",
    ),
  )
  private object EncodedCache:
    private val queue = new ReferenceQueue[AnyRef]()
    private val table = new ConcurrentHashMap[Key, SoftReference[ColumnBatch]]()

    private final class Key(ref: AnyRef, q: ReferenceQueue[AnyRef])
        extends WeakReference[AnyRef](ref, q):
      val identityHash: Int = System.identityHashCode(ref)
      override def hashCode(): Int = identityHash
      override def equals(other: Any): Boolean =
        if (this eq other.asInstanceOf[AnyRef]) then true
        else
          other match
            case that: Key =>
              val a = this.get()
              (a ne null) && (a eq that.get())
            case _ => false

    private def cacheable(rows: Iterable[?]): Boolean =
      rows.isInstanceOf[scala.collection.immutable.Iterable[?]] && rows.nonEmpty

    private def expunge(): Unit =
      var ref = queue.poll()
      while (ref ne null) do
        val _ = table.remove(ref)
        ref = queue.poll()

    def get(rows: Iterable[?]): Option[ColumnBatch] =
      if (!cacheable(rows)) then None
      else
        val ref = table.get(new Key(rows.asInstanceOf[AnyRef], null))
        if (ref eq null) then None
        else Option(ref.get())

    def put(rows: Iterable[?], batch: ColumnBatch): Unit =
      if (cacheable(rows)) then
        expunge()
        val _ = table.put(new Key(rows.asInstanceOf[AnyRef], queue), new SoftReference(batch))

  /** A live null int cannot be reduced. The row path runs instead. Group keeps that null. */
  def refuseNullValues(batches: Vector[ColumnBatch]): Unit =
    if (!ColumnPipeline.valuesFullyPresent(batches)) then
      throw new ColumnarFallback("string pair value is null")

  /** Same decline as [[refuseNullValues]], on `rows(0 until count)` only. */
  def refuseSelectedNullValues(selected: Vector[Selected]): Unit =
    if (!ColumnPipeline.valuesFullyPresent(selected)) then
      throw new ColumnarFallback("string pair value is null")

  def batches(columns: Columns): Vector[ColumnBatch] = columns match
    case Columns.StringPairs(parts) => parts
    case _ =>
      throw new IllegalStateException("columnar op expected string pairs")

  def wrapColumn(kind: PhysicalOp.Kind, columns: Vector[ColumnBatch], ordinal: Int): Columns =
    kind match
      case PhysicalOp.Kind.LongPairs => Columns.Longs(columns)
      case PhysicalOp.Kind.Pairs => Columns.Ints(columns)
      case PhysicalOp.Kind.StringPairs if ordinal == 0 => Columns.Strings(columns)
      case PhysicalOp.Kind.StringPairs =>
        // A kept null int is not an Int32 column. Decline before decode throws.
        if (!ColumnPipeline.intsFullyPresent(columns)) then
          throw new ColumnarFallback("string pair value is null")
        Columns.Ints(columns)
      case _ =>
        throw new IllegalStateException("columnar projection expected a pair")

  /**
   * One `(String, Int)` project. The child kind selected this cell. Each batch owns its
   * dictionary.
   */
  def project(parts: Vector[ColumnBatch], mapper: Any): Columns =
    val adapted = StringPairProject.adapt(mapper)
    Columns.StringPairs(
      RunNarrow.onEachMorsel(parts) { morsel =>
        StringPairProject.project(morsel.batch, morsel.start, morsel.length, adapted)
      },
    )

  def mapValues(columns: Columns, mapper: Any): Columns =
    val fn = intMapper(mapper)
    Columns.StringPairs(
      RunNarrow.onEachMorsel(batches(columns)) { morsel =>
        ColumnKernel.projectInt32(
          morsel.batch,
          1,
          morsel.start,
          morsel.length,
          value => fn(value),
        )
      },
    )

  def filter(
      op: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    op match
      case PhysicalOp.Filter(child, slot, predicate) =>
        PredicatePlan.compile(op) match
          case Some(compiled) if compiled.atoms.exists(isStringRow) =>
            selectRows(op, compiled, selectedPartition, preserveAbsence, ordinals)
          case _ =>
            val input = RunColumns.interpretAt(
              child,
              selectedPartition,
              preserveAbsence,
              ordinals,
            )
            FilterChain.refuseNullSortKey(child, input)
            val filtered = RunNarrow.onEachMorsel(batches(input)) { morsel =>
              applyFilter(slot, predicate, morsel.batch, morsel.start, morsel.length)
            }
            Columns.StringPairs(filtered)
      case _ =>
        throw new IllegalStateException("string pair filter expected a key or a value")

  /** One pass over the source under a stack that contains a whole-row atom. */
  private def selectRows(
      op: PhysicalOp,
      compiled: PredicatePlan.Compiled,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    val steps = PredicatePlan
      .selectionSteps(PredicatePlan.encoded(compiled, ordinals))
      .getOrElse(missingRows)
    val child = PredicatePlan.childOf(op)
    val input = RunColumns.interpretAt(
      child,
      selectedPartition,
      preserveAbsence,
      ordinals,
    )
    // The selected path refuses in [[FilterChain]]. This is the interpret path.
    FilterChain.refuseNullSortKey(child, input)
    val filtered = RunNarrow.onEachMorsel(batches(input)) { morsel =>
      Selection(morsel.batch, morsel.start, morsel.length, steps)
    }
    Columns.StringPairs(filtered)

  private def isStringRow(atom: PredicatePlan.Atom): Boolean = atom match
    case PredicatePlan.Atom.StringRow(_) => true
    case PredicatePlan.Atom.Int32(_, _) | PredicatePlan.Atom.Int64(_, _) |
        PredicatePlan.Atom.Float64(_, _) | PredicatePlan.Atom.Float32(_, _) |
        PredicatePlan.Atom.Bool(_, _) | PredicatePlan.Atom.Utf8(_, _) |
        PredicatePlan.Atom.Utf8Literals(_, _) | PredicatePlan.Atom.PairRow(_) |
        PredicatePlan.Atom.TripleRow(_) | PredicatePlan.Atom.LongPairRow(_) |
        PredicatePlan.Atom.LongPairKey(_) | PredicatePlan.Atom.LongPairValue(_, _) |
        PredicatePlan.Atom.PairKey(_) | PredicatePlan.Atom.PairValue(_, _) =>
      false

  private def missingRows: Nothing =
    throw new IllegalStateException("string pair row filter lost its selection")

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Var",
    ),
  )
  private def keysOnly(rows: Iterable[?]): ColumnBatch =
    val count = rows.size
    val texts = new Array[String](count)
    val iterator = PairRow.iterator(rows)
    var row = 0
    while (row < count) {
      texts(row) = PairRow.read(iterator.next())._1.asInstanceOf[String]
      row += 1
    }
    BatchCodec.strings(ArraySeq.unsafeWrapArray(texts))

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def valuesOnly(rows: Iterable[?]): ColumnBatch =
    // A null int stays a clear bit. [[BatchCodec.ints]] would store it as zero. The projection
    /* declines later if that bit is still live. [[BatchCodec.stringIntValues]] requires a
     * `Tuple2`. */
    BatchCodec.stringIntValues(rows.asInstanceOf[Iterable[(String, Int)]])

  private def rowsOf(partition: Partition[?]): Iterable[?] =
    // The encoder requires a `Tuple2` and reads the value with productElement, so a null int is
    // not unboxed here.
    partition.data

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def stringPairs(rows: Iterable[?]): Iterable[(String, Int)] =
    rows.asInstanceOf[Iterable[(String, Int)]]

  /**
   * The value column of a filter batch. A narrowed batch carries only the value, so it is the
   * first column; a full batch keeps the key at 0. A narrowed key batch is a planner bug, and the
   * type check turns it into a failure instead of filtering the string column as ints.
   */
  private def valueOrdinal(batch: ColumnBatch): Int =
    if batch.columns.length == 1 then
      batch.columns.headOption match
        case Some(_: Int32Column) => 0
        case _ =>
          throw new IllegalStateException("string pair value filter expected an int column")
    else 1

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def intMapper(mapper: Any): Int => Int =
    // Lowering checked `Int => Int` through `returnsUnboxedInt`, which witnesses Kind.Ints.
    mapper.asInstanceOf[Int => Int]

  private def applyFilter(
      slot: PhysicalOp.Slot,
      predicate: Any,
      batch: ColumnBatch,
      start: Int,
      length: Int,
  ): ColumnBatch =
    slot match
      case PhysicalOp.Slot.Key =>
        val keep = stringPredicate(predicate)
        ColumnKernel.filterUtf8(batch, 0, start, length, value => keep(value))
      case PhysicalOp.Slot.Value =>
        val keep = intPredicate(predicate)
        val ordinal = valueOrdinal(batch)
        ColumnKernel.filterInt32(batch, ordinal, start, length, value => keep(value))
      case _ =>
        throw new IllegalStateException("string pair filter expected a key or a value")

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def stringPredicate(predicate: Any): String => Boolean =
    // The key slot chose this function. A null key is passed through.
    predicate.asInstanceOf[String => Boolean]

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def intPredicate(predicate: Any): Int => Boolean =
    // The value slot chose this function.
    predicate.asInstanceOf[Int => Boolean]
