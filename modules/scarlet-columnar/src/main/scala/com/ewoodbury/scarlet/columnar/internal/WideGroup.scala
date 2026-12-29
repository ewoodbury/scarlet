package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays
import java.util.concurrent.atomic.AtomicInteger

import scala.reflect.ClassTag

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{GroupShape, Measure, WideAggregate}

import DistinctKernel.LongSet

/**
 * Groups one int, long, string, date, timestamp, time, binary, or uuid key. A numeric measure
 * emits count, sum, min, and max. A string measure emits count, min, and max, and has no sum.
 * `textMin` appends one more string min. Binary orders and hashes as unsigned bytes; uuid hashes
 * both halves.
 *
 * One pass over each batch. A null key folds into one null group for every key kind. A null
 * measure increments count and does not change sum, min, or max. A key whose measures are all null
 * still emits a row, with those aggregate columns null. Int sums widen to long. Long sums wrap.
 * Float and double sums are doubles. This does not build a list of values and it does not call
 * `groupByKey`. Output order is not a contract. Empty input emits no rows. `distinct` appends an
 * exact distinct count and does not change the aggregates already emitted.
 */
private[scarlet] object WideGroup:

  private val aggregateCalls = new AtomicInteger

  private val emits = new AtomicInteger

  /** [[aggregate]] entries since the last [[resetAggregateCallsForTest]]. */
  private[scarlet] final def aggregateCallsForTest: Int = aggregateCalls.get

  /** Clears [[aggregateCallsForTest]]. */
  private[scarlet] final def resetAggregateCallsForTest(): Unit =
    aggregateCalls.set(0)

  /**
   * [[WideGroup.Keys.emit]] entries since the last [[resetEmitsForTest]]. Every group fold —
   * [[aggregate]], the fused scan pass, and the typed count bridge — emits its merged groups
   * exactly once, so this counts group entries on every route.
   */
  private[scarlet] final def emitCallsForTest: Int = emits.get

  /** Clears [[emitCallsForTest]]. */
  private[scarlet] final def resetEmitsForTest(): Unit =
    emits.set(0)

  def aggregate(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      key: Int,
      measure: Int,
      key2: Option[Int] = None,
      distinct: Option[Int] = None,
      textMin: Option[Int] = None,
  ): (Vector[ColumnField], ColumnBatch) =
    val _ = aggregateCalls.incrementAndGet()
    val stringMeasure = textKey(fields, measure)
    val temporalMeasure = dateOrTimestamp(fields, measure)
    refuseSecond(fields, measure, stringMeasure, textMin)
    val out = WideAggregate.output(fields, key, measure, key2, None, textMin).getOrElse {
      throw new IllegalArgumentException(
        s"columns $key, $key2, and $measure of ${fields.map(_.kind)} do not group",
      )
    }
    val picks =
      if stringMeasure then Vector((0, 2), (0, 3)) ++ textMin.map(_ => (1, 2))
      else if temporalMeasure then Vector((0, 2), (0, 3))
      else Vector.empty[(Int, Int)]
    val measureKind = fieldKind(fields, measure)
    // Binary and uuid measures emit count only: the classic bundle is the keys and the group row
    // count, with an optional distinct count appended.
    val counted =
      if (measureKind == ColumnKind.Binary || measureKind == ColumnKind.Uuid) then
        (out, WideGroupList.aggregate(batches, fields, key +: key2.toVector, Vector.empty)._2)
      else
        (
          out,
          table(batches, fields, key +: key2.toVector, Vector(measure) ++ textMin, false, picks),
        )
    distinct.fold(counted) { ordinal =>
      val full =
        WideAggregate.output(fields, key, measure, key2, Some(ordinal), textMin).getOrElse {
          throw new IllegalArgumentException(
            s"column $ordinal of ${fields.map(_.kind)} is not a distinct count",
          )
        }
      (full, WideDistinct.attach(counted._2, batches, fields, key, key2, ordinal))
    }

  private def textKey(fields: Vector[ColumnField], ordinal: Int): Boolean =
    fields.lift(ordinal).exists(_.kind == ColumnKind.Utf8)

  private def wideKey(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Utf8 | ColumnKind.Binary | ColumnKind.Uuid => true
    case _ => false

  private def dateOrTimestamp(fields: Vector[ColumnField], ordinal: Int): Boolean =
    fields.lift(ordinal).exists { field =>
      field.kind == ColumnKind.Date || field.kind == ColumnKind.Timestamp ||
      field.kind == ColumnKind.Time
    }

  private def refuseSecond(
      fields: Vector[ColumnField],
      measure: Int,
      stringMeasure: Boolean,
      textMin: Option[Int],
  ): Unit =
    textMin.foreach { ordinal =>
      if (!stringMeasure) then
        throw new IllegalArgumentException("a second string min needs a string measure")
      if (ordinal == measure) then
        throw new IllegalArgumentException("a second string min needs another column")
      if (!textKey(fields, ordinal)) then
        throw new IllegalArgumentException("a second string min needs a string column")
    }

  /** One or two keys on their table: the columns [[laid]] writes for `columns`, after the keys. */
  private def table(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      columns: Vector[Int],
      present: Boolean,
      picks: Vector[(Int, Int)],
      countOnly: Boolean = false,
  ): ColumnBatch =
    val kinds = columns.map(fieldKind(fields, _))
    val sides = sidesFor(kinds, present, picks, countOnly)
    val many = keys.exists(at => wideKey(fieldKind(fields, at)))
    keys match
      case Vector(at) if !many =>
        val table = keysFor(kinds, fieldKind(fields, at), present)
        table.keepRequestedSums(picks, countOnly)
        table.absorb(batches, at, columns)
        table.emit(picks)
      case Vector(at, other) if !many =>
        WideGroupPair.listed(batches, fields, at, other, columns, sides, picks)
      case _ => WideGroupText.listed(batches, fields, keys, columns, sides, picks)

  private def numericKeyKind(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp |
        ColumnKind.Time =>
      true
    case _ => false

  /** One numeric key, one measure, and a numeric distinct count in a single slot pass. */
  private def tableWithDistinct(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      keyOrdinal: Int,
      columns: Vector[Int],
      present: Boolean,
      picks: Vector[(Int, Int)],
      distinctOrdinal: Int,
  ): ColumnBatch =
    val kinds = columns.map(fieldKind(fields, _))
    val minOnly = picks.size == 1 && picks.headOption.exists((_, at) => at == 2)
    val table = keysFor(kinds, fieldKind(fields, keyOrdinal), present, minOnly)
    table.absorbWithDistinct(
      batches,
      keyOrdinal,
      columns,
      distinctOrdinal,
      fieldKind(fields, distinctOrdinal),
    )
    table.emit(picks)

  private def sidesFor(
      kinds: Vector[ColumnKind],
      present: Boolean,
      picks: Vector[(Int, Int)],
      countOnly: Boolean = false,
  ): Vector[Measures] =
    kinds.zipWithIndex.map { (kind, index) =>
      val side = new Measures(kind, present)
      applyWants(side, index, picks)
      if (countOnly) then side.onlyCount()
      side
    }

  /** Keeps only what `picks` names for side `index`: slots 1 sum, 2 min, 3 max, 4 present. */
  private def applyWants(
      side: Measures,
      index: Int,
      picks: Vector[(Int, Int)],
  ): Unit =
    if (picks.nonEmpty) then
      val has = (at: Int) => picks.exists((sideIndex, slot) => sideIndex == index && slot == at)
      side.restrict(has(1), has(2), has(3))
      if (!has(4)) then side.skipPresent()

  private def keysFor(
      kinds: Vector[ColumnKind],
      keyKind: ColumnKind,
      present: Boolean,
      minOnly: Boolean = false,
  ): Keys =
    new Keys(
      keyKind == ColumnKind.Int32 || keyKind == ColumnKind.Date,
      kinds,
      present,
      temporalKey(keyKind),
      minOnly = minOnly,
      keepNullKeys = true,
    )

  /**
   * A list of sums, mins, maxes, and present counts of int, long, or decimal columns, on the same
   * table as the one-measure kernel: one accumulator per measure column. With no key the list is
   * one group without the table. A decimal sum keeps the source scale, skips nulls, and refuses a
   * 19th digit. None for a decimal key, a distinct beside a decimal measure, or any other list.
   */
  def listed(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Option[(Vector[ColumnField], ColumnBatch)] =
    val (body, distinct) = measures.lastOption match
      case Some(Measure.Distinct(at)) => (measures.dropRight(1), Some(at))
      case _ => (measures, None)
    val columns = body.map(_.source).distinct
    val kindAt = (ordinal: Int) => fields.lift(ordinal).map(_.kind)
    val picks = body.map {
      case Measure.Sum(at) => Some((columns.indexOf(at), 1))
      case Measure.Min(at) => Some((columns.indexOf(at), 2))
      case Measure.Max(at) => Some((columns.indexOf(at), 3))
      case Measure.Present(at) => Some((columns.indexOf(at), 4))
      case Measure.Distinct(_) => None
    }
    def groups(ordinal: Int) =
      kindAt(ordinal).exists {
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Date |
            ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
          true
        case _ => false
      }
    val countedKinds =
      (if columns.isEmpty then keys.take(1) else columns).map(fieldKind(fields, _))
    val simpleCount =
      !countedKinds.exists(kind => kind == ColumnKind.Binary || kind == ColumnKind.Uuid)
    val decimalBody = columns.exists { at =>
      kindAt(at).exists {
        case ColumnKind.Decimal(_, _) => true
        case _ => false
      }
    }
    val keyed =
      if keys.isEmpty then Option.when(distinct.isEmpty)(keys)
      else
        val ok = keys.distinct.size == keys.size && keys.forall(groups) && simpleCount &&
          (distinct.isEmpty || keys.size <= 2 && !decimalBody)
        Option.when(ok)(keys)
    for
      key <- keyed
      if (columns.nonEmpty ||
        keys.size >= 2 && body.isEmpty && distinct.isEmpty ||
        keys.size == 1 && body.isEmpty && distinct.isEmpty &&
        keys.headOption.flatMap(kindAt).exists {
          case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp |
              ColumnKind.Time =>
            true
          case _ => false
        }) &&
        picks.forall(_.isDefined) && columns.forall { at =>
          kindAt(at).exists {
            case ColumnKind.Utf8 => !body.contains(Measure.Sum(at))
            case ColumnKind.Decimal(_, _) => true
            case other =>
              other == ColumnKind.Int32 || other == ColumnKind.Int64 ||
              other == ColumnKind.Float32 || other == ColumnKind.Float64
          }
        }
      out <- GroupShape.output(fields, keys, measures)
    yield
      // a count-only list counts on its first key column, then keeps the keys and the count
      val counted = if columns.isEmpty then keys.take(1) else columns
      val (kinds, present) =
        (counted.map(fieldKind(fields, _)), body.exists(_.isInstanceOf[Measure.Present]))
      val chosen = picks.flatten
      key.headOption match
        case None =>
          val sides = sidesFor(kinds, present, chosen)
          batches.foreach(b =>
            sides.lazyZip(columns).foreach((side, col) => side.takeZero(b, col)),
          )
          (out, laid(Vector.empty, sides, Array(0), chosen))
        case Some(at) =>
          val second = key.lift(1)
          val combined = distinct.exists { ordinal =>
            key.size == 1 && columns.size == 1 && body.size == 1 && picks.size == 1 &&
            numericKeyKind(fieldKind(fields, at)) &&
            numericKeyKind(fieldKind(fields, ordinal))
          }
          val full =
            if combined then
              tableWithDistinct(
                batches,
                fields,
                at,
                counted,
                present,
                chosen,
                distinct.getOrElse(-1),
              )
            else
              table(
                batches,
                fields,
                key,
                counted,
                present,
                chosen,
                countOnly = columns.isEmpty,
              )
          val grouped =
            if columns.nonEmpty then full
            else
              val kept = full.columns.toVector.take(key.size + 1)
              new ColumnBatch(kept.map(_.logicalType), kept, full.length)
          val attached =
            if combined then grouped
            else
              distinct.fold(grouped)(WideDistinct.attach(grouped, batches, fields, at, second, _))
          (out, attached)

  /** The accumulators [[listed]] fills for a key of text, when every measure reads a column. */
  private[columnar] def open(
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Option[OpenGroup.Plan] =
    // No batch, so this only tells whether [[listed]] takes the shape, and its output fields.
    listed(Vector.empty, fields, keys, measures).filter(_ => measures.nonEmpty).map { (out, _) =>
      val columns = measures.map(_.source).distinct
      val picks = measures.map(measure => (columns.indexOf(measure.source), slotOf(measure)))
      val kinds = columns.map(fieldKind(fields, _))
      OpenGroup.Plan(out, columns, sidesFor(kinds, picks.exists(_._2 == 4), picks), picks)
    }

  private def slotOf(measure: Measure): Int = measure match
    case Measure.Sum(_) => 1
    case Measure.Min(_) => 2
    case Measure.Max(_) => 3
    case Measure.Present(_) | Measure.Distinct(_) => 4

  /**
   * Key columns, count, then every measure column, or with `picks` the column each pick names: an
   * accumulator and 1 sum, 2 min, 3 max, or 4 present.
   */
  private[columnar] def laid(
      keys: Vector[Column],
      sides: Vector[Measures],
      slots: Array[Int],
      picks: Vector[(Int, Int)],
  ): ColumnBatch =
    val built = sides.map(_.columns(slots).toArray).toArray
    val out = keys ++ (if picks.isEmpty then built(0).toVector
                       else built(0)(0) +: picks.map((side, at) => built(side)(at)))
    new ColumnBatch(out.map(_.logicalType), out, slots.length)

  /** [[laid]] when live slots are `0` until `rows`, so each column is a prefix copy. */
  private[columnar] def laidPrefix(
      keys: Vector[Column],
      sides: Vector[Measures],
      rows: Int,
      picks: Vector[(Int, Int)],
  ): ColumnBatch =
    val built = sides.map(_.columnsPrefix(rows).toArray).toArray
    val out = keys ++ (if picks.isEmpty then built(0).toVector
                       else built(0)(0) +: picks.map((side, at) => built(side)(at)))
    new ColumnBatch(out.map(_.logicalType), out, rows)

  private def temporalKey(kind: ColumnKind): Option[ColumnKind] = kind match
    case ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time => Some(kind)
    case _ => None

  /** The live slots of a key table whose `used` flags cover its capacity, in slot order. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private[columnar] def liveSlots(used: Array[Boolean], live: Int): Array[Int] =
    val slots = new Array[Int](live)
    var cursor = 0
    var index = 0
    while (index < used.length) {
      if (used(index)) then
        slots(cursor) = index
        cursor += 1
      index += 1
    }
    slots

  /**
   * One key lookup per row for every measure side. A string key resolves its dictionary to slots
   * before this feed. With more than one side, the slots of a batch are found once and a grow
   * remaps those already found; int and long tables look up per side, which measured faster.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private[columnar] final class RowSlots(sides: Vector[Measures]):
    private var slots = Array.emptyIntArray
    private var filled = 0

    inline def feed(batch: ColumnBatch, ordinals: Vector[Int])(inline slotAt: Int => Int): Unit =
      (sides, ordinals) match
        case (Vector(singleSide), Vector(singleOrdinal)) =>
          singleSide.take(batch, singleOrdinal)(slotAt)
        case _ =>
          if (slots.length < batch.length) then slots = new Array[Int](batch.length)
          filled = 0
          while (filled < batch.length) {
            val slot = slotAt(filled)
            slots(filled) = slot
            filled += 1
          }
          filled = 0
          val found = slots
          val tally = new SlotTally(found, batch.length, sides.headOption.fold(0)(_.capacity))
          sides
            .lazyZip(ordinals)
            .foreach((side, ordinal) => side.takeFound(batch, ordinal, found, tally))

    /** Moves this batch's slots found so far, then every side, into the grown key table. */
    def reindex(mapping: Array[Int], oldCap: Int, next: Int): Unit =
      var row = 0
      while (row < filled) {
        if (slots(row) >= 0) then slots(row) = mapping(slots(row))
        row += 1
      }
      sides.foreach(_.reindex(mapping, oldCap, next))

  /**
   * One int or long key with its measures. A stride-64 sample picks a direct window when the span
   * is under `rows + 64` and 2^21; otherwise the probing table is pre-sized from the sample.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private[scarlet] final class Keys(
      intKey: Boolean,
      measureKinds: Vector[ColumnKind],
      keepPresent: Boolean,
      temporalKey: Option[ColumnKind] = None,
      minOnly: Boolean = false,
      keepNullKeys: Boolean = true,
  ) extends NarrowPipeline.RowSink:
    def this(intKey: Boolean, measureKind: ColumnKind) =
      this(intKey, Vector(measureKind), false, None, minOnly = false, keepNullKeys = true)

    /** The null group's slot, or -1 when this table drops null keys (the codes-as-keys fold). */
    private def nullSlotOrDrop(): Int = if (keepNullKeys) then nullSlotOf() else -1
    private val sides = measureKinds.map(new Measures(_, keepPresent, minOnly))

    /** Keeps only the aggregates `picks` names, per side. */
    private[WideGroup] def keepRequestedSums(
        picks: Vector[(Int, Int)],
        countOnly: Boolean = false,
    ): Unit =
      sides.zipWithIndex.foreach { (side, index) =>
        applyWants(side, index, picks)
        if (countOnly) then side.onlyCount()
      }
    private val measures = sides.headOption.getOrElse(
      throw new IllegalArgumentException("Keys requires at least one measure"),
    )
    private var cap = 16
    private var mask = 15
    private var limit = 11
    private var keys = new Array[Long](cap)
    private var used = new Array[Boolean](cap)
    private var nullSlot = -1
    private var size = 0
    private var dense = false
    private var base = 0L
    /* Low bits that all dense keys share, as the keys of one hash partition do. They take no
     * slots. */
    private var shared = 0
    private var lastKey = 0L
    private var lastSlot = -1
    private var grows = 0
    private var hasDistinct = false
    private var distinctSets = new Array[LongSet](0)
    private var distinctCounts = Array.emptyLongArray
    private var contiguous = false

    /** Each batch, one measure column after another; `ordinals(i)` feeds accumulator `i`. */
    def absorb(batches: Seq[ColumnBatch], key: Int, ordinals: Vector[Int]): Unit =
      window(batches.map(batch => (columnAt(batch, key), 0, batch.length)))
      var slots = Array.emptyIntArray
      batches.foreach { batch =>
        val rows = batch.length
        if slots.length < rows then slots = new Array[Int](rows)
        val found = slots
        val before = grows
        find(columnAt(batch, key), found, rows)
        // A grow moved the slots found before it. Every key is in the table now, so none grows.
        if grows != before then find(columnAt(batch, key), found, rows)
        val tally = new SlotTally(found, rows, cap)
        sides
          .lazyZip(ordinals)
          .foreach((side, ordinal) => side.takeFound(batch, ordinal, found, tally))
      }

    /** The slot of every row's key. One short loop per width compiles early in a first run. */
    private def find(column: Column, slots: Array[Int], rows: Int): Unit =
      val present =
        if Validity.livePresent(column.validity, rows) then Array.emptyLongArray
        else column.validity.words
      column match
        case c: Int32Column => findInts(c.values, present, slots, rows)
        case c: DateColumn => findInts(c.values, present, slots, rows)
        case c: Int64Column => findLongs(c.values, present, slots, rows)
        case c: TimestampColumn => findLongs(c.values, present, slots, rows)
        case c: TimeColumn => findLongs(c.values, present, slots, rows)
        case other => throw new IllegalStateException(s"key ${other.logicalType}")

    /**
     * [[slotOf]] for the first rows of a dense table, up to a key out of its range. It answers how
     * many. The slots are written without asking whether they are new, which is hard to predict.
     */
    private def denseInts(from: Array[Int], slots: Array[Int], rows: Int): Int =
      val held = keys
      val taken = used
      val low = base
      val bits = shared
      val slotCount = cap.toLong
      var fresh = 0
      var row = 0
      var inside = true
      while inside && row < rows do
        val key = from(row).toLong
        val offset = java.lang.Long.rotateRight(key - low, bits)
        if offset < 0L || offset >= slotCount then inside = false
        else
          val at = offset.toInt
          fresh += (if taken(at) then 0 else 1)
          taken(at) = true
          held(at) = key
          slots(row) = at
          row += 1
      size += fresh
      row

    private def denseLongs(from: Array[Long], slots: Array[Int], rows: Int): Int =
      val held = keys
      val taken = used
      val low = base
      val bits = shared
      val slotCount = cap.toLong
      var fresh = 0
      var row = 0
      var inside = true
      while inside && row < rows do
        val key = from(row)
        val offset = java.lang.Long.rotateRight(key - low, bits)
        if offset < 0L || offset >= slotCount then inside = false
        else
          val at = offset.toInt
          fresh += (if taken(at) then 0 else 1)
          taken(at) = true
          held(at) = key
          slots(row) = at
          row += 1
      size += fresh
      row

    /** An empty `present` means that no key is null. */
    private def findInts(
        keys: Array[Int],
        present: Array[Long],
        slots: Array[Int],
        rows: Int,
    ): Unit =
      var row = if dense && present.length == 0 then denseInts(keys, slots, rows) else 0
      while row < rows do
        slots(row) =
          if present.length == 0 || Validity.isSet(present, row) then slotOf(keys(row).toLong)
          else nullSlotOrDrop()
        row += 1

    private def findLongs(
        keys: Array[Long],
        present: Array[Long],
        slots: Array[Int],
        rows: Int,
    ): Unit =
      var row = if dense && present.length == 0 then denseLongs(keys, slots, rows) else 0
      while row < rows do
        slots(row) =
          if present.length == 0 || Validity.isSet(present, row) then slotOf(keys(row))
          else nullSlotOrDrop()
        row += 1

    /**
     * One numeric measure and a numeric distinct count in one slot pass. A null distinct value is
     * not added, and every group keeps its exact distinct count. Null keys fold into the null
     * slot; the sorted-runs path only runs when no batch carries a null key.
     */
    def absorbWithDistinct(
        batches: Seq[ColumnBatch],
        key: Int,
        ordinals: Vector[Int],
        distinct: Int,
        distinctKind: ColumnKind,
    ): Unit =
      hasDistinct = true
      val distinctInt = distinctKind == ColumnKind.Int32 || distinctKind == ColumnKind.Date
      val ordinal = ordinals.headOption.getOrElse(
        throw new IllegalArgumentException("a distinct table needs one measure"),
      )
      val sorted =
        minOnly && !intKey && !distinctInt &&
          batches.forall(batch =>
            Validity.livePresent(columnAt(batch, key).validity, batch.length),
          ) &&
          batches.headOption.exists(batch => longMeasure(columnAt(batch, ordinal))) &&
          absorbSortedLongMin(batches, key, ordinal, distinct)
      if !sorted then
        window(batches.map(batch => (columnAt(batch, key), 0, batch.length)))
        distinctSets = new Array[LongSet](cap)
        batches.foreach { batch =>
          val keyWords = columnAt(batch, key).validity.words
          val distinctColumn = columnAt(batch, distinct)
          val distinctWords = distinctColumn.validity.words
          if intKey then
            val keyValues = intColumn(batch, key).values
            if distinctInt then
              val values = distinctInts(distinctColumn, distinct)
              pass(batch, ordinal, keyWords, distinctWords)(r => keyValues(r).toLong)(r =>
                values(r).toLong,
              )
            else
              val values = distinctLongs(distinctColumn, distinct)
              pass(batch, ordinal, keyWords, distinctWords)(r => keyValues(r).toLong)(
                values(_),
              )
          else
            val keyValues = longColumn(batch, key).values
            if distinctInt then
              val values = distinctInts(distinctColumn, distinct)
              pass(batch, ordinal, keyWords, distinctWords)(keyValues(_))(r => values(r).toLong)
            else
              val values = distinctLongs(distinctColumn, distinct)
              if longMeasure(columnAt(batch, ordinal)) then
                absorbLongDistinct(
                  batch,
                  ordinal,
                  keyValues,
                  keyWords,
                  values,
                  distinctWords,
                )
              else pass(batch, ordinal, keyWords, distinctWords)(keyValues(_))(values(_))
        }

    /** Number of non-null key runs when keys never decrease, or -1 when they do. */
    private def sortedRuns(batches: Seq[ColumnBatch], key: Int): Int =
      var last = 0L
      var have = false
      var runs = 0
      var sorted = true
      val iterator = batches.iterator
      while iterator.hasNext && sorted do
        val batch = iterator.next()
        val column = longColumn(batch, key)
        val values = column.values
        val words = column.validity.words
        val rows = batch.length
        val all = Validity.livePresent(column.validity, rows)
        var row = 0
        while row < rows && sorted do
          if all || Validity.isSet(words, row) then
            val value = values(row)
            if !have then
              have = true
              last = value
              runs += 1
            else if value < last then sorted = false
            else if value != last then
              last = value
              runs += 1
          row += 1
      if sorted then runs else -1

    /**
     * Min-only long key, measure, and distinct count when keys never decrease: each group is one
     * run, so slots append in order and a generation-stamped small set counts each run's distinct
     * values.
     */
    private def absorbSortedLongMin(
        batches: Seq[ColumnBatch],
        key: Int,
        ordinal: Int,
        distinct: Int,
    ): Boolean =
      val runs = sortedRuns(batches, key)
      if runs < 0 then false
      else
        val next = ColumnHash.nextPowerOfTwo(math.max(16, runs))
        sides.foreach(_.resizeTo(next))
        cap = next
        keys = new Array[Long](next)
        used = new Array[Boolean](next)
        nullSlot = -1
        distinctCounts = new Array[Long](next)
        contiguous = true
        var setKeys = new Array[Long](8)
        var setStamps = new Array[Int](8)
        var setMask = 7
        var setThreshold = 4
        var setSize = 0
        var setHasZero = false
        var lastDistinct = 0L
        var stamp = 0
        var slot = -1
        var activeKey = 0L
        var active = false
        var runCount = 0L
        var runSeen = false
        var runMin = 0L
        batches.foreach { batch =>
          val keyColumn = longColumn(batch, key)
          val keyValues = keyColumn.values
          val keyWords = keyColumn.validity.words
          val distinctColumn = columnAt(batch, distinct)
          val distinctValues = distinctLongs(distinctColumn, distinct)
          val distinctWords = distinctColumn.validity.words
          val measured = longColumn(batch, ordinal)
          val measureValues = measured.values
          val measureWords = measured.validity.words
          val rows = batch.length
          val keyAll = Validity.livePresent(keyColumn.validity, rows)
          val distinctAll = Validity.livePresent(distinctColumn.validity, rows)
          val measureAll = Validity.livePresent(measured.validity, rows)
          var row = 0
          while row < rows do
            if keyAll || Validity.isSet(keyWords, row) then
              val key = keyValues(row)
              if !active || key != activeKey then
                if active then
                  measures.addMin(slot, runCount, runMin, runSeen)
                  distinctCounts(slot) = setSize.toLong
                active = true
                activeKey = key
                slot += 1
                keys(slot) = key
                used(slot) = true
                size += 1
                runCount = 0L
                runSeen = false
                runMin = 0L
                if stamp == Int.MaxValue then
                  java.util.Arrays.fill(setStamps, 0)
                  stamp = 1
                else stamp += 1
                setSize = 0
                setHasZero = false
                lastDistinct = 0L
              runCount += 1L
              if measureAll || Validity.isSet(measureWords, row) then
                val value = measureValues(row)
                if !runSeen then
                  runSeen = true
                  runMin = value
                else if value < runMin then runMin = value
              if distinctAll || Validity.isSet(distinctWords, row) then
                val value = distinctValues(row)
                if value == 0L then
                  if !setHasZero then
                    setHasZero = true
                    setSize += 1
                else if value != lastDistinct then
                  var mask = setMask
                  var at = ColumnHash.mixLong(value) & mask
                  while setStamps(at) == stamp && setKeys(at) != value do at = (at + 1) & mask
                  if setStamps(at) != stamp then
                    if setSize >= setThreshold then
                      val oldKeys = setKeys
                      val oldStamps = setStamps
                      val width = oldKeys.length * 2
                      setKeys = new Array[Long](width)
                      setStamps = new Array[Int](width)
                      setMask = width - 1
                      setThreshold = width / 2
                      mask = setMask
                      var old = 0
                      while old < oldKeys.length do
                        if oldStamps(old) == stamp then
                          val held = oldKeys(old)
                          var grown = ColumnHash.mixLong(held) & mask
                          while setStamps(grown) == stamp do grown = (grown + 1) & mask
                          setStamps(grown) = stamp
                          setKeys(grown) = held
                        old += 1
                      at = ColumnHash.mixLong(value) & mask
                      while setStamps(at) == stamp && setKeys(at) != value do at = (at + 1) & mask
                    setStamps(at) = stamp
                    setKeys(at) = value
                    setSize += 1
                  lastDistinct = value
            row += 1
        }
        if active then
          measures.addMin(slot, runCount, runMin, runSeen)
          distinctCounts(slot) = setSize.toLong
        true

    /**
     * Long key, long measure, long distinct. Same notes as [[pass]], without the batch closure.
     */
    private def absorbLongDistinct(
        batch: ColumnBatch,
        ordinal: Int,
        keyValues: Array[Long],
        keyWords: Array[Long],
        distinctValues: Array[Long],
        distinctWords: Array[Long],
    ): Unit =
      val measured = longColumn(batch, ordinal)
      val measureValues = measured.values
      val measureWords = measured.validity.words
      val rows = batch.length
      // The run-based branch assumes a present key on every row; null keys take the general path.
      if minOnly && Validity.livePresent(keyWords, rows) then
        var row = 0
        var activeKey = 0L
        var activeSlot = -1
        var runCount = 0L
        var runSeen = false
        var runMin = 0L
        var runSet = distinctSets(0)
        while row < rows do
          if Validity.isSet(keyWords, row) then
            val key = keyValues(row)
            if activeSlot < 0 || key != activeKey then
              if activeSlot >= 0 then measures.addMin(activeSlot, runCount, runMin, runSeen)
              activeKey = key
              activeSlot = slotOf(key)
              runCount = 0L
              runSeen = false
              runMin = 0L
              runSet = distinctSets(activeSlot)
            runCount += 1L
            if Validity.isSet(measureWords, row) then
              val value = measureValues(row)
              if !runSeen then
                runSeen = true
                runMin = value
              else if value < runMin then runMin = value
            if Validity.isSet(distinctWords, row) then
              if runSet == null then
                addDistinct(activeSlot, distinctValues(row))
                runSet = distinctSets(activeSlot)
              else
                val _ = runSet.add(distinctValues(row))
          row += 1
        if activeSlot >= 0 then measures.addMin(activeSlot, runCount, runMin, runSeen)
      else
        var row = 0
        while row < rows do
          val slot =
            if Validity.isSet(keyWords, row) then slotOf(keyValues(row)) else nullSlotOrDrop()
          if slot >= 0 then
            if Validity.isSet(distinctWords, row) then addDistinct(slot, distinctValues(row))
            measures.countLong(slot, measureValues(row), Validity.isSet(measureWords, row))
          row += 1

    private def longMeasure(column: Column): Boolean = column match
      case _: Int64Column | _: TimestampColumn | _: TimeColumn => true
      case _ => false

    private inline def pass(
        batch: ColumnBatch,
        ordinal: Int,
        keyWords: Array[Long],
        distinctWords: Array[Long],
    )(inline keyAt: Int => Long)(inline distinctAt: Int => Long): Unit =
      measures.rows(batch, ordinal) { row =>
        val slot = if Validity.isSet(keyWords, row) then slotOf(keyAt(row)) else nullSlotOrDrop()
        if Validity.isSet(distinctWords, row) then addDistinct(slot, distinctAt(row))
        slot
      }

    private def distinctInts(column: Column, ordinal: Int): Array[Int] = column match
      case found: Int32Column => found.values
      case found: DateColumn => found.values
      case other =>
        throw new IllegalStateException(
          s"column $ordinal is ${other.logicalType}, expected an int or date distinct",
        )

    private def distinctLongs(column: Column, ordinal: Int): Array[Long] = column match
      case found: Int64Column => found.values
      case found: TimestampColumn => found.values
      case found: TimeColumn => found.values
      case other =>
        throw new IllegalStateException(
          s"column $ordinal is ${other.logicalType}, expected a long distinct",
        )

    private def addDistinct(slot: Int, value: Long): Unit =
      var set = distinctSets(slot)
      if set == null then
        // Per-group distinct counts are small. A 32-slot table made one empty array per group.
        set = new LongSet(8)
        distinctSets(slot) = set
      val _ = set.add(value)

    /** Key, then the columns [[laid]] writes, then the distinct count when one is attached. */
    def emit(picks: Vector[(Int, Int)] = Vector.empty): ColumnBatch =
      val _ = emits.incrementAndGet()
      val rows = size
      val slots = if contiguous then Array.emptyIntArray else liveSlots(used, rows)
      val wide = if contiguous then java.util.Arrays.copyOf(keys, rows) else Picked.of(slots, keys)
      val narrow = if (intKey) then new Array[Int](rows) else Array.emptyIntArray
      var at = 0
      while (intKey && at < rows) {
        narrow(at) = wide(at).toInt
        at += 1
      }
      // The sorted-runs table is contiguous and never carries a null slot; the probing table
      // marks the null slot absent in the emitted key column.
      val presentKeys =
        if (contiguous || nullSlot < 0) then Validity.allValid(rows)
        else Validity.pack(rows, row => slots(row) != nullSlot)
      val keyColumn: Column = temporalKey match
        case Some(ColumnKind.Date) => DateColumn.of(narrow, presentKeys, rows)
        case Some(ColumnKind.Timestamp) => TimestampColumn.of(wide, presentKeys, rows)
        case Some(ColumnKind.Time) => TimeColumn.of(wide, presentKeys, rows)
        case _ if intKey => Int32Column.of(narrow, presentKeys, rows)
        case _ => Int64Column.of(wide, presentKeys, rows)
      val base =
        if contiguous then laidPrefix(Vector(keyColumn), sides, rows, picks)
        else laid(Vector(keyColumn), sides, slots, picks)
      if !hasDistinct then base
      else
        val counts =
          if distinctCounts.nonEmpty then java.util.Arrays.copyOf(distinctCounts, rows)
          else if contiguous then
            val out = new Array[Long](rows)
            var index = 0
            while (index < rows) {
              val set = distinctSets(index)
              out(index) = if set == null then 0L else set.count
              index += 1
            }
            out
          else
            val out = new Array[Long](rows)
            var index = 0
            while (index < rows) {
              val set = distinctSets(slots(index))
              out(index) = if set == null then 0L else set.count
              index += 1
            }
            out
        val distinctColumn = Int64Column.of(counts, Validity.allValid(rows), rows)
        new ColumnBatch(
          base.schema :+ distinctColumn.logicalType,
          base.columns :+ distinctColumn,
          rows,
        )

    /** A narrow-pass survivor: a null key folds into the null group; a null value only counts. */
    def add(key: Long, keyPresent: Boolean, value: Long, valuePresent: Boolean): Unit =
      val slot = if (keyPresent) then slotOf(key) else nullSlotOrDrop()
      if (slot >= 0) then
        measures.count(slot)
        if (valuePresent) then measures.noteBits(slot, value)

    def keyColumn(column: Column, from: Int, until: Int): Unit = window(Seq((column, from, until)))

    /** Folds `other`'s groups into this table. Int and long measures only. */
    def merge(other: Keys): Keys =
      require(sides.size == 1 && other.sides.size == 1, "only one-measure tables merge")
      var index = 0
      while (index < other.cap) {
        if (other.used(index)) then
          if (!keepNullKeys && index == other.nullSlot) then ()
          else
            val target =
              if (index == other.nullSlot) then nullSlotOf() else slotOf(other.keys(index))
            measures.merge(other.measures, index, target)
        index += 1
      }
      this
    private def window(spans: Seq[(Column, Int, Int)]): Unit =
      var low = Long.MaxValue
      var high = Long.MinValue
      var rows = 0
      var sampled = 0
      val sample = new LongSet(64)
      val iterator = spans.iterator
      while iterator.hasNext do
        val (column, from, until) = iterator.next()
        // Sample 64-row blocks so clustered keys see their duplicates.
        var block = from
        while block < until do
          val end = math.min(until, block + 64); var row = block
          while row < end do
            if column.isValid(row) then
              val value = column match
                case c: Int32Column => c.values(row).toLong
                case c: Int64Column => c.values(row)
                case c: DateColumn => c.values(row).toLong
                case c: TimestampColumn => c.values(row)
                case c: TimeColumn => c.values(row)
                case other => throw new IllegalStateException(s"key ${other.logicalType}")
              low = math.min(low, value); high = math.max(high, value)
              val _ = sample.add(value); sampled += 1
            row += 1
          block += 4096
        rows += until - from
      // A sampled span can miss an extreme the stride skipped, and one out-of-window key then
      // flips the whole table to probing. When the sample looks dense, rescan exactly once:
      // a sequential min/max pass is far cheaper than probing every later row.
      val exact =
        if (
            low <= high && high - low >= 0L &&
            high - low < math.min(rows.toLong + 64L, 1L << 21)
          )
        then KeySpan.of(spans, low)
        else KeySpan(low, high, 0L)
      val (exactLow, exactHigh) = (exact.low, exact.high)
      val span = exactHigh - exactLow
      val denseFit = exactLow <= exactHigh && span >= 0L &&
        span < math.min(rows.toLong + 64L, 1L << 21)
      val next =
        if denseFit then
          shared = exact.sharedBits
          val slots = span >>> shared
          math.max(16, Integer.highestOneBit((slots + slots / 4L + 16L).toInt) << 1)
        else if sampled > 0 && rows > 0 then
          val estimate = math.ceil(sample.count.toDouble * rows.toDouble / sampled.toDouble)
          val need = math.min(1L << 22, math.max(16L, (estimate * 10.0 / 7.0).toLong))
          math.max(cap, ColumnHash.nextPowerOfTwo(need.toInt))
        else cap
      if denseFit || next > cap then
        lastSlot = -1
        sides.foreach(_.reindex(Array.fill(cap)(-1), cap, next))
        cap = next
        mask = cap - 1
        limit = cap * 7 / 10
        keys = new Array[Long](cap)
        used = new Array[Boolean](cap)
        nullSlot = -1
        base = if denseFit then exactLow - ((cap - (span >>> shared)) / 2L << shared) else 0L
        dense = denseFit

    private def slotOf(key: Long): Int =
      if (lastSlot >= 0 && key == lastKey) then lastSlot
      else
        val found =
          // A key with other low bits is out of range too.
          val offset = java.lang.Long.rotateRight(key - base, shared)
          if (dense && (offset < 0L || offset >= cap)) then
            dense = false
            grow()
            if (size >= limit) then grow()
            place(key)
          else if (dense) then
            val at = offset.toInt
            if (!used(at)) then
              used(at) = true
              keys(at) = key
              size += 1
            at
          else
            if (size >= limit) then grow()
            place(key)
        lastKey = key
        lastSlot = found
        found

    private def place(key: Long): Int =
      var index = ColumnHash.mixLong(key) & mask
      // Two probes per iteration. The first empty or equal slot is still the one returned. The
      // null slot stores 0L but is never a match for a real key, including a real 0.
      val ns = nullSlot
      while (used(index) && (index == ns || keys(index) != key)) {
        val next = (index + 1) & mask
        if (!used(next) || (next != ns && keys(next) == key)) then index = next
        else index = (index + 2) & mask
      }
      if (!used(index)) then
        used(index) = true
        keys(index) = key
        size += 1
      index

    private def grow(): Unit =
      grows += 1
      lastSlot = -1
      val oldCap = cap
      val oldKeys = keys
      val oldUsed = used
      val oldNullSlot = nullSlot
      val oldDistinct = distinctSets
      val mapping = new Array[Int](oldCap)
      Arrays.fill(mapping, -1)
      cap *= 2
      mask = cap - 1
      limit = cap * 7 / 10
      keys = new Array[Long](cap)
      used = new Array[Boolean](cap)
      nullSlot = -1
      if hasDistinct then distinctSets = new Array[LongSet](cap)
      size = 0
      var row = 0
      while (row < oldCap) {
        if (oldUsed(row)) then
          val mapped =
            if (row == oldNullSlot) then
              // The null slot carries no key value, so it must not probe by hash: a real 0
              // key would match its stored 0L. Take the first free slot instead.
              var free = 0
              while (used(free)) free += 1
              used(free) = true
              keys(free) = 0L
              size += 1
              nullSlot = free
              free
            else place(oldKeys(row))
          mapping(row) = mapped
          if hasDistinct && oldDistinct(row) != null then distinctSets(mapped) = oldDistinct(row)
        row += 1
      }
      sides.foreach(_.reindex(mapping, oldCap, cap))

    /** The one slot for null keys, allocated on first use. Dense windows give way to probing. */
    private def nullSlotOf(): Int =
      if (nullSlot >= 0) then nullSlot
      else
        if (dense) then
          dense = false
          grow()
        if (size >= limit) then grow()
        var index = 0
        while (used(index)) index += 1
        used(index) = true
        keys(index) = 0L
        size += 1
        lastSlot = -1
        nullSlot = index
        index

  private[columnar] def intColumn(batch: ColumnBatch, ordinal: Int): Int32Column =
    columnAt(batch, ordinal) match
      case column: Int32Column => column
      case column: DateColumn => Int32Column.of(column.values, column.validity, column.length)
      case other =>
        throw new IllegalStateException(s"column $ordinal is ${other.logicalType}, expected Int32")

  private[columnar] def longColumn(batch: ColumnBatch, ordinal: Int): Int64Column =
    columnAt(batch, ordinal) match
      case column: Int64Column => column
      case column: TimestampColumn =>
        Int64Column.of(column.values, column.validity, column.length)
      case column: TimeColumn =>
        Int64Column.of(column.values, column.validity, column.length)
      case other =>
        throw new IllegalStateException(s"column $ordinal is ${other.logicalType}, expected Int64")

  private[columnar] def doubleColumn(batch: ColumnBatch, ordinal: Int): Float64Column =
    columnAt(batch, ordinal) match
      case column: Float64Column => column
      case other =>
        throw new IllegalStateException(
          s"column $ordinal is ${other.logicalType}, expected Float64",
        )

  private[columnar] def floatColumn(batch: ColumnBatch, ordinal: Int): Float32Column =
    columnAt(batch, ordinal) match
      case column: Float32Column => column
      case other =>
        throw new IllegalStateException(
          s"column $ordinal is ${other.logicalType}, expected Float32",
        )

  private[columnar] def columnAt(batch: ColumnBatch, ordinal: Int): Column =
    batch.columns.lift(ordinal) match
      case Some(column) => column
      case None =>
        throw new IllegalArgumentException(s"column $ordinal outside width ${batch.columns.size}")

  private[columnar] def fieldKind(fields: Vector[ColumnField], ordinal: Int): ColumnKind =
    fields.lift(ordinal) match
      case Some(field) => field.kind
      case None =>
        throw new IllegalArgumentException(s"column $ordinal outside ${fields.size} fields")
