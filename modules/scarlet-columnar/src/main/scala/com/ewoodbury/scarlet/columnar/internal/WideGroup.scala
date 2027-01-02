package com.ewoodbury.scarlet.columnar.internal

import java.util.concurrent.atomic.AtomicInteger

import scala.reflect.ClassTag

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{GroupShape, Measure, WideAggregate}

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

  private[scarlet] val emits = new AtomicInteger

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
    DecimalKeys.of(batches, fields, (key +: key2.toVector) ++ distinct) match
      case Some(swap) =>
        swap.restored(
          key +: key2.toVector,
          classic(
            swap.batches,
            swap.fields,
            swap.at(key),
            measure,
            key2.map(swap.at),
            distinct.map(swap.at),
            textMin,
          ),
        )
      case None => classic(batches, fields, key, measure, key2, distinct, textMin)

  private def classic(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      key: Int,
      measure: Int,
      key2: Option[Int],
      distinct: Option[Int],
      textMin: Option[Int],
  ): (Vector[ColumnField], ColumnBatch) =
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
    case ColumnKind.Utf8 | ColumnKind.Binary | ColumnKind.Uuid | ColumnKind.Decimal(_, _) => true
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
      spread: Option[SpreadSides] = None,
  ): ColumnBatch =
    val kinds = columns.map(fieldKind(fields, _))
    val sides = sidesFor(kinds, present, picks, countOnly)
    val many = spread.isDefined || keys.exists(at => wideKey(fieldKind(fields, at)))
    keys match
      case Vector(at) if !many =>
        val table = keysFor(kinds, fieldKind(fields, at), present)
        table.keepRequestedSums(picks, countOnly)
        try
          table.absorb(batches, at, columns)
          table.emit(picks)
        finally table.close()
      case Vector(at, other) if !many =>
        WideGroupPair.listed(batches, fields, at, other, columns, sides, picks)
      case _ => WideGroupText.listed(batches, fields, keys, columns, sides, picks, spread)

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
    try
      table.absorbWithDistinct(
        batches,
        keyOrdinal,
        columns,
        distinctOrdinal,
        fieldKind(fields, distinctOrdinal),
      )
      table.emit(picks)
    finally table.close()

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
  private[columnar] def applyWants(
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
   * one group without the table. A decimal sum keeps the source scale, skips nulls, and has 38
   * digits. None for a lone decimal key, a distinct beside a decimal, or any other list.
   */
  def listed(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Option[(Vector[ColumnField], ColumnBatch)] =
    DecimalKeys.of(batches, fields, keys ++ DecimalKeys.counted(measures)) match
      case Some(swap) =>
        listedAll(swap.batches, swap.fields, keys.map(swap.at), swap.measures(measures))
          .map(swap.restored(keys, _))
      case None => listedAll(batches, fields, keys, measures)

  /**
   * [[listedBy]], and a `stddev` or `variance` among the measures, which the same table finds the
   * groups for. None when nothing but those is asked of at most one key: [[WideGroupSpread]] has a
   * smaller table for that.
   */
  private def listedAll(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Option[(Vector[ColumnField], ColumnBatch)] =
    val (spreads, others) = measures.partition(SpreadSides.reads)
    if spreads.isEmpty then listedBy(batches, fields, keys, measures)
    else if others.isEmpty && keys.sizeIs < 2 || others.exists(isDistinct) then None
    else
      for
        sides <- SpreadSides.of(batches, fields, spreads)
        out <- GroupShape.output(fields, keys, measures)
        (_, groups) <- listedBy(batches, fields, keys, others, Some(sides))
      yield
        val lead = keys.size + 1
        val plain = others.zip(groups.columns.drop(lead)).toMap
        val columns = groups.columns.toVector.take(lead) ++
          measures.map(measure => plain.getOrElse(measure, sides.column(measure, groups.length)))
        (out, new ColumnBatch(columns.map(_.logicalType), columns, groups.length))

  private def isDistinct(measure: Measure): Boolean = measure match
    case Measure.Distinct(_) => true
    case _ => false

  private def listedBy(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
      spread: Option[SpreadSides] = None,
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
      case Measure.Distinct(_) | Measure.StdDev(_, _) | Measure.Variance(_, _) |
          Measure.Pick(_, _, _) =>
        None
    }
    def groups(ordinal: Int) =
      kindAt(ordinal).exists {
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Date |
            ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
          true
        case ColumnKind.Decimal(_, _) => keys.sizeIs > 1 && distinct.isEmpty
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
          batches.foreach { b =>
            sides.lazyZip(columns).foreach((side, col) => side.takeZero(b, col))
            spread.foreach(_.takeZero(b))
          }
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
                spread = spread,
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
    val plain = measures.nonEmpty && !measures.exists(SpreadSides.reads)
    Option.when(plain)(listed(Vector.empty, fields, keys, measures)).flatten.map { (out, _) =>
      val columns = measures.map(_.source).distinct
      val picks = measures.map(measure => (columns.indexOf(measure.source), slotOf(measure)))
      val kinds = columns.map(fieldKind(fields, _))
      OpenGroup.Plan(out, columns, sidesFor(kinds, picks.exists(_._2 == 4), picks), picks)
    }

  private def slotOf(measure: Measure): Int = measure match
    case Measure.Sum(_) => 1
    case Measure.Min(_) => 2
    case Measure.Max(_) => 3
    case Measure.Present(_) | Measure.Distinct(_) | Measure.StdDev(_, _) |
        Measure.Variance(_, _) =>
      4
    case Measure.Pick(_, _, _) =>
      throw new IllegalArgumentException("pick is not a listed group")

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
  private[columnar] final class RowSlots(
      sides: Vector[Measures],
      spread: Option[SpreadSides] = None,
  ):
    private var slots = Array.emptyIntArray
    private var filled = 0

    inline def feed(batch: ColumnBatch, ordinals: Vector[Int])(inline slotAt: Int => Int): Unit =
      (sides, ordinals) match
        case (Vector(singleSide), Vector(singleOrdinal)) if spread.isEmpty =>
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
          spread.foreach(_.takeFound(batch, found))

    /** Moves this batch's slots found so far, then every side, into the grown key table. */
    def reindex(mapping: Array[Int], oldCap: Int, next: Int): Unit =
      var row = 0
      while (row < filled) {
        if (slots(row) >= 0) then slots(row) = mapping(slots(row))
        row += 1
      }
      sides.foreach(_.reindex(mapping, oldCap, next))

  /** The per-key group table; defined in [[WideGroupKeys]]. */
  private[scarlet] type Keys = WideGroupKeys.Keys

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
