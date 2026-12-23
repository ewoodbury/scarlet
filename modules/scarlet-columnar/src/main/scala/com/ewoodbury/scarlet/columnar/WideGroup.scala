package com.ewoodbury.scarlet.columnar

import java.util.Arrays
import java.util.concurrent.atomic.AtomicInteger

import scala.reflect.ClassTag

import com.ewoodbury.scarlet.core.*

import DistinctKernel.LongSet

/**
 * Groups one int, long, string, date, timestamp, time, binary, or uuid key. A numeric measure
 * emits count, sum, min, and max. A string measure emits count, min, and max, and has no sum.
 * `textMin` appends one more string min. Binary orders and hashes as unsigned bytes; uuid hashes
 * both halves.
 *
 * One pass over each batch. A null key is dropped for other kinds; a binary or uuid key keeps one
 * null group. A null measure increments count and does not change sum, min, or max. A key whose
 * measures are all null still emits a row, with those aggregate columns null. Int sums widen to
 * long. Long sums wrap. Float and double sums are doubles. This does not build a list of values
 * and it does not call `groupByKey`. Output order is not a contract. Empty input emits no rows.
 * `distinct` appends an exact distinct count and does not change the aggregates already emitted.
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
  ): ColumnBatch =
    val kinds = columns.map(fieldKind(fields, _))
    val sides = kinds.zipWithIndex.map { (kind, index) =>
      val side = new Measures(kind, present)
      if (!sumKept(kind, index, picks)) then side.skipSum()
      side
    }
    val many = keys.exists(at => wideKey(fieldKind(fields, at)))
    keys match
      case Vector(at) if !many =>
        val keyKind = fieldKind(fields, at)
        val table = new Keys(
          keyKind == ColumnKind.Int32 || keyKind == ColumnKind.Date,
          kinds,
          present,
          temporalKey(keyKind),
        )
        table.keepRequestedSums(picks)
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
    val keyKind = fieldKind(fields, keyOrdinal)
    val minOnly = picks.size == 1 && picks.headOption.exists((_, at) => at == 2)
    val table = new Keys(
      keyKind == ColumnKind.Int32 || keyKind == ColumnKind.Date,
      kinds,
      present,
      temporalKey(keyKind),
      minOnly = minOnly,
    )
    table.absorbWithDistinct(
      batches,
      keyOrdinal,
      columns,
      distinctOrdinal,
      fieldKind(fields, distinctOrdinal),
    )
    table.emit(picks)

  /**
   * A list of sums, mins, maxes, and present counts of int, long, or decimal columns, on the same
   * table as the one-measure kernel: one accumulator per measure column, filled column by column.
   * One int or long key with no measures is a count-only list on the same table. With no key the
   * list is one group on those accumulators, without the table. A decimal sum keeps the source
   * scale, skips nulls, and refuses a 19th digit. None for a decimal key, a distinct beside a
   * decimal measure, or any other list, which [[WideGroupList]] folds instead.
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
        val distinctKeys = keys.distinct.size == keys.size && keys.forall(groups)
        val distinctOk = distinct.isEmpty || keys.size <= 2 && !decimalBody
        Option.when(distinctKeys && distinctOk && simpleCount)(keys)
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
            case other => other == ColumnKind.Int32 || other == ColumnKind.Int64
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
          val sides = kinds.zipWithIndex.map { (kind, index) =>
            val side = new Measures(kind, present)
            if (!sumKept(kind, index, chosen)) then side.skipSum()
            side
          }
          batches.foreach(b =>
            sides.lazyZip(columns).foreach((side, col) => side.take(b, col)(_ => 0)),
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
            else table(batches, fields, key, counted, present, chosen)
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

  private enum Family:
    case Ints, Longs, Doubles, Floats, Strings

  /**
   * Date reuses the int accumulators. Timestamp, Time, and a decimal reuse the long accumulators.
   * Timestamp and Time are not summed. A decimal sum refuses a 19th digit.
   */
  private def family(kind: ColumnKind): Family = kind match
    case ColumnKind.Int32 | ColumnKind.Date => Family.Ints
    case ColumnKind.Int64 | ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Decimal(_, _) =>
      Family.Longs
    case ColumnKind.Float64 => Family.Doubles
    case ColumnKind.Float32 => Family.Floats
    case ColumnKind.Utf8 => Family.Strings
    case other => throw new IllegalArgumentException(s"measure $other does not aggregate")

  /** A decimal sum is kept only when this list asks for it. Min and max must not sum. */
  private def sumKept(kind: ColumnKind, index: Int, picks: Vector[(Int, Int)]): Boolean =
    kind match
      case ColumnKind.Decimal(_, _) =>
        picks.isEmpty || picks.exists((side, at) => side == index && at == 1)
      case _ => true

  private def temporalKey(kind: ColumnKind): Option[ColumnKind] = kind match
    case ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time => Some(kind)
    case _ => None

  /**
   * Count, sum, min, and max for one numeric family, addressed by the same slot as the key table.
   * The other families stay empty, so a grow copies only the arrays that family notes.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private[columnar] final class Measures(
      kind: ColumnKind,
      keepPresent: Boolean = false,
      minOnly: Boolean = false,
  ):
    private val familyKind = family(kind)
    private val (decimal, decimalPrecision, decimalScale) = kind match
      case ColumnKind.Decimal(precision, scale) => (true, precision, scale)
      case _ => (false, 0, 0)
    private var sumWanted = true
    private val keepInt = familyKind == Family.Ints
    private val keepLong = familyKind == Family.Longs
    private val keepDouble = familyKind == Family.Doubles
    private val keepFloat = familyKind == Family.Floats
    private val keepText = familyKind == Family.Strings
    private val longSum = keepInt || keepLong
    private val doubleSum = keepDouble || keepFloat
    private var cap = 16
    private var counts = new Array[Long](cap)
    private var seen = new Array[Boolean](cap)
    private var presents = longs(keepPresent, cap)
    private var longSums = longs(longSum, cap)
    private var doubleSums = doubles(doubleSum, cap)
    private var intMin = ints(keepInt, cap)
    private var intMax = ints(keepInt, cap)
    private var longMin = longs(keepLong, cap)
    private var longMax = longs(keepLong, cap)
    private var doubleMin = doubles(keepDouble, cap)
    private var doubleMax = doubles(keepDouble, cap)
    private var floatMin = floats(keepFloat, cap)
    private var floatMax = floats(keepFloat, cap)
    private var textMin = texts(keepText, cap)
    private var textMax = texts(keepText, cap)

    private def texts(keep: Boolean, width: Int): Array[String] =
      if (keep) then new Array[String](width) else Array.empty[String]

    private def ints(keep: Boolean, width: Int): Array[Int] =
      if (keep) then new Array[Int](width) else Array.empty[Int]

    private def longs(keep: Boolean, width: Int): Array[Long] =
      if (keep) then new Array[Long](width) else Array.empty[Long]

    private def doubles(keep: Boolean, width: Int): Array[Double] =
      if (keep) then new Array[Double](width) else Array.empty[Double]

    private def floats(keep: Boolean, width: Int): Array[Float] =
      if (keep) then new Array[Float](width) else Array.empty[Float]

    /** A min, max, or present of a decimal must not add, or a 19th digit would refuse the min. */
    private[WideGroup] def skipSum(): Unit = sumWanted = false

    /**
     * Decimal sums read the scaled long. The int and long loops stay in [[rows]] so a distinct
     * pass does not inline this decimal loop.
     */
    inline def take(batch: ColumnBatch, ordinal: Int)(inline slotAt: Int => Int): Unit =
      if (decimal) then
        DecimalGroup.rows(
          batch,
          ordinal,
          counts,
          seen,
          longMin,
          longMax,
          longSums,
          presents,
          keepPresent,
          sumWanted,
        )(slotAt)
      else rows(batch, ordinal)(slotAt)

    /**
     * Counts each row of `batch` whose `slotAt(row)` is a slot (not `-1`, a null or skipped key)
     * and notes its measure from column `ordinal`. A null measure counts only. One loop per
     * family, so the row loop stays monomorphic.
     */
    inline def rows(batch: ColumnBatch, ordinal: Int)(inline slotAt: Int => Int): Unit =
      familyKind match
        case Family.Ints =>
          val column = intColumn(batch, ordinal)
          val words = column.validity.words
          val values = column.values
          var row = 0
          while (row < batch.length) {
            val slot = slotAt(row)
            if (slot >= 0) then
              counts(slot) += 1L
              if (Validity.isSet(words, row)) then
                noteInt(slot, values(row))
                if (keepPresent) then presents(slot) += 1L
            row += 1
          }
        case Family.Longs =>
          val column = longColumn(batch, ordinal)
          val words = column.validity.words
          val values = column.values
          var row = 0
          while (row < batch.length) {
            val slot = slotAt(row)
            if (slot >= 0) then
              counts(slot) += 1L
              if (Validity.isSet(words, row)) then
                noteLong(slot, values(row))
                if (keepPresent) then presents(slot) += 1L
            row += 1
          }
        case Family.Doubles =>
          val column = doubleColumn(batch, ordinal)
          val words = column.validity.words
          val values = column.values
          var row = 0
          while (row < batch.length) {
            val slot = slotAt(row)
            if (slot >= 0) then
              counts(slot) += 1L
              if (Validity.isSet(words, row)) then
                noteDouble(slot, values(row))
                if (keepPresent) then presents(slot) += 1L
            row += 1
          }
        case Family.Floats =>
          val column = floatColumn(batch, ordinal)
          val words = column.validity.words
          val values = column.values
          var row = 0
          while (row < batch.length) {
            val slot = slotAt(row)
            if (slot >= 0) then
              counts(slot) += 1L
              if (Validity.isSet(words, row)) then
                noteFloat(slot, values(row))
                if (keepPresent) then presents(slot) += 1L
            row += 1
          }
        case Family.Strings =>
          noteTexts(batch, ordinal)(slotAt)

    /**
     * Ranks the measure dictionary once. The first pass inserts every key so a later grow cannot
     * move a slot whose winning code was already stored. Each touched group is noted once; that
     * still merges with the min and max kept from earlier batches. Counts stay per row.
     */
    private inline def noteTexts(batch: ColumnBatch, ordinal: Int)(
        inline slotAt: Int => Int,
    ): Unit =
      val column = WideGroupText.textColumn(batch, ordinal)
      val words = column.validity.words
      val codes = column.codes
      val dictionary = column.dictionary
      val rank = DictCode.rank(dictionary)
      val rows = batch.length
      var row = 0
      while (row < rows) {
        val _ = slotAt(row)
        row += 1
      }
      val width = math.max(16, Integer.highestOneBit(math.max(rows, 1) * 2) << 1)
      val mask = width - 1
      val seenSlot = new Array[Int](width)
      val minCode = new Array[Int](width)
      val maxCode = new Array[Int](width)
      row = 0
      while (row < rows) {
        val slot = slotAt(row)
        if (slot >= 0) then
          counts(slot) += 1L
          if (Validity.isSet(words, row)) then
            val code = codes(row)
            var at = (slot * 0x9e3779b1L).toInt & mask
            var guard = 0
            while (guard < width && seenSlot(at) != 0 && seenSlot(at) != slot + 1) {
              at = (at + 1) & mask
              guard += 1
            }
            if (guard == width) then
              throw new IllegalStateException("string aggregate table is full")
            if (seenSlot(at) == 0) then
              seenSlot(at) = slot + 1
              minCode(at) = code
              maxCode(at) = code
            else
              if (rank(code) < rank(minCode(at))) then minCode(at) = code
              if (rank(code) > rank(maxCode(at))) then maxCode(at) = code
            if (keepPresent) then presents(slot) += 1L
        row += 1
      }
      var at = 0
      while (at < width) {
        if (seenSlot(at) != 0) then
          val slot = seenSlot(at) - 1
          noteText(slot, dictionary(minCode(at)))
          if (maxCode(at) != minCode(at)) then noteText(slot, dictionary(maxCode(at)))
        at += 1
      }

    def count(slot: Int): Unit = counts(slot) += 1L

    /** An int or long value as a long. */
    def noteBits(slot: Int, value: Long): Unit =
      if (keepInt) then noteInt(slot, value.toInt) else noteLong(slot, value)

    /**
     * Adds `other`'s slot `from` into `into`. Int and long families only: min and max are noted
     * and the sum is corrected by the wrapping difference, so it stays exact.
     */
    def merge(other: Measures, from: Int, into: Int): Unit =
      require(!decimal && longSum, "only int and long measures merge")
      counts(into) += other.counts(from)
      if (keepPresent) then presents(into) += other.presents(from)
      if (other.seen(from)) then
        val (low, high) =
          if (keepInt) then (other.intMin(from).toLong, other.intMax(from).toLong)
          else (other.longMin(from), other.longMax(from))
        noteBits(into, low)
        noteBits(into, high)
        longSums(into) += other.longSums(from) - low - high

    def noteInt(slot: Int, value: Int): Unit =
      if (!seen(slot)) then
        seen(slot) = true
        intMin(slot) = value
        if (!minOnly) then
          intMax(slot) = value
          longSums(slot) = value.toLong
      else if (minOnly) then
        if (value < intMin(slot)) then intMin(slot) = value
      else
        if (value < intMin(slot)) then intMin(slot) = value
        if (value > intMax(slot)) then intMax(slot) = value
        longSums(slot) += value.toLong

    def noteLong(slot: Int, value: Long): Unit =
      if (!seen(slot)) then
        seen(slot) = true
        longMin(slot) = value
        if (!minOnly) then
          longMax(slot) = value
          longSums(slot) = value
      else if (minOnly) then
        if (value < longMin(slot)) then longMin(slot) = value
      else
        if (value < longMin(slot)) then longMin(slot) = value
        if (value > longMax(slot)) then longMax(slot) = value
        longSums(slot) += value

    def noteText(slot: Int, value: String): Unit =
      if (!seen(slot)) then
        seen(slot) = true
        textMin(slot) = value
        textMax(slot) = value
      else
        if (TextRule.compare(value, textMin(slot)) < 0) then textMin(slot) = value
        if (TextRule.compare(value, textMax(slot)) > 0) then textMax(slot) = value

    def noteDouble(slot: Int, value: Double): Unit =
      if (!seen(slot)) then
        seen(slot) = true
        doubleMin(slot) = value
        doubleMax(slot) = value
        doubleSums(slot) = value
      else
        if (value < doubleMin(slot)) then doubleMin(slot) = value
        if (value > doubleMax(slot)) then doubleMax(slot) = value
        doubleSums(slot) += value

    def noteFloat(slot: Int, value: Float): Unit =
      if (!seen(slot)) then
        seen(slot) = true
        floatMin(slot) = value
        floatMax(slot) = value
        doubleSums(slot) = value.toDouble
      else
        if (value < floatMin(slot)) then floatMin(slot) = value
        if (value > floatMax(slot)) then floatMax(slot) = value
        doubleSums(slot) += value.toDouble

    /**
     * Moves live accumulators into the grown key table. `mapping(old)` is the new slot, or `-1`.
     */
    def reindex(mapping: Array[Int], oldCap: Int, next: Int): Unit =
      val nextCounts = new Array[Long](next)
      val nextSeen = new Array[Boolean](next)
      val nextPresents = longs(keepPresent, next)
      val nextLongSums = longs(longSum, next)
      val nextDoubleSums = doubles(doubleSum, next)
      val nextIntMin = ints(keepInt, next)
      val nextIntMax = ints(keepInt, next)
      val nextLongMin = longs(keepLong, next)
      val nextLongMax = longs(keepLong, next)
      val nextDoubleMin = doubles(keepDouble, next)
      val nextDoubleMax = doubles(keepDouble, next)
      val nextFloatMin = floats(keepFloat, next)
      val nextFloatMax = floats(keepFloat, next)
      val nextTextMin = texts(keepText, next)
      val nextTextMax = texts(keepText, next)
      var row = 0
      while (row < oldCap) {
        val at = mapping(row)
        if (at >= 0) then
          nextCounts(at) = counts(row)
          nextSeen(at) = seen(row)
          if (keepPresent) then nextPresents(at) = presents(row)
          if (longSum) then nextLongSums(at) = longSums(row)
          if (doubleSum) then nextDoubleSums(at) = doubleSums(row)
          if (keepInt) then
            nextIntMin(at) = intMin(row)
            nextIntMax(at) = intMax(row)
          if (keepLong) then
            nextLongMin(at) = longMin(row)
            nextLongMax(at) = longMax(row)
          if (keepDouble) then
            nextDoubleMin(at) = doubleMin(row)
            nextDoubleMax(at) = doubleMax(row)
          if (keepFloat) then
            nextFloatMin(at) = floatMin(row)
            nextFloatMax(at) = floatMax(row)
          if (keepText) then
            nextTextMin(at) = textMin(row)
            nextTextMax(at) = textMax(row)
        row += 1
      }
      cap = next
      counts = nextCounts
      seen = nextSeen
      presents = nextPresents
      longSums = nextLongSums
      doubleSums = nextDoubleSums
      intMin = nextIntMin
      intMax = nextIntMax
      longMin = nextLongMin
      longMax = nextLongMax
      doubleMin = nextDoubleMin
      doubleMax = nextDoubleMax
      floatMin = nextFloatMin
      floatMax = nextFloatMax
      textMin = nextTextMin
      textMax = nextTextMax

    def columns(slots: Array[Int]): IndexedSeq[Column] =
      val rows = slots.length
      val outCounts = new Array[Long](rows)
      val present = new Array[Boolean](rows)
      var row = 0
      while (row < rows) {
        val slot = slots(row)
        outCounts(row) = counts(slot)
        present(row) = seen(slot)
        row += 1
      }
      val validity = Validity.pack(rows, at => present(at))
      val countColumn = Int64Column.of(outCounts, Validity.allValid(rows), rows)
      Vector(
        countColumn,
        sumColumn(slots, validity),
        minColumn(slots, validity),
        maxColumn(slots, validity),
      ) ++ (if (keepPresent) then Vector(presentColumn(slots)) else Vector.empty)

    private def presentColumn(slots: Array[Int]): Column =
      val values = picked(slots, presents)
      Int64Column.of(values, Validity.allValid(slots.length), slots.length)

    private def sumColumn(slots: Array[Int], validity: Validity): Column =
      val rows = slots.length
      if (decimal) then
        DecimalColumn.of(
          DecimalRules.MaxPrecision,
          decimalScale,
          picked(slots, longSums),
          validity,
          rows,
        )
      else
        familyKind match
          case Family.Ints | Family.Longs =>
            val values = picked(slots, longSums)
            Int64Column.of(values, validity, rows)
          case Family.Doubles | Family.Floats =>
            val values = picked(slots, doubleSums)
            Float64Column.of(values, validity, rows)
          case Family.Strings => dense(slots, validity, minimum = true)

    private def minColumn(slots: Array[Int], validity: Validity): Column =
      dense(slots, validity, minimum = true)

    private def maxColumn(slots: Array[Int], validity: Validity): Column =
      dense(slots, validity, minimum = false)

    private def dense(slots: Array[Int], validity: Validity, minimum: Boolean): Column =
      val rows = slots.length
      familyKind match
        case Family.Ints =>
          val values = picked(slots, if (minimum) then intMin else intMax)
          if (kind == ColumnKind.Date) then DateColumn.of(values, validity, rows)
          else Int32Column.of(values, validity, rows)
        case Family.Longs =>
          val values = picked(slots, if (minimum) then longMin else longMax)
          if (decimal) then
            DecimalColumn.of(decimalPrecision, decimalScale, values, validity, rows)
          else if (kind == ColumnKind.Timestamp) then TimestampColumn.of(values, validity, rows)
          else if (kind == ColumnKind.Time) then TimeColumn.of(values, validity, rows)
          else Int64Column.of(values, validity, rows)
        case Family.Doubles =>
          val values = picked(slots, if (minimum) then doubleMin else doubleMax)
          Float64Column.of(values, validity, rows)
        case Family.Floats =>
          val values = picked(slots, if (minimum) then floatMin else floatMax)
          Float32Column.of(values, validity, rows)
        case Family.Strings =>
          val source = if (minimum) then textMin else textMax
          DictUtf8Column.fromNullable(
            Vector.tabulate(rows)(row => Option.when(validity.isValid(row))(source(slots(row)))),
          )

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

  /** `source` at each of `slots`, in order. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private[columnar] inline def picked[T: ClassTag](slots: Array[Int], source: Array[T]): Array[T] =
    val out = new Array[T](slots.length)
    var row = 0
    while (row < slots.length) {
      out(row) = source(slots(row))
      row += 1
    }
    out

  /**
   * One key lookup per row for every measure side. A string key resolves its dictionary to slots
   * before this feed, so that row function is an array read. With more than one side, the slots of
   * a batch are found once; a grow of the key table during that pass remaps the slots already
   * found. Int and long tables look up per side, which measured faster (direct slots and cheap
   * hashes).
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
          sides.lazyZip(ordinals).foreach((side, ordinal) => side.take(batch, ordinal)(found(_)))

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
  ) extends NarrowPipeline.RowSink:
    def this(intKey: Boolean, measureKind: ColumnKind) =
      this(intKey, Vector(measureKind), false, None)
    private val sides = measureKinds.map(new Measures(_, keepPresent, minOnly))

    /** A decimal min or max must not sum. Int and long measures always sum. */
    private[WideGroup] def keepRequestedSums(picks: Vector[(Int, Int)]): Unit =
      sides.zip(measureKinds).zipWithIndex.foreach { pair =>
        val ((side, kind), index) = pair
        if (!sumKept(kind, index, picks)) then side.skipSum()
      }
    private val measures = sides.headOption.getOrElse(
      throw new IllegalArgumentException("Keys requires at least one measure"),
    )
    private var cap = 16
    private var keys = new Array[Long](cap)
    private var used = new Array[Boolean](cap)
    private var size = 0
    private var dense = false
    private var base = 0L
    private var lastKey = 0L
    private var lastSlot = -1
    private var hasDistinct = false
    private var distinctSets = new Array[LongSet](0)

    /** Each batch, one measure column after another; `ordinals(i)` feeds accumulator `i`. */
    def absorb(batches: Seq[ColumnBatch], key: Int, ordinals: Vector[Int]): Unit =
      window(batches.map(batch => (columnAt(batch, key), 0, batch.length)))
      val single = sides.length == 1 && ordinals.length == 1
      batches.foreach { batch =>
        val words = columnAt(batch, key).validity.words
        if single then
          val side = sides.headOption.getOrElse(throw new IllegalStateException("no measure"))
          val ordinal =
            ordinals.headOption.getOrElse(throw new IllegalStateException("no ordinal"))
          if intKey then
            val ints = intColumn(batch, key).values
            side.take(batch, ordinal) { row =>
              if (Validity.isSet(words, row)) then slotOf(ints(row).toLong) else -1
            }
          else
            val longs = longColumn(batch, key).values
            side.take(batch, ordinal) { row =>
              if (Validity.isSet(words, row)) then slotOf(longs(row)) else -1
            }
        else
          sides.lazyZip(ordinals).foreach { (side, ordinal) =>
            if (intKey) then
              val ints = intColumn(batch, key).values
              side.take(batch, ordinal) { row =>
                if (Validity.isSet(words, row)) then slotOf(ints(row).toLong) else -1
              }
            else
              val longs = longColumn(batch, key).values
              side.take(batch, ordinal) { row =>
                if (Validity.isSet(words, row)) then slotOf(longs(row)) else -1
              }
          }
      }

    /**
     * One numeric measure and a numeric distinct count in one slot pass. A null key is dropped, a
     * null distinct value is not added, and every group keeps its exact distinct count.
     */
    def absorbWithDistinct(
        batches: Seq[ColumnBatch],
        key: Int,
        ordinals: Vector[Int],
        distinct: Int,
        distinctKind: ColumnKind,
    ): Unit =
      window(batches.map(batch => (columnAt(batch, key), 0, batch.length)))
      hasDistinct = true
      distinctSets = new Array[LongSet](cap)
      val distinctInt = distinctKind == ColumnKind.Int32 || distinctKind == ColumnKind.Date
      val side = measures
      val ordinal = ordinals.headOption.getOrElse(
        throw new IllegalArgumentException("a distinct table needs one measure"),
      )
      batches.foreach { batch =>
        val keyWords = columnAt(batch, key).validity.words
        val distinctColumn = columnAt(batch, distinct)
        val distinctWords = distinctColumn.validity.words
        if (intKey) then
          val keyValues = intColumn(batch, key).values
          if distinctInt then
            val distinctValues = distinctColumn match
              case found: Int32Column => found.values
              case found: DateColumn => found.values
              case other =>
                throw new IllegalStateException(
                  s"column $distinct is ${other.logicalType}, expected an int or date distinct",
                )
            side.rows(batch, ordinal) { row =>
              if Validity.isSet(keyWords, row) then
                val slot = slotOf(keyValues(row).toLong)
                if Validity.isSet(distinctWords, row) then
                  addDistinct(slot, distinctValues(row).toLong)
                slot
              else -1
            }
          else
            val distinctValues = distinctColumn match
              case found: Int64Column => found.values
              case found: TimestampColumn => found.values
              case found: TimeColumn => found.values
              case other =>
                throw new IllegalStateException(
                  s"column $distinct is ${other.logicalType}, expected a long distinct",
                )
            side.rows(batch, ordinal) { row =>
              if Validity.isSet(keyWords, row) then
                val slot = slotOf(keyValues(row).toLong)
                if Validity.isSet(distinctWords, row) then addDistinct(slot, distinctValues(row))
                slot
              else -1
            }
        else
          val keyValues = longColumn(batch, key).values
          if distinctInt then
            val distinctValues = distinctColumn match
              case found: Int32Column => found.values
              case found: DateColumn => found.values
              case other =>
                throw new IllegalStateException(
                  s"column $distinct is ${other.logicalType}, expected an int or date distinct",
                )
            side.rows(batch, ordinal) { row =>
              if Validity.isSet(keyWords, row) then
                val slot = slotOf(keyValues(row))
                if Validity.isSet(distinctWords, row) then
                  addDistinct(slot, distinctValues(row).toLong)
                slot
              else -1
            }
          else
            val distinctValues = distinctColumn match
              case found: Int64Column => found.values
              case found: TimestampColumn => found.values
              case found: TimeColumn => found.values
              case other =>
                throw new IllegalStateException(
                  s"column $distinct is ${other.logicalType}, expected a long distinct",
                )
            side.rows(batch, ordinal) { row =>
              if Validity.isSet(keyWords, row) then
                val slot = slotOf(keyValues(row))
                if Validity.isSet(distinctWords, row) then addDistinct(slot, distinctValues(row))
                slot
              else -1
            }
      }

    private def addDistinct(slot: Int, value: Long): Unit =
      var set = distinctSets(slot)
      if set == null then
        set = new LongSet(8)
        distinctSets(slot) = set
      val _ = set.add(value)

    /** Key, then the columns [[laid]] writes, then the distinct count when one is attached. */
    def emit(picks: Vector[(Int, Int)] = Vector.empty): ColumnBatch =
      val _ = emits.incrementAndGet()
      val rows = size
      val slots = liveSlots(used, rows)
      val wide = picked(slots, keys)
      val narrow = if (intKey) then new Array[Int](rows) else Array.emptyIntArray
      var at = 0
      while (intKey && at < rows) {
        narrow(at) = wide(at).toInt
        at += 1
      }
      val presentKeys = Validity.allValid(rows)
      val keyColumn: Column = temporalKey match
        case Some(ColumnKind.Date) => DateColumn.of(narrow, presentKeys, rows)
        case Some(ColumnKind.Timestamp) => TimestampColumn.of(wide, presentKeys, rows)
        case Some(ColumnKind.Time) => TimeColumn.of(wide, presentKeys, rows)
        case _ if intKey => Int32Column.of(narrow, presentKeys, rows)
        case _ => Int64Column.of(wide, presentKeys, rows)
      val base = laid(Vector(keyColumn), sides, slots, picks)
      if !hasDistinct then base
      else
        val counts = new Array[Long](rows)
        var index = 0
        while (index < rows) {
          val set = distinctSets(slots(index))
          counts(index) = if set == null then 0L else set.count
          index += 1
        }
        val distinctColumn = Int64Column.of(counts, Validity.allValid(rows), rows)
        new ColumnBatch(
          base.schema :+ distinctColumn.logicalType,
          base.columns :+ distinctColumn,
          rows,
        )

    /** A narrow-pass survivor: a null key is dropped and a null value only counts. */
    def add(key: Long, keyPresent: Boolean, value: Long, valuePresent: Boolean): Unit =
      if (keyPresent) then
        val slot = slotOf(key)
        measures.count(slot)
        if (valuePresent) then measures.noteBits(slot, value)

    def keyColumn(column: Column, from: Int, until: Int): Unit = window(Seq((column, from, until)))

    /** Folds `other`'s groups into this table. Int and long measures only. */
    def merge(other: Keys): Keys =
      require(sides.size == 1 && other.sides.size == 1, "only one-measure tables merge")
      var index = 0
      while (index < other.cap) {
        if (other.used(index)) then
          measures.merge(other.measures, index, slotOf(other.keys(index)))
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
          val end = math.min(until, block + 64)
          var row = block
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
      val span = high - low
      val denseFit = low <= high && span >= 0L && span < math.min(rows.toLong + 64L, 1L << 21)
      val next =
        if denseFit then math.max(16, Integer.highestOneBit((span + span / 4L + 16L).toInt) << 1)
        else if sampled > 0 && rows > 0 then
          val estimate = math.ceil(sample.count.toDouble * rows.toDouble / sampled.toDouble)
          val need = math.min(1L << 22, math.max(16L, (estimate * 10.0 / 7.0).toLong))
          math.max(cap, ColumnHash.nextPowerOfTwo(need.toInt))
        else cap
      if denseFit || next > cap then
        lastSlot = -1
        sides.foreach(_.reindex(Array.fill(cap)(-1), cap, next))
        cap = next
        keys = new Array[Long](cap)
        used = new Array[Boolean](cap)
        base = if denseFit then low - (cap - span) / 2L else 0L
        dense = denseFit

    private def slotOf(key: Long): Int =
      if (lastSlot >= 0 && key == lastKey) then lastSlot
      else
        val found =
          if (dense && (key - base < 0L || key - base >= cap)) then
            dense = false
            grow()
            if ((size + 1) * 10 > cap * 7) then grow()
            place(key)
          else if (dense) then
            val at = (key - base).toInt
            if (!used(at)) then
              used(at) = true
              keys(at) = key
              size += 1
            at
          else
            if ((size + 1) * 10 > cap * 7) then grow()
            place(key)
        lastKey = key
        lastSlot = found
        found

    private def place(key: Long): Int =
      var index = ColumnHash.mixLong(key) & (cap - 1)
      while (used(index) && keys(index) != key) {
        index = (index + 1) & (cap - 1)
      }
      if (!used(index)) then
        used(index) = true
        keys(index) = key
        size += 1
      index

    private def grow(): Unit =
      lastSlot = -1
      val oldCap = cap
      val oldKeys = keys
      val oldUsed = used
      val oldDistinct = distinctSets
      val mapping = new Array[Int](oldCap)
      Arrays.fill(mapping, -1)
      cap *= 2
      keys = new Array[Long](cap)
      used = new Array[Boolean](cap)
      if hasDistinct then distinctSets = new Array[LongSet](cap)
      size = 0
      var row = 0
      while (row < oldCap) {
        if (oldUsed(row)) then
          val mapped = place(oldKeys(row))
          mapping(row) = mapped
          if hasDistinct && oldDistinct(row) != null then distinctSets(mapped) = oldDistinct(row)
        row += 1
      }
      sides.foreach(_.reindex(mapping, oldCap, cap))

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
    batch.columns
      .lift(ordinal)
      .getOrElse(
        throw new IllegalArgumentException(s"column $ordinal outside width ${batch.columns.size}"),
      )

  private[columnar] def fieldKind(fields: Vector[ColumnField], ordinal: Int): ColumnKind =
    fields
      .lift(ordinal)
      .map(_.kind)
      .getOrElse(
        throw new IllegalArgumentException(s"column $ordinal outside ${fields.size} fields"),
      )
