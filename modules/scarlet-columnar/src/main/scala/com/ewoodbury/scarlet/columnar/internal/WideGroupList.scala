package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

import scala.annotation.tailrec

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Groups a key list and a measure list the one-key and two-key kernels do not run.
 *
 * Output order is first-seen. A null key is dropped. A null measure increments count and is
 * skipped by sum, min, and max. Present counts non-null values and is zero when none were present.
 * Empty keys are one group. Empty input of that group has a zero count and null measures. This
 * does not replace [[WideGroup]].
 *
 * One int, long, or string key whose measures include a float sum and that column's present count
 * stays on this order and skips the per-row cell vector. Count-only int, long, and string keys,
 * including several keys, hash in that same order and skip the cell vector. A bare float sum and
 * every other list still fold cells, so a later stable sort keeps the same ties.
 */
private[scarlet] object WideGroupList:

  def aggregate(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): (Vector[ColumnField], ColumnBatch) =
    DecimalKeys.of(batches, fields, keys ++ DecimalKeys.counted(measures)) match
      case Some(swap) =>
        val (at, list) = (keys.map(swap.at), swap.measures(measures))
        swap.restored(keys, grouped(swap.batches, swap.fields, at, list))
      case None => grouped(batches, fields, keys, measures)

  private def grouped(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): (Vector[ColumnField], ColumnBatch) =
    val out = GroupShape.output(fields, keys, measures).getOrElse {
      throw new IllegalArgumentException(
        s"columns $keys of ${fields.map(_.kind)} do not group",
      )
    }
    val ungrouped =
      if keys.isEmpty then WideUngrouped.aggregate(batches, fields, measures)
      else None
    ungrouped
      .orElse(averaged(batches, fields, keys, measures, out))
      .orElse(counted(batches, fields, keys, measures, out))
      .orElse(decimalKeyed(batches, fields, keys, measures, out))
      .orElse(multiKey(batches, fields, keys, measures, out))
      .getOrElse {
        val folded = GroupList.fold(
          fields,
          keys,
          measures,
          batches.flatMap(batch => read(batch, fields, keys, measures)),
        )
        (out, write(out, folded))
      }

  /**
   * First-seen count for int, long, and string keys. None leaves the cell fold: a measure, a
   * decimal, or any other kind stays there so its tie order does not move. A null key part folds
   * into its own group. No keys is one group whose count is the input row count, including zero.
   */
  private def counted(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
      out: Vector[ColumnField],
  ): Option[(Vector[ColumnField], ColumnBatch)] =
    if measures.nonEmpty then None
    else
      val kinds = keys.map(ordinal => fields.lift(ordinal).map(_.kind))
      if !kinds.forall(_.isDefined) then None
      else
        val flat = kinds.flatten
        val plain = flat.forall {
          case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Decimal(_, _) =>
            true
          case ColumnKind.Float64 | ColumnKind.Float32 | ColumnKind.Bool | ColumnKind.Date |
              ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
            false
        }
        val rows = batches.foldLeft(0) { (sum, batch) =>
          val next = sum + batch.length
          require(next >= sum, s"group input rows overflowed at $sum + ${batch.length}")
          next
        }
        if !plain || (rows > 0 && ColumnHash.tableSize(rows) <= rows) then None
        else Some(countRun(batches, keys, flat, out, rows))

  private def countRun(
      batches: Seq[ColumnBatch],
      keys: Vector[Int],
      kinds: Vector[ColumnKind],
      out: Vector[ColumnField],
      rows: Int,
  ): (Vector[ColumnField], ColumnBatch) =
    if keys.isEmpty then
      val count = new Array[Long](1)
      count(0) = rows.toLong
      val column = Int64Column.of(count, Validity.allValid(1), 1)
      (out, new ColumnBatch(Vector(column.logicalType), Vector(column), 1))
    else if rows == 0 then (out, emptyCount(out))
    else if keys.sizeIs == 1 && kinds.contains(ColumnKind.Utf8) then
      (out, CountTexts.count(batches, keys.foldLeft(0)(_ + _)))
    else
      val tags = kinds.map {
        case ColumnKind.Int32 => 1
        case ColumnKind.Int64 => 2
        case ColumnKind.Utf8 => 3
        case ColumnKind.Decimal(_, _) => 4
        case other =>
          throw new IllegalArgumentException(s"count group does not hash $other")
      }.toArray
      val table = new CountKeys(rows, keys.toArray, tags, kinds.toArray)
      batches.foreach(table.absorb)
      (out, table.emit(out))

  private def emptyCount(out: Vector[ColumnField]): ColumnBatch =
    val columns = out.map { field =>
      field.kind match
        case ColumnKind.Int32 =>
          Int32Column.of(new Array[Int](0), Validity.allValid(0), 0)
        case ColumnKind.Int64 =>
          Int64Column.of(new Array[Long](0), Validity.allValid(0), 0)
        case ColumnKind.Decimal(precision, scale) =>
          DecimalColumn.of(precision, scale, new Array[Long](0), Validity.allValid(0), 0)
        case ColumnKind.Utf8 => DictUtf8Column.allValid(new Array[String](0))
        case other =>
          throw new IllegalArgumentException(s"count group does not emit $other")
    }
    new ColumnBatch(columns.map(_.logicalType), columns, 0)

  /**
   * First-seen groups for one key and a float average. None leaves the cell fold, including a
   * second key, so that key's tie order does not move.
   */
  private def averaged(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
      out: Vector[ColumnField],
  ): Option[(Vector[ColumnField], ColumnBatch)] =
    if keys.size > 1 || measures.isEmpty then None
    else if measures.exists {
        case Measure.Distinct(_) => true
        case Measure.Sum(_) | Measure.Min(_) | Measure.Max(_) | Measure.Present(_) => false
      }
    then None
    else
      val sources = measures.map(_.source).distinct
      val kinds = sources.map(at => fields.lift(at).map(_.kind))
      val keyKind = keys.headOption.flatMap(at => fields.lift(at).map(_.kind))
      val known = kinds.forall(_.isDefined)
      val flat = kinds.flatten
      val float = flat.exists {
        case ColumnKind.Float64 | ColumnKind.Float32 => true
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Decimal(_, _) |
            ColumnKind.Bool | ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time |
            ColumnKind.Binary | ColumnKind.Uuid =>
          false
      }
      val measuresOk = flat.forall {
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Float32 |
            ColumnKind.Utf8 =>
          true
        case ColumnKind.Decimal(_, _) | ColumnKind.Bool | ColumnKind.Date | ColumnKind.Timestamp |
            ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
          false
      }
      val floatReady = sources.zip(flat).forall { (at, kind) =>
        kind match
          case ColumnKind.Float64 | ColumnKind.Float32 =>
            measures.contains(Measure.Sum(at)) && measures.contains(Measure.Present(at))
          case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Decimal(_, _) |
              ColumnKind.Bool | ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time |
              ColumnKind.Binary | ColumnKind.Uuid =>
            true
      }
      val noTextSum = !measures.exists {
        case Measure.Sum(at) => fields.lift(at).exists(_.kind == ColumnKind.Utf8)
        case Measure.Min(_) | Measure.Max(_) | Measure.Present(_) | Measure.Distinct(_) => false
      }
      val keyOk = keys.isEmpty || keyKind.exists {
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 => true
        case ColumnKind.Float64 | ColumnKind.Float32 | ColumnKind.Decimal(_, _) | ColumnKind.Bool |
            ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary |
            ColumnKind.Uuid =>
          false
      }
      if !known || !float || !measuresOk || !floatReady || !noTextSum || !keyOk then None
      else Some(run(batches, keys, measures, sources, flat, keyKind, out))

  private def run(
      batches: Seq[ColumnBatch],
      keys: Vector[Int],
      measures: Vector[Measure],
      sources: Vector[Int],
      kinds: Vector[ColumnKind],
      keyKind: Option[ColumnKind],
      out: Vector[ColumnField],
  ): (Vector[ColumnField], ColumnBatch) =
    val present = sources.map { at =>
      measures.exists {
        case Measure.Present(source) => source == at
        case Measure.Sum(_) | Measure.Min(_) | Measure.Max(_) | Measure.Distinct(_) => false
      }
    }
    val sides = kinds.zip(present).map((kind, keep) => new Measures(kind, keep)).toArray
    sides.lazyZip(sources).foreach { (side, source) =>
      side.restrict(
        measures.exists { case Measure.Sum(at) => at == source; case _ => false },
        measures.exists { case Measure.Min(at) => at == source; case _ => false },
        measures.exists { case Measure.Max(at) => at == source; case _ => false },
      )
    }
    val ordinals = sources.toArray
    val rows = batches.map(_.length).sum
    // Measures starts at 16 slots. A key hash is an index into that array, so grow it to the
    // key table before any row is noted.
    val width = ColumnHash.tableSize(math.max(rows, 1))
    if width != 16 then
      val blank = new Array[Int](16)
      Arrays.fill(blank, -1)
      sides.foreach(_.reindex(blank, 16, width))
    val keyAt = keys.headOption.getOrElse(-1)
    keyKind match
      case Some(ColumnKind.Int32) =>
        val table = new LongKeys(rows)
        absorbNumber(batches, keyAt, intKey = true, table, sides, ordinals)
        emit(out, Vector(intKey(table)), sides, table.slots, measures, sources)
      case Some(ColumnKind.Int64) =>
        val table = new LongKeys(rows)
        absorbNumber(batches, keyAt, intKey = false, table, sides, ordinals)
        emit(out, Vector(longKey(table)), sides, table.slots, measures, sources)
      case Some(ColumnKind.Utf8) =>
        val table = new TextKeys(rows)
        absorbText(batches, keyAt, table, sides, ordinals)
        emit(out, Vector(textKey(table)), sides, table.slots, measures, sources)
      case Some(ColumnKind.Decimal(precision, scale)) =>
        val table = new LongKeys(rows)
        absorbDecimal(batches, keyAt, table, sides, ordinals)
        emit(
          out,
          Vector(decimalKey(table, precision, scale)),
          sides,
          table.slots,
          measures,
          sources,
        )
      case Some(
            ColumnKind.Float64 | ColumnKind.Float32 | ColumnKind.Bool | ColumnKind.Date |
            ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid,
          ) | None =>
        absorbGlobal(batches, sides, ordinals)
        emit(out, Vector.empty, sides, Array(0), measures, sources)

  private def absorbNumber(
      batches: Seq[ColumnBatch],
      key: Int,
      intKey: Boolean,
      table: LongKeys,
      sides: Array[Measures],
      sources: Array[Int],
  ): Unit =
    batches.foreach { batch =>
      val rows = batch.length
      val slots = new Array[Int](rows)
      val words = WideGroup.columnAt(batch, key).validity.words
      if intKey then
        val values = WideGroup.intColumn(batch, key).values
        @tailrec
        def note(row: Int): Unit =
          if row < rows then
            slots(row) =
              if Validity.isSet(words, row) then table.slot(values(row).toLong)
              else table.nullSlot()
            note(row + 1)
        note(0)
      else
        val values = WideGroup.longColumn(batch, key).values
        @tailrec
        def note(row: Int): Unit =
          if row < rows then
            slots(row) =
              if Validity.isSet(words, row) then table.slot(values(row)) else table.nullSlot()
            note(row + 1)
        note(0)
      feed(sides, sources, batch, slots)
    }

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def absorbText(
      batches: Seq[ColumnBatch],
      key: Int,
      table: TextKeys,
      sides: Array[Measures],
      sources: Array[Int],
  ): Unit =
    var last = Array.empty[String]
    var mapped = Array.emptyIntArray
    batches.foreach { batch =>
      val column = WideGroupText.textColumn(batch, key)
      val dictionary = column.dictionary
      val codes = column.codes
      val words = column.validity.words
      val rows = batch.length
      if !(last eq dictionary) then
        last = dictionary
        mapped = new Array[Int](dictionary.length)
        Arrays.fill(mapped, -1)
      val slots = new Array[Int](rows)
      @tailrec
      def note(row: Int): Unit =
        if row < rows then
          if Validity.isSet(words, row) then
            val code = codes(row)
            val cached = mapped(code)
            slots(row) =
              if cached >= 0 then cached
              else
                val slot = table.slot(dictionary(code))
                mapped(code) = slot
                slot
          else slots(row) = table.nullSlot()
          note(row + 1)
      note(0)
      feed(sides, sources, batch, slots)
    }

  /** No key is one group. An empty input still emits it. */
  private def absorbGlobal(
      batches: Seq[ColumnBatch],
      sides: Array[Measures],
      sources: Array[Int],
  ): Unit =
    batches.foreach { batch =>
      feed(sides, sources, batch, new Array[Int](batch.length))
    }

  private def feed(
      sides: Array[Measures],
      sources: Array[Int],
      batch: ColumnBatch,
      slots: Array[Int],
  ): Unit =
    val tally = new SlotTally(slots, batch.length, sides.headOption.fold(0)(_.capacity))
    @tailrec
    def take(index: Int): Unit =
      if index < sides.length then
        sides(index).takeFound(batch, sources(index), slots, tally)
        take(index + 1)
    take(0)

  private def emit(
      out: Vector[ColumnField],
      keys: Vector[Column],
      sides: Array[Measures],
      slots: Array[Int],
      measures: Vector[Measure],
      sources: Vector[Int],
  ): (Vector[ColumnField], ColumnBatch) =
    val built = sides.map(_.columns(slots).toArray)
    val count = built(0)(0)
    val picked = measures.map { measure =>
      val side = sources.indexOf(measure.source)
      val at = measure match
        case Measure.Sum(_) => 1
        case Measure.Min(_) => 2
        case Measure.Max(_) => 3
        case Measure.Present(_) => 4
        case Measure.Distinct(_) =>
          throw new IllegalArgumentException("distinct is not an averaged group")
      built(side)(at)
    }
    val columns = keys ++ (count +: picked)
    (out, new ColumnBatch(columns.map(_.logicalType), columns, slots.length))

  private def intKey(table: LongKeys): Column =
    val values = table.ordered
    val narrow = new Array[Int](values.length)
    @tailrec
    def copy(row: Int): Unit =
      if row < values.length then
        narrow(row) = values(row).toInt
        copy(row + 1)
    copy(0)
    val validity =
      if (table.nullPosition < 0) then Validity.allValid(values.length)
      else Validity.pack(values.length, row => row != table.nullPosition)
    Int32Column.of(narrow, validity, values.length)

  private def longKey(table: LongKeys): Column =
    val values = table.ordered
    val validity =
      if (table.nullPosition < 0) then Validity.allValid(values.length)
      else Validity.pack(values.length, row => row != table.nullPosition)
    Int64Column.of(values, validity, values.length)

  private def textKey(table: TextKeys): Column =
    val ordered = table.ordered
    val out = new Array[String](ordered.length)
    // `out` starts all-null; the null group stays null and is absent.
    @tailrec
    def copy(row: Int): Unit =
      if row < ordered.length then
        if row != table.nullPosition then out(row) = ordered(row)
        copy(row + 1)
    copy(0)
    DictUtf8Column.fromIterable(out)

  /** One decimal key, hashed on its unscaled long, with sum, min, max, or present measures. */
  private def decimalKeyed(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
      out: Vector[ColumnField],
  ): Option[(Vector[ColumnField], ColumnBatch)] =
    val keyKind = keys.headOption.flatMap(at => fields.lift(at).map(_.kind))
    if keys.size != 1 || measures.isEmpty || !keyKind.exists {
        case ColumnKind.Decimal(_, _) => true
        case _ => false
      }
    then None
    else if measures.exists { case Measure.Distinct(_) => true; case _ => false } then None
    else
      val sources = measures.map(_.source).distinct
      val kinds = sources.map(at => fields.lift(at).map(_.kind))
      val flat = kinds.flatten
      val supported = kinds.forall(_.isDefined) && flat.forall {
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Float32 |
            ColumnKind.Utf8 | ColumnKind.Decimal(_, _) | ColumnKind.Date | ColumnKind.Timestamp |
            ColumnKind.Time =>
          true
        case ColumnKind.Bool | ColumnKind.Binary | ColumnKind.Uuid => false
      }
      val noTextSum = !measures.exists {
        case Measure.Sum(at) => fields.lift(at).exists(_.kind == ColumnKind.Utf8)
        case Measure.Min(_) | Measure.Max(_) | Measure.Present(_) | Measure.Distinct(_) => false
      }
      val floatReady = sources.zip(flat).forall { (at, kind) =>
        kind match
          case ColumnKind.Float64 | ColumnKind.Float32 =>
            measures.contains(Measure.Sum(at)) && measures.contains(Measure.Present(at))
          case _ => true
      }
      if supported && noTextSum && floatReady then
        Some(run(batches, keys, measures, sources, flat, keyKind, out))
      else None

  private def absorbDecimal(
      batches: Seq[ColumnBatch],
      key: Int,
      table: LongKeys,
      sides: Array[Measures],
      sources: Array[Int],
  ): Unit =
    batches.foreach { batch =>
      val column = WideGroup.columnAt(batch, key) match
        case decimal: DecimalColumn => decimal
        case other =>
          throw new IllegalArgumentException(s"decimal key $key is $other, expected Decimal")
      val rows = batch.length
      val slots = new Array[Int](rows)
      val words = column.validity.words
      val values = column.values
      @tailrec
      def note(row: Int): Unit =
        if row < rows then
          slots(row) =
            if Validity.isSet(words, row) then table.slot(values(row)) else table.nullSlot()
          note(row + 1)
      note(0)
      feed(sides, sources, batch, slots)
    }

  private def decimalKey(table: LongKeys, precision: Int, scale: Int): Column =
    val validity =
      if (table.nullPosition < 0) then Validity.allValid(table.ordered.length)
      else Validity.pack(table.ordered.length, row => row != table.nullPosition)
    DecimalColumn.of(precision, scale, table.ordered, validity, table.ordered.length)

  /**
   * Several keys with sum, min, max, present, or distinct measures, hashed on primitive arrays and
   * dictionary codes instead of folding cells one row at a time. None leaves the cell fold for a
   * key or measure kind the dense key table does not read.
   */
  private def multiKey(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
      out: Vector[ColumnField],
  ): Option[(Vector[ColumnField], ColumnBatch)] =
    val keyKinds = keys.map(at => fields.lift(at).map(_.kind))
    val tags = keyKinds.map {
      case Some(ColumnKind.Int32 | ColumnKind.Date) => Some(1)
      case Some(ColumnKind.Int64 | ColumnKind.Timestamp | ColumnKind.Time) => Some(2)
      case Some(ColumnKind.Utf8) => Some(3)
      case Some(ColumnKind.Decimal(_, _)) => Some(4)
      case _ => None
    }
    val rows = batches.map(_.length).sum
    if keys.size < 2 || measures.isEmpty || rows == 0 || !keyKinds.forall(_.isDefined) ||
      !tags.forall(_.isDefined)
    then None
    else
      val sources = measures.map(_.source).distinct
      val kinds = sources.map(at => fields.lift(at).map(_.kind))
      val flat = kinds.flatten
      val supported = kinds.forall(_.isDefined) && flat.forall {
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Float32 |
            ColumnKind.Utf8 | ColumnKind.Decimal(_, _) | ColumnKind.Date | ColumnKind.Timestamp |
            ColumnKind.Time =>
          true
        case ColumnKind.Bool | ColumnKind.Binary | ColumnKind.Uuid => false
      }
      val distinctOk = measures.forall {
        // A float distinct stays on the cell fold: `java.util.HashSet[Double]` treats NaN as
        // equal to itself and -0.0 as different from 0.0, while the fold's cells do the opposite.
        case Measure.Distinct(at) =>
          fields.lift(at).map(_.kind).exists {
            case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Decimal(_, _) |
                ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time =>
              true
            case _ => false
          }
        case _ => true
      }
      val noTextSum = !measures.exists {
        case Measure.Sum(at) => fields.lift(at).exists(_.kind == ColumnKind.Utf8)
        case Measure.Min(_) | Measure.Max(_) | Measure.Present(_) | Measure.Distinct(_) => false
      }
      val floatReady = sources.zip(flat).forall { (at, kind) =>
        kind match
          case ColumnKind.Float64 | ColumnKind.Float32 =>
            measures.contains(Measure.Sum(at)) && measures.contains(Measure.Present(at))
          case _ => true
      }
      if supported && distinctOk && noTextSum && floatReady then
        Some(runMulti(batches, fields, keys, measures, sources, flat, tags.flatten.toArray, out))
      else None

  private def runMulti(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
      sources: Vector[Int],
      kinds: Vector[ColumnKind],
      tags: Array[Int],
      out: Vector[ColumnField],
  ): (Vector[ColumnField], ColumnBatch) =
    val present = sources.map { at =>
      measures.exists {
        case Measure.Present(source) => source == at
        case Measure.Sum(_) | Measure.Min(_) | Measure.Max(_) | Measure.Distinct(_) => false
      }
    }
    val sides = kinds.zip(present).map((kind, keep) => new Measures(kind, keep)).toArray
    sources.zipWithIndex.foreach { (at, index) =>
      sides(index).restrict(
        measures.exists { case Measure.Sum(source) => source == at; case _ => false },
        measures.exists { case Measure.Min(source) => source == at; case _ => false },
        measures.exists { case Measure.Max(source) => source == at; case _ => false },
      )
    }
    val rows = batches.map(_.length).sum
    val initialCap = math.min(math.max(16, rows), 1024)
    if initialCap != 16 then
      val blank = new Array[Int](16)
      Arrays.fill(blank, -1)
      sides.foreach(_.reindex(blank, 16, initialCap))
    val distinctIndexes = measures.zipWithIndex.collect { case (Measure.Distinct(_), index) =>
      index
    }.toArray
    val distinctSets: Option[DistinctSets] =
      if distinctIndexes.isEmpty then None
      else Some(new DistinctSets(measures, sources, kinds, initialCap))
    val table = new MultiKeys(
      rows,
      keys.toArray,
      tags,
      keyKindsOf(fields, keys),
      initialCap,
      (oldCap, newCap) => {
        val identityMap = Array.tabulate(oldCap)(identity)
        sides.foreach(_.reindex(identityMap, oldCap, newCap))
        distinctSets.foreach(_.grow(newCap))
      },
    )
    val ordinals = sources.toArray
    batches.foreach { batch =>
      val slots = table.absorb(batch)
      feed(sides, ordinals, batch, slots)
      distinctSets.foreach(_.note(batch, slots))
    }
    val n = table.usedCount
    val dense = Array.tabulate(n)(identity)
    val built = sides.map(_.columns(dense).toArray)
    (out, multiEmit(table, out, built, measures, sources, distinctIndexes, distinctSets))

  private def keyKindsOf(fields: Vector[ColumnField], keys: Vector[Int]): Array[ColumnKind] = {
    val ordinals = keys.toArray
    Array.tabulate(ordinals.length)(at =>
      fields.lift(ordinals(at)).map(_.kind).getOrElse {
        throw new IllegalArgumentException(s"unknown key ordinal ${ordinals(at)}")
      },
    )
  }

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def multiEmit(
      table: MultiKeys,
      out: Vector[ColumnField],
      built: Array[Array[Column]],
      measures: Vector[Measure],
      sources: Vector[Int],
      distinctIndexes: Array[Int],
      distinctSets: Option[DistinctSets],
  ): ColumnBatch =
    val n = table.usedCount
    val columns = new Array[Column](out.length)
    table.writeKeys(columns, n, 0)
    columns(keysCount(table)) = built(0)(0)
    val measureOrdinals = measures.toArray
    var picked = 0
    var index = 0
    while index < measureOrdinals.length do
      val measure = measureOrdinals(index)
      val column =
        if distinctIndexes.contains(index) then
          Int64Column.of(
            distinctSets.fold(
              throw new IllegalArgumentException("distinct measure without distinct sets"),
            )(_.counts(distinctIndexes.indexOf(index), n)),
            Validity.allValid(n),
            n,
          )
        else
          val side = sources.indexOf(measure.source)
          val at = measure match
            case Measure.Sum(_) => 1
            case Measure.Min(_) => 2
            case Measure.Max(_) => 3
            case Measure.Present(_) => 4
            case Measure.Distinct(_) => -1
          built(side)(at)
      columns(keysCount(table) + 1 + picked) = column
      picked += 1
      index += 1
    val listed = columns.toVector
    new ColumnBatch(listed.map(_.logicalType), listed, n)

  private def keysCount(table: MultiKeys): Int = table.width
  private def read(
      batch: ColumnBatch,
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Vector[Vector[Cell]] =
    val used = keys.toSet ++ measures.map(_.source)
    Vector.tabulate(batch.length) { row =>
      fields.indices.map { ordinal =>
        if used.contains(ordinal) then WideBatch.cellAt(batch, fields, ordinal, row)
        else Cell.Null
      }.toVector
    }

  private def write(fields: Vector[ColumnField], rows: Vector[Vector[Cell]]): ColumnBatch =
    val inputs = fields.zipWithIndex.map { (field, ordinal) =>
      WideInput.ofCells(
        ColumnField(s"c$ordinal", field.kind),
        rows.map(row => row.lift(ordinal).getOrElse(Cell.Null)),
      )
    }
    WideBatch.encode(WideColumns(inputs))

  /** Open-addressed long keys. `ordered` is first-seen, not slot order. */
  private final class LongKeys(rows: Int):
    private val cap = ColumnHash.tableSize(math.max(rows, 1))
    private val mask = cap - 1
    private val keys = new Array[Long](cap)
    private val present = new Array[Boolean](cap)
    private val used = new Array[Boolean](cap)
    private val order = new Array[Long](cap)
    private val count = new Array[Int](1)
    private val nullIndex = Array.fill(1)(-1)
    private val nullOrder = Array.fill(1)(-1)

    def slot(key: Long): Int =
      @tailrec
      def probe(index: Int): Int =
        if used(index) && (!present(index) || keys(index) != key) then probe((index + 1) & mask)
        else index
      val index = probe(ColumnHash.mixLong(key) & mask)
      if !used(index) then
        used(index) = true
        present(index) = true
        keys(index) = key
        order(count(0)) = key
        count(0) += 1
      index

    /** The one slot for null keys, appended to `order` on first use. */
    def nullSlot(): Int =
      if (nullIndex(0) >= 0) then nullIndex(0)
      else
        @tailrec
        def firstFree(index: Int): Int =
          if used(index) then firstFree(index + 1) else index
        val index = firstFree(0)
        used(index) = true
        keys(index) = 0L
        nullOrder(0) = count(0)
        order(count(0)) = 0L
        count(0) += 1
        nullIndex(0) = index
        index

    def ordered: Array[Long] = Arrays.copyOf(order, count(0))

    /** The `order` position of the null group, or -1 when no null key was seen. */
    def nullPosition: Int = nullOrder(0)

    def slots: Array[Int] =
      val found = new Array[Int](count(0))
      @tailrec
      def copy(row: Int): Unit =
        if row < count(0) then
          found(row) = if (row == nullOrder(0)) then nullIndex(0) else find(order(row))
          copy(row + 1)
      copy(0)
      found

    private def find(key: Long): Int =
      @tailrec
      def walk(index: Int): Int =
        if !present(index) || keys(index) != key then walk((index + 1) & mask) else index
      walk(ColumnHash.mixLong(key) & mask)

  /** Open-addressed string keys. Equal strings from later batches join the first group. */
  private final class TextKeys(rows: Int):
    private val cap = ColumnHash.tableSize(math.max(rows, 1))
    private val mask = cap - 1
    private val texts = new Array[String](cap)
    private val hashes = new Array[Int](cap)
    private val present = new Array[Boolean](cap)
    private val used = new Array[Boolean](cap)
    private val order = new Array[String](cap)
    private val count = new Array[Int](1)
    private val nullIndex = Array.fill(1)(-1)
    private val nullOrder = Array.fill(1)(-1)

    def slot(text: String): Int =
      val hash = text.hashCode
      @tailrec
      def probe(index: Int): Int =
        if used(index) && (!present(index) || !(hashes(index) == hash && texts(index) == text))
        then probe((index + 1) & mask)
        else index
      val index = probe(ColumnHash.mixHash(hash) & mask)
      if !used(index) then
        used(index) = true
        present(index) = true
        hashes(index) = hash
        texts(index) = text
        order(count(0)) = text
        count(0) += 1
      index

    /** The one slot for null keys, appended to `order` on first use. */
    def nullSlot(): Int =
      if (nullIndex(0) >= 0) then nullIndex(0)
      else
        @tailrec
        def firstFree(index: Int): Int =
          if used(index) then firstFree(index + 1) else index
        val index = firstFree(0)
        used(index) = true
        texts(index) = ""
        nullOrder(0) = count(0)
        order(count(0)) = ""
        count(0) += 1
        nullIndex(0) = index
        index

    def ordered: Array[String] = Arrays.copyOf(order, count(0))

    /** The `order` position of the null group, or -1 when no null key was seen. */
    def nullPosition: Int = nullOrder(0)

    def slots: Array[Int] =
      val found = new Array[Int](count(0))
      @tailrec
      def copy(row: Int): Unit =
        if row < count(0) then
          found(row) = if (row == nullOrder(0)) then nullIndex(0) else find(order(row))
          copy(row + 1)
      copy(0)
      found

    private def find(text: String): Int =
      val hash = text.hashCode
      @tailrec
      def walk(index: Int): Int =
        if !present(index) || !(hashes(index) == hash && texts(index) == text) then
          walk((index + 1) & mask)
        else index
      walk(ColumnHash.mixHash(hash) & mask)

  /**
   * Open-addressed count of int, long, and string keys. Groups are dense and first-seen. The hash
   * table is at least twice the input rows, so a probe finds an empty slot.
   */
  private final class CountKeys(
      rows: Int,
      ordinals: Array[Int],
      tags: Array[Int],
      kinds: Array[ColumnKind],
  ):
    private val intTag = 1
    private val longTag = 2
    private val textTag = 3
    private val decimalTag = 4
    private val precisions = kinds.map {
      case ColumnKind.Decimal(precision, _) => precision
      case _ => 0
    }
    private val scales = kinds.map {
      case ColumnKind.Decimal(_, scale) => scale
      case _ => 0
    }
    private val width = ordinals.length
    private val cap = ColumnHash.tableSize(rows)
    private val mask = cap - 1
    private val slots = new Array[Int](cap)
    private val used = new Array[Int](1)
    private val counts = new Array[Long](rows)
    // A string key is the id its table gave the string, so rows and groups compare ids.
    private val texts = Array.fill(width)(DictUtf8Column.Words.empty)
    private val numbers = Array.fill(width)(new Array[Long](rows))
    private val presents = Array.fill(width)(new Array[Boolean](rows))
    private val scratchNum = new Array[Long](width)
    private val scratchPresent = new Array[Boolean](width)
    private val emptyInts = new Array[Int](0)
    private val emptyLongs = new Array[Long](0)
    private val emptyText = Texts.empty
    private val lastDict = Array.fill(width)(emptyText)
    private val lastIds = Array.fill(width)(emptyInts)

    def absorb(batch: ColumnBatch): Unit =
      val prepared = prepare(batch)
      note(prepared, batch.length, 0)

    def emit(out: Vector[ColumnField]): ColumnBatch =
      val n = used(0)
      require(out.length == width + 1, s"count output width ${out.length} is not ${width + 1}")
      checkFields(out, 0)
      val columns = new Array[Column](width + 1)
      writeKeys(columns, n, 0)
      val count = Arrays.copyOf(counts, n)
      columns(width) = Int64Column.of(count, Validity.allValid(n), n)
      val listed = columns.toVector
      new ColumnBatch(listed.map(_.logicalType), listed, n)

    @tailrec
    private def note(prepared: Prepared, live: Int, row: Int): Unit =
      if row < live then
        if load(prepared, row, 0) then place()
        note(prepared, live, row + 1)

    private def place(): Unit =
      val index = probe(mixParts(0, 0) & mask)
      val occupied = slots(index)
      if occupied == 0 then insert(index)
      else counts(occupied - 1) += 1L

    @tailrec
    private def probe(index: Int): Int =
      val occupied = slots(index)
      if occupied == 0 || sameGroup(occupied - 1, 0) then index
      else probe((index + 1) & mask)

    private def insert(index: Int): Unit =
      val group = used(0)
      copyParts(group, 0)
      counts(group) = 1L
      used(0) = group + 1
      slots(index) = group + 1

    @tailrec
    private def load(prepared: Prepared, row: Int, key: Int): Boolean =
      if key == width then true
      else
        val present = Validity.isSet(prepared.words(key), row)
        scratchPresent(key) = present
        if present then remember(prepared, row, key)
        else scratchNum(key) = 0L
        load(prepared, row, key + 1)

    private def remember(prepared: Prepared, row: Int, key: Int): Unit =
      if tags(key) == textTag then
        val code = prepared.codes(key)(row)
        val ids = prepared.ints(key)
        if ids(code) == 0 then
          val dictionary = prepared.dict(key)
          val hash = DictUtf8Column.hashAt(prepared.hashes(key), dictionary, code)
          ids(code) = texts(key).intern(dictionary, code, hash) + 1
        scratchNum(key) = ids(code).toLong
      else if tags(key) == intTag then scratchNum(key) = prepared.ints(key)(row).toLong
      else scratchNum(key) = prepared.longs(key)(row)

    @tailrec
    private def mixParts(key: Int, acc: Int): Int =
      if key == width then acc
      else
        val piece =
          if !scratchPresent(key) then ColumnHash.mixLong(Long.MinValue)
          else ColumnHash.mixLong(scratchNum(key))
        mixParts(key + 1, ColumnHash.mixHash(acc ^ piece))

    @tailrec
    private def sameGroup(group: Int, key: Int): Boolean =
      if key == width then true
      else if presents(key)(group) != scratchPresent(key) then false
      else if !scratchPresent(key) then sameGroup(group, key + 1)
      else if numbers(key)(group) != scratchNum(key) then false
      else sameGroup(group, key + 1)

    @tailrec
    private def copyParts(group: Int, key: Int): Unit =
      if key < width then
        presents(key)(group) = scratchPresent(key)
        numbers(key)(group) = scratchNum(key)
        copyParts(group, key + 1)

    private def prepare(batch: ColumnBatch): Prepared =
      val words = new Array[Array[Long]](width)
      val ints = new Array[Array[Int]](width)
      val longs = new Array[Array[Long]](width)
      val dict = new Array[Texts](width)
      val codes = new Array[Array[Int]](width)
      val hashes = new Array[Array[Int]](width)
      fill(batch, words, ints, longs, dict, codes, hashes, 0)
      new Prepared(words, ints, longs, dict, codes, hashes)

    @tailrec
    private def fill(
        batch: ColumnBatch,
        words: Array[Array[Long]],
        ints: Array[Array[Int]],
        longs: Array[Array[Long]],
        dict: Array[Texts],
        codes: Array[Array[Int]],
        hashes: Array[Array[Int]],
        key: Int,
    ): Unit =
      if key < width then
        words(key) = WideGroup.columnAt(batch, ordinals(key)).validity.words
        if tags(key) == intTag then
          ints(key) = WideGroup.intColumn(batch, ordinals(key)).values
          longs(key) = emptyLongs
          dict(key) = emptyText
          codes(key) = emptyInts
        else if tags(key) == longTag then
          ints(key) = emptyInts
          longs(key) = WideGroup.longColumn(batch, ordinals(key)).values
          dict(key) = emptyText
          codes(key) = emptyInts
        else if tags(key) == decimalTag then
          ints(key) = emptyInts
          longs(key) = WideGroup.columnAt(batch, ordinals(key)) match
            case decimal: DecimalColumn => decimal.values
            case other =>
              throw new IllegalArgumentException(s"count key $key is $other, expected Decimal")
          dict(key) = emptyText
          codes(key) = emptyInts
        else
          val text = WideGroupText.textColumn(batch, ordinals(key))
          // The id of each code used so far, zero for the rest. Ids never change, so batches over
          // one dictionary share them.
          if !(lastDict(key) eq text.texts) then
            lastDict(key) = text.texts
            lastIds(key) = CountTexts.freshIds(text, texts(key), batch.length)
          ints(key) = lastIds(key)
          longs(key) = emptyLongs
          dict(key) = text.texts
          codes(key) = text.codes
          hashes(key) = text.hashesFor(batch.length)
        fill(batch, words, ints, longs, dict, codes, hashes, key + 1)

    @tailrec
    private def checkFields(out: Vector[ColumnField], key: Int): Unit =
      if key < width then
        val kind = out.lift(key).map(_.kind).getOrElse {
          throw new IllegalArgumentException(s"count output missing key $key")
        }
        val ok =
          if tags(key) == intTag then kind == ColumnKind.Int32
          else if tags(key) == longTag then kind == ColumnKind.Int64
          else if tags(key) == decimalTag then
            kind == ColumnKind.Decimal(precisions(key), scales(key))
          else kind == ColumnKind.Utf8
        require(ok, s"count output $kind does not match key $key")
        checkFields(out, key + 1)
      else
        val kind = out.lift(width).map(_.kind).getOrElse {
          throw new IllegalArgumentException("count output missing the count")
        }
        require(kind == ColumnKind.Int64, "count output is not a long")

    @tailrec
    private def writeKeys(columns: Array[Column], n: Int, key: Int): Unit =
      if key < width then
        val validity = Validity.pack(n, row => presents(key)(row))
        columns(key) = if tags(key) == intTag then
          val values = new Array[Int](n)
          copyInts(key, values, n, 0)
          Int32Column.of(values, validity, n)
        else if tags(key) == longTag then
          Int64Column.of(Arrays.copyOf(numbers(key), n), validity, n)
        else if tags(key) == decimalTag then
          DecimalColumn.of(
            precisions(key),
            scales(key),
            Arrays.copyOf(numbers(key), n),
            validity,
            n,
          )
        else
          val codes = new Array[Int](n)
          copyIds(key, codes, n, 0)
          texts(key).column(codes, validity, n).fitted(2 * n)
        writeKeys(columns, n, key + 1)

    @tailrec
    private def copyIds(key: Int, into: Array[Int], n: Int, row: Int): Unit =
      if row < n then
        if presents(key)(row) then into(row) = numbers(key)(row).toInt - 1
        copyIds(key, into, n, row + 1)

    @tailrec
    private def copyInts(key: Int, into: Array[Int], n: Int, row: Int): Unit =
      if row < n then
        into(row) = numbers(key)(row).toInt
        copyInts(key, into, n, row + 1)

    private final class Prepared(
        val words: Array[Array[Long]],
        val ints: Array[Array[Int]],
        val longs: Array[Array[Long]],
        val dict: Array[Texts],
        val codes: Array[Array[Int]],
        val hashes: Array[Array[Int]],
    )
