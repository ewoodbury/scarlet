package com.ewoodbury.scarlet.columnar

import java.util.Arrays

import com.ewoodbury.scarlet.core.*

/**
 * Groups a key list and a measure list the one-key and two-key kernels do not run.
 *
 * Output order is first-seen. A null key is dropped. A null measure increments count and is
 * skipped by sum, min, and max. Present counts non-null values and is zero when none were present.
 * Empty keys are one group. Empty input of that group has a zero count and null measures. This
 * does not replace [[WideGroup]].
 *
 * One int, long, or string key whose measures include a float sum and that column's present count
 * stays on this order and skips the per-row cell vector. A bare float sum, a second key, and every
 * other list still fold cells, so a later stable sort keeps the same ties.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object WideGroupList:

  def aggregate(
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
    averaged(batches, fields, keys, measures, out).getOrElse {
      val folded = GroupList.fold(
        fields,
        keys,
        measures,
        batches.flatMap(batch => read(batch, fields, keys, measures)),
      )
      (out, write(out, folded))
    }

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
    val sides = kinds.zip(present).map((kind, keep) => new WideGroup.Measures(kind, keep)).toArray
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
      case Some(
            ColumnKind.Float64 | ColumnKind.Float32 | ColumnKind.Decimal(_, _) | ColumnKind.Bool |
            ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary |
            ColumnKind.Uuid,
          ) | None =>
        absorbGlobal(batches, sides, ordinals)
        emit(out, Vector.empty, sides, Array(0), measures, sources)

  private def absorbNumber(
      batches: Seq[ColumnBatch],
      key: Int,
      intKey: Boolean,
      table: LongKeys,
      sides: Array[WideGroup.Measures],
      sources: Array[Int],
  ): Unit =
    batches.foreach { batch =>
      val rows = batch.length
      val slots = new Array[Int](rows)
      val words = WideGroup.columnAt(batch, key).validity.words
      if intKey then
        val values = WideGroup.intColumn(batch, key).values
        var row = 0
        while row < rows do
          slots(row) = if Validity.isSet(words, row) then table.slot(values(row).toLong) else -1
          row += 1
      else
        val values = WideGroup.longColumn(batch, key).values
        var row = 0
        while row < rows do
          slots(row) = if Validity.isSet(words, row) then table.slot(values(row)) else -1
          row += 1
      feed(sides, sources, batch, slots)
    }

  private def absorbText(
      batches: Seq[ColumnBatch],
      key: Int,
      table: TextKeys,
      sides: Array[WideGroup.Measures],
      sources: Array[Int],
  ): Unit =
    batches.foreach { batch =>
      val column = WideGroupText.textColumn(batch, key)
      val dictionary = column.dictionary
      val codes = column.codes
      val words = column.validity.words
      val rows = batch.length
      val mapped = new Array[Int](dictionary.length)
      Arrays.fill(mapped, -1)
      val slots = new Array[Int](rows)
      var row = 0
      while row < rows do
        if Validity.isSet(words, row) then
          val code = codes(row)
          var found = mapped(code)
          if found < 0 then
            found = table.slot(dictionary(code))
            mapped(code) = found
          slots(row) = found
        else slots(row) = -1
        row += 1
      feed(sides, sources, batch, slots)
    }

  /** No key is one group. An empty input still emits it. */
  private def absorbGlobal(
      batches: Seq[ColumnBatch],
      sides: Array[WideGroup.Measures],
      sources: Array[Int],
  ): Unit =
    batches.foreach { batch =>
      feed(sides, sources, batch, new Array[Int](batch.length))
    }

  private def feed(
      sides: Array[WideGroup.Measures],
      sources: Array[Int],
      batch: ColumnBatch,
      slots: Array[Int],
  ): Unit =
    var index = 0
    while index < sides.length do
      sides(index).take(batch, sources(index))(slots(_))
      index += 1

  private def emit(
      out: Vector[ColumnField],
      keys: Vector[Column],
      sides: Array[WideGroup.Measures],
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
    var row = 0
    while row < values.length do
      narrow(row) = values(row).toInt
      row += 1
    Int32Column.of(narrow, Validity.allValid(values.length), values.length)

  private def longKey(table: LongKeys): Column =
    val values = table.ordered
    Int64Column.of(values, Validity.allValid(values.length), values.length)

  private def textKey(table: TextKeys): Column =
    DictUtf8Column.fromNullable(table.ordered.iterator.map(Some(_)).toSeq)

  /** Cells the fold does not read stay null, so a bool or decimal beside the group is ignored. */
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
    private val used = new Array[Boolean](cap)
    private val order = new Array[Long](cap)
    private var size = 0

    def slot(key: Long): Int =
      var index = ColumnHash.mixLong(key) & mask
      while used(index) && keys(index) != key do index = (index + 1) & mask
      if !used(index) then
        used(index) = true
        keys(index) = key
        order(size) = key
        size += 1
      index

    def ordered: Array[Long] = Arrays.copyOf(order, size)

    def slots: Array[Int] =
      val found = new Array[Int](size)
      var row = 0
      while row < size do
        found(row) = find(order(row))
        row += 1
      found

    private def find(key: Long): Int =
      var index = ColumnHash.mixLong(key) & mask
      while keys(index) != key do index = (index + 1) & mask
      index

  /** Open-addressed string keys. Equal strings from later batches join the first group. */
  private final class TextKeys(rows: Int):
    private val cap = ColumnHash.tableSize(math.max(rows, 1))
    private val mask = cap - 1
    private val texts = new Array[String](cap)
    private val hashes = new Array[Int](cap)
    private val used = new Array[Boolean](cap)
    private val order = new Array[String](cap)
    private var size = 0

    def slot(text: String): Int =
      val hash = text.hashCode
      var index = ColumnHash.mixHash(hash) & mask
      while used(index) && !(hashes(index) == hash && texts(index) == text) do
        index = (index + 1) & mask
      if !used(index) then
        used(index) = true
        hashes(index) = hash
        texts(index) = text
        order(size) = text
        size += 1
      index

    def ordered: Array[String] = Arrays.copyOf(order, size)

    def slots: Array[Int] =
      val found = new Array[Int](size)
      var row = 0
      while row < size do
        found(row) = find(order(row))
        row += 1
      found

    private def find(text: String): Int =
      val hash = text.hashCode
      var index = ColumnHash.mixHash(hash) & mask
      while !(hashes(index) == hash && texts(index) == text) do index = (index + 1) & mask
      index
