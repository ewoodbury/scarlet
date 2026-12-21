package com.ewoodbury.scarlet.columnar

import java.util.{HashMap, HashSet}

import com.ewoodbury.scarlet.core.{BinaryBytes, Cell, ColumnField, ColumnKind}

import DistinctKernel.LongSet

/**
 * Exact distinct count of one int, long, string, date, timestamp, time, binary, or uuid column.
 *
 * Nulls are skipped. An empty string and an empty binary count. `"é"` and `"e\u0301"` stay
 * distinct because each string keeps one canonical id, not its batch-local dictionary code. Binary
 * compares by bytes and uuid by both halves. Empty input, and a column of only nulls, count as
 * zero. The grouped form is a second pass over the same batches: the group kernel is unchanged,
 * and each output row gains the size of that key's set. A binary or uuid group key keeps one null
 * group. There is no spill.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[scarlet] object WideDistinct:

  def count(batches: Seq[ColumnBatch], ordinal: Int, kind: ColumnKind): Long =
    kind match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp |
          ColumnKind.Time =>
        val seen = new LongSet(4)
        batches.foreach(batch => addLongs(seen, batch, ordinal, kind))
        seen.count
      case ColumnKind.Utf8 =>
        val seen = new StringSet
        val intern = new DictIntern
        batches.foreach(batch => addTexts(seen, intern, batch, ordinal))
        seen.count
      case ColumnKind.Binary =>
        val seen = new HashSet[BinaryBytes]()
        batches.foreach { batch =>
          val column = binaryColumn(batch, ordinal)
          var row = 0
          while row < batch.length do
            if column.isValid(row) then
              val _ = seen.add(
                BinaryBytes.ofStored(
                  java.util.Arrays.copyOfRange(
                    column.bytes,
                    column.offsets(row),
                    column.offsets(row + 1),
                  ),
                ),
              )
            row += 1
        }
        seen.size.toLong
      case ColumnKind.Uuid =>
        val seen = new HashSet[(Long, Long)]()
        batches.foreach { batch =>
          val column = uuidColumn(batch, ordinal)
          var row = 0
          while row < batch.length do
            if column.isValid(row) then
              val _ = seen.add((column.msbs(row), column.lssbs(row)))
            row += 1
        }
        seen.size.toLong
      case other =>
        throw new IllegalArgumentException(s"distinct of $other is not supported")

  /**
   * Appends the distinct count of `distinct` onto a finished group batch. Keys in that batch are
   * columns 0 and, when `key2` is set, 1. Input ordinals are the source columns.
   */
  def attach(
      grouped: ColumnBatch,
      inputs: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      key: Int,
      key2: Option[Int],
      distinct: Int,
  ): ColumnBatch =
    val keyKind = WideGroup.fieldKind(fields, key)
    val key2Kind = key2.map(WideGroup.fieldKind(fields, _))
    val kind = WideGroup.fieldKind(fields, distinct)
    if isWideKind(keyKind) || key2Kind.exists(isWideKind) || isWideKind(kind) then
      attachGeneric(grouped, inputs, fields, key, key2, distinct)
    else
      val groups = new Groups(keyKind, key2Kind, kind)
      inputs.foreach(batch => groups.observe(batch, key, key2, distinct))
      val counts = groups.counts(grouped)
      append(grouped, counts)

  private def isWideKind(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Binary | ColumnKind.Uuid => true
    case _ => false

  /** Binary and uuid keys or values fold through cell equality and hashing. */
  private def attachGeneric(
      grouped: ColumnBatch,
      inputs: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      key: Int,
      key2: Option[Int],
      distinct: Int,
  ): ColumnBatch =
    val keyOrdinals = key +: key2.toVector
    val keepNullKeys = keyOrdinals.exists { ordinal =>
      fields.lift(ordinal).exists(field => isWideKind(field.kind))
    }
    val sets = new HashMap[Vector[Cell], HashSet[Cell]]()
    inputs.foreach { batch =>
      var row = 0
      while row < batch.length do
        val keyCells = keyOrdinals.map(ordinal => WideBatch.cellAt(batch, fields, ordinal, row))
        if keepNullKeys || !keyCells.contains(Cell.Null) then
          val value = WideBatch.cellAt(batch, fields, distinct, row)
          if value != Cell.Null then
            val existing = sets.get(keyCells)
            val set =
              if existing == null then
                val created = new HashSet[Cell]()
                val _ = sets.put(keyCells, created)
                created
              else existing
            val _ = set.add(value)
        row += 1
    }
    val keyFields = keyOrdinals.map { ordinal =>
      fields.lift(ordinal).getOrElse {
        throw new IllegalArgumentException(s"column $ordinal outside width ${fields.size}")
      }
    }
    val counts = new Array[Long](grouped.length)
    var row = 0
    while row < grouped.length do
      val keyCells = Vector.tabulate(keyOrdinals.size) { ordinal =>
        WideBatch.cellAt(grouped, keyFields, ordinal, row)
      }
      val set = sets.get(keyCells)
      counts(row) = if set == null then 0L else set.size.toLong
      row += 1
    append(grouped, counts)

  private def addLongs(seen: LongSet, batch: ColumnBatch, ordinal: Int, kind: ColumnKind): Unit =
    val column = WideGroup.columnAt(batch, ordinal)
    var row = 0
    while row < batch.length do
      if column.isValid(row) then
        val value = kind match
          case ColumnKind.Int32 =>
            column match
              case ints: Int32Column => ints.values(row).toLong
              case other =>
                throw new IllegalStateException(
                  s"column $ordinal is ${other.logicalType}, expected Int32",
                )
          case ColumnKind.Date =>
            column match
              case dates: DateColumn => dates.values(row).toLong
              case other =>
                throw new IllegalStateException(
                  s"column $ordinal is ${other.logicalType}, expected Date",
                )
          case ColumnKind.Timestamp =>
            column match
              case stamps: TimestampColumn => stamps.values(row)
              case other =>
                throw new IllegalStateException(
                  s"column $ordinal is ${other.logicalType}, expected Timestamp",
                )
          case ColumnKind.Time =>
            column match
              case times: TimeColumn => times.values(row)
              case other =>
                throw new IllegalStateException(
                  s"column $ordinal is ${other.logicalType}, expected Time",
                )
          case _ =>
            column match
              case longs: Int64Column => longs.values(row)
              case other =>
                throw new IllegalStateException(
                  s"column $ordinal is ${other.logicalType}, expected Int64",
                )
        val _ = seen.add(value)
      row += 1

  private def addTexts(
      seen: StringSet,
      intern: DictIntern,
      batch: ColumnBatch,
      ordinal: Int,
  ): Unit =
    val column = textColumn(batch, ordinal)
    val mapped = DictCode.map(column, 0)(intern.idOf)
    val codes = column.codes
    val words = column.validity.words
    var row = 0
    while row < column.length do
      if Validity.isSet(words, row) then seen.addId(mapped(codes(row)))
      row += 1

  private def append(batch: ColumnBatch, values: Array[Long]): ColumnBatch =
    val column = Int64Column.of(values, Validity.allValid(batch.length), batch.length)
    val columns = batch.columns :+ column
    new ColumnBatch(batch.schema :+ column.logicalType, columns, batch.length)

  private def binaryColumn(batch: ColumnBatch, ordinal: Int): BinaryColumn =
    WideGroup.columnAt(batch, ordinal) match
      case column: BinaryColumn => column
      case other =>
        throw new IllegalStateException(
          s"column $ordinal is ${other.logicalType}, expected Binary",
        )

  private def uuidColumn(batch: ColumnBatch, ordinal: Int): UuidColumn =
    WideGroup.columnAt(batch, ordinal) match
      case column: UuidColumn => column
      case other =>
        throw new IllegalStateException(s"column $ordinal is ${other.logicalType}, expected Uuid")

  private def textColumn(batch: ColumnBatch, ordinal: Int): DictUtf8Column =
    WideGroup.columnAt(batch, ordinal) match
      case column: DictUtf8Column => column
      case other =>
        throw new IllegalStateException(s"column $ordinal is ${other.logicalType}, expected Utf8")

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private final class StringSet:
    private var cap = 16
    private var size = 0
    private var ids = new Array[Int](cap)
    private var used = new Array[Boolean](cap)

    def count: Long = size.toLong

    def addId(id: Int): Unit =
      if (size + 1) * 10 > cap * 7 then grow()
      place(id)

    private def place(id: Int): Unit =
      var index = mix(id.toLong) & (cap - 1)
      var steps = 0
      while steps < cap && used(index) && ids(index) != id do
        index = (index + 1) & (cap - 1)
        steps += 1
      if steps >= cap then throw new IllegalStateException("distinct table is full")
      if !used(index) then
        used(index) = true
        ids(index) = id
        size += 1

    private def grow(): Unit =
      val oldCap = cap
      val oldIds = ids
      val oldUsed = used
      cap *= 2
      ids = new Array[Int](cap)
      used = new Array[Boolean](cap)
      size = 0
      var row = 0
      while row < oldCap do
        if oldUsed(row) then place(oldIds(row))
        row += 1

  /** One set per group key. A missing distinct value leaves the key's count at zero. */
  @SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
  private final class Groups(
      leftKind: ColumnKind,
      rightKind: Option[ColumnKind],
      distinctKind: ColumnKind,
  ):
    private val leftText = leftKind == ColumnKind.Utf8
    private val two = rightKind.isDefined
    private val rightText = rightKind.contains(ColumnKind.Utf8)
    private val textual = distinctKind == ColumnKind.Utf8
    private val intern = new DictIntern
    private var cap = 16
    private var size = 0
    private var used = new Array[Boolean](cap)
    private var leftNum = new Array[Long](cap)
    private var rightNum = new Array[Long](cap)
    private var longs = new Array[LongSet](cap)
    private var texts = new Array[StringSet](cap)

    def observe(
        batch: ColumnBatch,
        key: Int,
        key2: Option[Int],
        distinct: Int,
    ): Unit =
      val keyCol = WideGroup.columnAt(batch, key)
      val key2Col = key2.map(ordinal => WideGroup.columnAt(batch, ordinal))
      val distinctCol = WideGroup.columnAt(batch, distinct)
      val leftIds =
        if leftText then DictCode.map(asUtf8(keyCol), 0)(intern.idOf) else Array.emptyIntArray
      val rightIds = key2Col match
        case Some(column) if rightText => DictCode.map(asUtf8(column), 0)(intern.idOf)
        case _ => Array.emptyIntArray
      val valueIds =
        if textual then DictCode.map(asUtf8(distinctCol), 0)(intern.idOf) else Array.emptyIntArray
      var row = 0
      while row < batch.length do
        if keyCol.isValid(row) && key2Col.forall(_.isValid(row)) then
          val slot = slotOf(
            numberOf(keyCol, leftIds, row, leftText),
            numberOfOpt(key2Col, rightIds, row),
          )
          if distinctCol.isValid(row) then addValue(slot, distinctCol, distinct, row, valueIds)
        row += 1

    def counts(grouped: ColumnBatch): Array[Long] =
      val rows = grouped.length
      val out = new Array[Long](rows)
      if size == 0 then out
      else
        val leftCol = WideGroup.columnAt(grouped, 0)
        val leftIds =
          if leftText then DictCode.map(asUtf8(leftCol), 0)(intern.idOf) else Array.emptyIntArray
        val rightCol = if two then Some(WideGroup.columnAt(grouped, 1)) else None
        val rightIds = rightCol match
          case Some(column) if rightText => DictCode.map(asUtf8(column), 0)(intern.idOf)
          case _ => Array.emptyIntArray
        var row = 0
        while row < rows do
          val slot = locate(
            numberOf(leftCol, leftIds, row, leftText),
            numberOfOpt(rightCol, rightIds, row),
            create = false,
          )
          out(row) = if slot < 0 then 0L else sizeAt(slot)
          row += 1
        out

    private def addValue(
        slot: Int,
        column: Column,
        distinct: Int,
        row: Int,
        valueIds: Array[Int],
    ): Unit =
      if textual then
        column match
          case text: DictUtf8Column => texts(slot).addId(valueIds(text.codes(row)))
          case other =>
            throw new IllegalStateException(
              s"column $distinct is ${other.logicalType}, expected Utf8",
            )
      else
        val value = distinctKind match
          case ColumnKind.Int32 =>
            column match
              case ints: Int32Column => ints.values(row).toLong
              case other =>
                throw new IllegalStateException(
                  s"column $distinct is ${other.logicalType}, expected Int32",
                )
          case ColumnKind.Int64 =>
            column match
              case longs: Int64Column => longs.values(row)
              case other =>
                throw new IllegalStateException(
                  s"column $distinct is ${other.logicalType}, expected Int64",
                )
          case ColumnKind.Date =>
            column match
              case dates: DateColumn => dates.values(row).toLong
              case other =>
                throw new IllegalStateException(
                  s"column $distinct is ${other.logicalType}, expected Date",
                )
          case ColumnKind.Timestamp =>
            column match
              case stamps: TimestampColumn => stamps.values(row)
              case other =>
                throw new IllegalStateException(
                  s"column $distinct is ${other.logicalType}, expected Timestamp",
                )
          case ColumnKind.Time =>
            column match
              case times: TimeColumn => times.values(row)
              case other =>
                throw new IllegalStateException(
                  s"column $distinct is ${other.logicalType}, expected Time",
                )
          case other =>
            throw new IllegalArgumentException(s"distinct of $other is not supported")
        val _ = longs(slot).add(value)

    private def sizeAt(slot: Int): Long =
      if textual then texts(slot).count else longs(slot).count

    private def slotOf(left: Long, right: Option[Long]): Int =
      if (size + 1) * 10 > cap * 7 then grow()
      locate(left, right, create = true)

    private def locate(left: Long, right: Option[Long], create: Boolean): Int =
      var index = mixKey(left, right) & (cap - 1)
      var steps = 0
      while steps < cap && used(index) && !same(index, left, right) do
        index = (index + 1) & (cap - 1)
        steps += 1
      if steps >= cap then
        if create then throw new IllegalStateException("distinct table is full")
        else -1
      else if used(index) then index
      else if !create then -1
      else
        used(index) = true
        leftNum(index) = left
        right.foreach(value => rightNum(index) = value)
        if textual then texts(index) = new StringSet else longs(index) = new LongSet(4)
        size += 1
        index

    private def same(index: Int, left: Long, right: Option[Long]): Boolean =
      val rightMatches = if !two then true else rightNum(index) == right.getOrElse(0L)
      leftNum(index) == left && rightMatches

    private def grow(): Unit =
      val oldCap = cap
      val oldUsed = used
      val oldLeftNum = leftNum
      val oldRightNum = rightNum
      val oldLongs = longs
      val oldTexts = texts
      cap *= 2
      size = 0
      used = new Array[Boolean](cap)
      leftNum = new Array[Long](cap)
      rightNum = new Array[Long](cap)
      longs = new Array[LongSet](cap)
      texts = new Array[StringSet](cap)
      var row = 0
      while row < oldCap do
        if oldUsed(row) then
          val slot = locate(
            oldLeftNum(row),
            if two then Some(oldRightNum(row)) else None,
            create = true,
          )
          if textual then texts(slot) = oldTexts(row) else longs(slot) = oldLongs(row)
        row += 1

    private def numberOf(column: Column, ids: Array[Int], row: Int, textualKey: Boolean): Long =
      if textualKey then ids(asUtf8(column).codes(row)).toLong else longOfColumn(column, row)

    private def numberOfOpt(column: Option[Column], ids: Array[Int], row: Int): Option[Long] =
      column.map(found => numberOf(found, ids, row, rightText))

    private def mixKey(left: Long, right: Option[Long]): Int =
      val rightHash = if two then mix(right.getOrElse(0L)) else 0
      mix(left) ^ Integer.rotateLeft(rightHash, 13)

  private def asUtf8(column: Column): DictUtf8Column = column match
    case found: DictUtf8Column => found
    case other =>
      throw new IllegalStateException(s"${other.logicalType} is not Utf8")

  private def longOfColumn(column: Column, row: Int): Long = column match
    case found: Int32Column => found.values(row).toLong
    case found: Int64Column => found.values(row)
    case found: DateColumn => found.values(row).toLong
    case found: TimestampColumn => found.values(row)
    case found: TimeColumn => found.values(row)
    case other =>
      throw new IllegalStateException(s"${other.logicalType} is not a numeric key")

  private def mix(key: Long): Int =
    val mixed = key * 0x9e3779b97f4a7c15L
    val folded = mixed ^ (mixed >>> 32)
    folded.toInt
