package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

import com.ewoodbury.scarlet.columnar.internal.WideGroup.{intColumn, longColumn}
import com.ewoodbury.scarlet.core.{BinaryBytes, ColumnField, ColumnKind}

/**
 * Groups two int or long columns and aggregates one numeric column, and reads any single group key
 * column, including binary and uuid, for [[WideGroupText]]'s multi-key table.
 *
 * One pass over each batch. A null in either key folds into the group for that key pair, with the
 * null component emitted as null. Measure nulls follow [[WideGroup]]. Output order is not a
 * contract. This does not call `groupByKey`.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object WideGroupPair:

  /** Two int or long keys: the columns [[WideGroup.laid]] writes, after both keys. */
  private[columnar] def listed(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      key: Int,
      key2: Int,
      ordinals: Vector[Int],
      sides: Vector[Measures],
      picks: Vector[(Int, Int)],
      top: Option[GroupTop],
  ): ColumnBatch =
    val table = new PairKeys(
      sides,
      WideGroup.fieldKind(fields, key),
      WideGroup.fieldKind(fields, key2),
    )
    table.absorb(batches, key, key2, ordinals)
    table.emit(picks, top)

  /** The values of one key column. `present` is empty when no row is null. */
  private def pairKey(batch: ColumnBatch, ordinal: Int, kind: ColumnKind): KeyLongs =
    WideGroup.columnAt(batch, ordinal) match
      case column: Int64Column if Validity.livePresent(column.validity, batch.length) =>
        new KeyLongs(column.values, Array.empty[String], Array.emptyBooleanArray)
      case column =>
        val read = readKeys(batch, ordinal, kind)
        if Validity.livePresent(column.validity, batch.length) then
          new KeyLongs(read.values, read.texts, Array.emptyBooleanArray)
        else read

  /**
   * Groups are numbered as they are first seen, and every group array is indexed by that number.
   * `index` is an open-addressed table of the number and the top half of the key's hash, so most
   * probes read nothing else, and growing it moves no key and no measure.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private final class PairKeys(
      sides: Vector[Measures],
      leftKind: ColumnKind,
      rightKind: ColumnKind,
  ):
    Measures.share(sides)
    private var index = new Array[Long](32)
    private var groups = 16
    // Both keys of a group side by side, so that comparing them reads one place.
    private var keys = new Array[Long](groups * 2)
    // Bit 0 is a present first key and bit 1 a present second key.
    private var flags = new Array[Byte](groups)
    // Whether some group has a null key. Until then no flag has to be read.
    private var nulls = false
    private var size = 0

    def absorb(batches: Seq[ColumnBatch], key: Int, key2: Int, ordinals: Vector[Int]): Unit =
      val rows = batches.foldLeft(0L)(_ + _.length)
      reserve(math.min(rows, FirstGroups).toInt)
      var slots = Array.emptyIntArray
      var left = rows
      batches.foreach { batch =>
        val first = pairKey(batch, key, leftKind)
        val second = pairKey(batch, key2, rightKind)
        if slots.length < batch.length then slots = new Array[Int](batch.length)
        var from = 0
        while from < batch.length do
          val until = math.min(batch.length, from + StretchRows)
          val before = size
          find(first, second, slots, from, until)
          left -= until - from
          // Nearly every row was a new group, so the rows still to come will be too.
          if (size - before) * 8L >= (until - from) * 7L && size + (until - from) > groups then
            reserve(math.min(size + left, Int.MaxValue.toLong >>> 3).toInt)
          from = until
        Measures.takeFound(sides, ordinals, batch, slots)
      }

    private def find(
        left: KeyLongs,
        right: KeyLongs,
        slots: Array[Int],
        from: Int,
        until: Int,
    ): Unit =
      val (values0, values1) = (left.values, right.values)
      if left.present.isEmpty && right.present.isEmpty then
        // Rows of one group often come one after another.
        var last = -1
        var last0 = 0L
        var last1 = 0L
        var row = from
        while row < until do
          val (value0, value1) = (values0(row), values1(row))
          if last < 0 || value0 != last0 || value1 != last1 then
            last = slotOf(value0, value1, 3)
            last0 = value0
            last1 = value1
          slots(row) = last
          row += 1
      else
        var row = from
        while row < until do
          val first = if left.present.isEmpty || left.present(row) then 1 else 0
          val second = if right.present.isEmpty || right.present(row) then 2 else 0
          slots(row) = slotOf(values0(row), values1(row), first | second)
          row += 1

    def emit(picks: Vector[(Int, Int)], top: Option[GroupTop]): ColumnBatch =
      GroupTop.prefix(top, size, 2, sides, picks).fold(emitAll(picks))(emitSome(_, picks))

    private def emitSome(slots: Array[Int], picks: Vector[(Int, Int)]): ColumnBatch =
      def column(kind: ColumnKind, at: Int): Column =
        val values = slots.map(slot => keys(slot * 2 + at))
        val present =
          if nulls then slots.map(slot => (flags(slot) & (1 << at)) != 0)
          else Array.emptyBooleanArray
        keyColumn(kind, values, Array.empty[String], slots.length, present = present)
      WideGroup.laid(Vector(column(leftKind, 0), column(rightKind, 1)), sides, slots, picks)

    private def emitAll(picks: Vector[(Int, Int)]): ColumnBatch =
      val none = Array.empty[String]
      def column(kind: ColumnKind, at: Int): Column =
        val values = new Array[Long](size)
        val present = if nulls then new Array[Boolean](size) else Array.emptyBooleanArray
        var row = 0
        while row < size do
          values(row) = keys(row * 2 + at)
          row += 1
        row = 0
        while row < present.length do
          present(row) = (flags(row) & (1 << at)) != 0
          row += 1
        keyColumn(kind, values, none, size, present = present)
      WideGroup.laidPrefix(
        Vector(column(leftKind, 0), column(rightKind, 1)),
        sides,
        size,
        picks,
      )

    private def slotOf(left: Long, right: Long, present: Int): Int =
      val hash = mix(left, right)
      val mask = index.length - 1
      var at = hash.toInt & mask
      var entry = index(at)
      while entry != 0L && !(((entry ^ hash) & TagBits) == 0L &&
          same((entry & GroupBits).toInt - 1, left, right, present))
      do
        at = (at + 1) & mask
        entry = index(at)
      if entry != 0L then (entry & GroupBits).toInt - 1
      else
        val group = size
        if group == groups then reserve(group + 1)
        size += 1
        keys(group * 2) = left
        keys(group * 2 + 1) = right
        flags(group) = present.toByte
        if present != 3 then nulls = true
        // `reserve` can move the index, and the group is not in it yet.
        if index.length - 1 != mask then at = freeSlot(hash)
        index(at) = (hash & TagBits) | size.toLong
        group

    private def same(group: Int, left: Long, right: Long, present: Int): Boolean =
      keys(group * 2) == left && keys(group * 2 + 1) == right &&
        (if nulls then flags(group) == present else present == 3)

    /** Room for `wanted` groups, at least doubling, in an index that stays under half full. */
    private def reserve(wanted: Int): Unit =
      if wanted > groups then
        groups = math.max(wanted, Math.multiplyExact(groups, 2))
        keys = Arrays.copyOf(keys, Math.multiplyExact(groups, 2))
        flags = Arrays.copyOf(flags, groups)
        index = new Array[Long](slotsFor(groups))
        refill()
      sides.foreach(_.resizeTo(groups))

    private def refill(): Unit =
      var group = 0
      while group < size do
        val hash = mix(keys(group * 2), keys(group * 2 + 1))
        index(freeSlot(hash)) = (hash & TagBits) | (group + 1).toLong
        group += 1

    private def freeSlot(hash: Long): Int =
      val mask = index.length - 1
      var at = hash.toInt & mask
      while index(at) != 0L do at = (at + 1) & mask
      at

    /** The low half picks the slot and the high half is the tag. */
    private def mix(left: Long, right: Long): Long =
      val mixed = (left * 0x9e3779b97f4a7c15L) ^ (right * 0xbf58476d1ce4e5b9L)
      val folded = (mixed ^ (mixed >>> 32)) * 0x94d049bb133111ebL
      folded ^ (folded >>> 29)

  private val TagBits = 0xffffffff00000000L
  private val GroupBits = 0xffffffffL

  /** The most groups given room before any row is read. */
  private val FirstGroups = 1L << 14

  /** Rows read between two looks at how many of them were new groups. */
  private val StretchRows = 1 << 13

  /** A power of two that keeps `groups` groups under half full. */
  private def slotsFor(groups: Int): Int =
    Integer.highestOneBit(math.max(groups, 16) * 2 - 1) << 1

  /**
   * One key column of a batch: longs (msb for a uuid), seconds (lsb for a uuid), strings for a
   * string key, binary values for a binary key, and which rows are set.
   */
  private[columnar] final class KeyLongs(
      val values: Array[Long],
      val texts: Array[String],
      val present: Array[Boolean],
      val seconds: Array[Long] = Array.emptyLongArray,
      val binaries: Array[BinaryBytes] = Array.empty[BinaryBytes],
  )

  private def readInts(
      from: Array[Int],
      words: Array[Long],
      values: Array[Long],
      present: Array[Boolean],
  ): Unit =
    var row = 0
    while row < values.length do
      val valid = Validity.isSet(words, row)
      present(row) = valid
      if valid then values(row) = from(row).toLong
      row += 1

  private def readLongs(
      from: Array[Long],
      words: Array[Long],
      values: Array[Long],
      present: Array[Boolean],
  ): Unit =
    var row = 0
    while row < values.length do
      val valid = Validity.isSet(words, row)
      present(row) = valid
      if valid then values(row) = from(row)
      row += 1

  private[columnar] def readKeys(batch: ColumnBatch, ordinal: Int, kind: ColumnKind): KeyLongs =
    val values = new Array[Long](batch.length)
    val texts =
      if (kind == ColumnKind.Utf8) then new Array[String](batch.length) else Array.empty[String]
    val seconds =
      if (kind == ColumnKind.Uuid) then new Array[Long](batch.length) else Array.emptyLongArray
    val binaries =
      if (kind == ColumnKind.Binary) then new Array[BinaryBytes](batch.length)
      else Array.empty[BinaryBytes]
    val present = new Array[Boolean](batch.length)
    kind match
      case ColumnKind.Utf8 =>
        val column = WideGroupText.textColumn(batch, ordinal)
        var row = 0
        while (row < batch.length) {
          val valid = column.isValid(row)
          present(row) = valid
          if (valid) then texts(row) = column.texts(column.codes(row))
          row += 1
        }
      case ColumnKind.Int32 | ColumnKind.Date =>
        val column = intColumn(batch, ordinal)
        readInts(column.values, column.validity.words, values, present)
      case ColumnKind.Int64 | ColumnKind.Timestamp | ColumnKind.Time =>
        val column = longColumn(batch, ordinal)
        readLongs(column.values, column.validity.words, values, present)
      case ColumnKind.Decimal(_, _) =>
        val column = WideGroup.columnAt(batch, ordinal) match
          case found: DecimalColumn => found
          case other =>
            throw new IllegalStateException(
              s"column $ordinal is ${other.logicalType}, expected Decimal",
            )
        readLongs(column.values, column.validity.words, values, present)
      case ColumnKind.Binary =>
        val column = WideGroup.columnAt(batch, ordinal) match
          case found: BinaryColumn => found
          case other =>
            throw new IllegalStateException(
              s"column $ordinal is ${other.logicalType}, expected Binary",
            )
        var row = 0
        while (row < batch.length) {
          val valid = column.isValid(row)
          present(row) = valid
          if (valid) then
            binaries(row) = BinaryBytes.ofStored(
              Arrays.copyOfRange(column.bytes, column.offsets(row), column.offsets(row + 1)),
            )
          row += 1
        }
      case ColumnKind.Uuid =>
        val column = WideGroup.columnAt(batch, ordinal) match
          case found: UuidColumn => found
          case other =>
            throw new IllegalStateException(
              s"column $ordinal is ${other.logicalType}, expected Uuid",
            )
        var row = 0
        while (row < batch.length) {
          val valid = column.isValid(row)
          present(row) = valid
          if (valid) then
            values(row) = column.msbs(row)
            seconds(row) = column.lssbs(row)
          row += 1
        }
      case other =>
        throw new IllegalArgumentException(
          s"group key $other is not int, long, string, date, timestamp, time, binary, or uuid",
        )
    new KeyLongs(values, texts, present, seconds, binaries)

  /**
   * All-valid key column of `kind` from the first `rows` longs (or uuid halves), strings, or
   * binaries.
   */
  private[columnar] def keyColumn(
      kind: ColumnKind,
      values: Array[Long],
      texts: Array[String],
      rows: Int,
      seconds: Array[Long] = Array.emptyLongArray,
      binaries: Array[BinaryBytes] = Array.empty[BinaryBytes],
      present: Array[Boolean] = Array.emptyBooleanArray,
  ): Column =
    def intsOf(longs: Array[Long], count: Int): Array[Int] =
      val ints = new Array[Int](count)
      var row = 0
      while (row < count) {
        ints(row) = longs(row).toInt
        row += 1
      }
      ints
    val nullable = present.length == rows
    def validity: Validity =
      if nullable then Validity.pack(rows, row => present(row)) else Validity.allValid(rows)
    def isPresent(row: Int): Boolean = !nullable || present(row)
    kind match
      case ColumnKind.Utf8 =>
        if nullable then
          val out = new Array[String](rows)
          var row = 0
          while (row < rows) {
            if (present(row)) then out(row) = texts(row)
            row += 1
          }
          DictUtf8Column.fromIterable(out)
        else DictUtf8Column.allValid(texts)
      case ColumnKind.Int32 => Int32Column.of(intsOf(values, rows), validity, rows)
      case ColumnKind.Int64 =>
        Int64Column.of(values, validity, rows)
      case ColumnKind.Date => DateColumn.of(intsOf(values, rows), validity, rows)
      case ColumnKind.Timestamp =>
        TimestampColumn.of(values, validity, rows)
      case ColumnKind.Time =>
        TimeColumn.of(values, validity, rows)
      case ColumnKind.Decimal(precision, scale) =>
        DecimalColumn.of(precision, scale, values, validity, rows)
      case ColumnKind.Binary =>
        val offsets = new Array[Int](rows + 1)
        var total = 0
        var row = 0
        while row < rows do
          if isPresent(row) then total += binaries(row).length
          offsets(row + 1) = total
          row += 1
        val bytes = new Array[Byte](total)
        var at = 0
        row = 0
        while row < rows do
          if isPresent(row) then
            binaries(row).copyInto(bytes, at)
            at += binaries(row).length
          row += 1
        BinaryColumn.of(offsets, bytes, validity, rows)
      case ColumnKind.Uuid =>
        UuidColumn.of(values, seconds, validity, rows)
      case other =>
        throw new IllegalArgumentException(
          s"group key $other is not int, long, string, date, timestamp, time, binary, or uuid",
        )
