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
  ): ColumnBatch =
    val table = new PairKeys(
      sides,
      WideGroup.fieldKind(fields, key),
      WideGroup.fieldKind(fields, key2),
    )
    table.absorb(batches, key, key2, ordinals)
    table.emit(picks)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private final class PairKeys(
      sides: Vector[Measures],
      leftKind: ColumnKind,
      rightKind: ColumnKind,
  ):
    private var cap = 16
    private var keys0 = new Array[Long](cap)
    private var keys1 = new Array[Long](cap)
    private var present0 = new Array[Boolean](cap)
    private var present1 = new Array[Boolean](cap)
    private var used = new Array[Boolean](cap)
    private var size = 0

    def absorb(batches: Seq[ColumnBatch], key: Int, key2: Int, ordinals: Vector[Int]): Unit =
      batches.foreach { batch =>
        val left = readKeys(batch, key, leftKind)
        val right = readKeys(batch, key2, rightKind)
        sides.lazyZip(ordinals).foreach { (side, ordinal) =>
          side.take(batch, ordinal) { row =>
            slotOf(
              left.values(row),
              right.values(row),
              left.present(row),
              right.present(row),
            )
          }
        }
      }

    def emit(picks: Vector[(Int, Int)]): ColumnBatch =
      val rows = size
      val out0 = new Array[Long](rows)
      val out1 = new Array[Long](rows)
      val presentOut0 = new Array[Boolean](rows)
      val presentOut1 = new Array[Boolean](rows)
      val slots = new Array[Int](rows)
      var cursor = 0
      var index = 0
      while (index < cap) {
        if (used(index)) then
          out0(cursor) = keys0(index)
          out1(cursor) = keys1(index)
          presentOut0(cursor) = present0(index)
          presentOut1(cursor) = present1(index)
          slots(cursor) = index
          cursor += 1
        index += 1
      }
      val none = Array.empty[String]
      val keys = Vector(
        keyColumn(leftKind, out0, none, rows, present = presentOut0),
        keyColumn(rightKind, out1, none, rows, present = presentOut1),
      )
      WideGroup.laid(keys, sides, slots, picks)

    private def slotOf(left: Long, right: Long, leftPresent: Boolean, rightPresent: Boolean): Int =
      if ((size + 1) * 10 > cap * 7) then grow()
      place(left, right, leftPresent, rightPresent)

    private def place(left: Long, right: Long, leftPresent: Boolean, rightPresent: Boolean): Int =
      var index = mix(left, right) & (cap - 1)
      while (
        used(index) && (keys0(index) != left || keys1(index) != right ||
          present0(index) != leftPresent || present1(index) != rightPresent)
      ) {
        index = (index + 1) & (cap - 1)
      }
      if (!used(index)) then
        used(index) = true
        keys0(index) = left
        keys1(index) = right
        present0(index) = leftPresent
        present1(index) = rightPresent
        size += 1
      index

    private def grow(): Unit =
      val oldCap = cap
      val old0 = keys0
      val old1 = keys1
      val oldPresent0 = present0
      val oldPresent1 = present1
      val oldUsed = used
      val mapping = new Array[Int](oldCap)
      Arrays.fill(mapping, -1)
      cap *= 2
      keys0 = new Array[Long](cap)
      keys1 = new Array[Long](cap)
      present0 = new Array[Boolean](cap)
      present1 = new Array[Boolean](cap)
      used = new Array[Boolean](cap)
      size = 0
      var row = 0
      while (row < oldCap) {
        if (oldUsed(row)) then
          mapping(row) = place(old0(row), old1(row), oldPresent0(row), oldPresent1(row))
        row += 1
      }
      sides.foreach(_.reindex(mapping, oldCap, cap))

    private def mix(left: Long, right: Long): Int =
      val mixed = (left * 0x9e3779b97f4a7c15L) ^ (right * 0xbf58476d1ce4e5b9L)
      val folded = mixed ^ (mixed >>> 32)
      folded.toInt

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
          if (valid) then texts(row) = column.dictionary(column.codes(row))
          row += 1
        }
      case ColumnKind.Int32 | ColumnKind.Date =>
        val column = intColumn(batch, ordinal)
        var row = 0
        while (row < batch.length) {
          val valid = column.isValid(row)
          present(row) = valid
          if (valid) then values(row) = column.values(row).toLong
          row += 1
        }
      case ColumnKind.Int64 | ColumnKind.Timestamp | ColumnKind.Time =>
        val column = longColumn(batch, ordinal)
        var row = 0
        while (row < batch.length) {
          val valid = column.isValid(row)
          present(row) = valid
          if (valid) then values(row) = column.values(row)
          row += 1
        }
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
