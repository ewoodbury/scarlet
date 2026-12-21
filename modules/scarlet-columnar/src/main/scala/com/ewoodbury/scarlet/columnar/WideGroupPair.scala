package com.ewoodbury.scarlet.columnar

import java.util.Arrays

import com.ewoodbury.scarlet.columnar.WideGroup.{intColumn, longColumn}
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * Groups two int or long columns and aggregates one numeric column.
 *
 * One pass over each batch. A null in either key is dropped. Measure nulls follow [[WideGroup]].
 * Output order is not a contract. This does not call `groupByKey`.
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
      sides: Vector[WideGroup.Measures],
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
      sides: Vector[WideGroup.Measures],
      leftKind: ColumnKind,
      rightKind: ColumnKind,
  ):
    private var cap = 16
    private var keys0 = new Array[Long](cap)
    private var keys1 = new Array[Long](cap)
    private var used = new Array[Boolean](cap)
    private var size = 0

    def absorb(batches: Seq[ColumnBatch], key: Int, key2: Int, ordinals: Vector[Int]): Unit =
      batches.foreach { batch =>
        val left = readKeys(batch, key, leftKind)
        val right = readKeys(batch, key2, rightKind)
        sides.lazyZip(ordinals).foreach { (side, ordinal) =>
          side.rows(batch, ordinal) { row =>
            if (left.present(row) && right.present(row)) then
              slotOf(left.values(row), right.values(row))
            else -1
          }
        }
      }

    def emit(picks: Vector[(Int, Int)]): ColumnBatch =
      val rows = size
      val out0 = new Array[Long](rows)
      val out1 = new Array[Long](rows)
      val slots = new Array[Int](rows)
      var cursor = 0
      var index = 0
      while (index < cap) {
        if (used(index)) then
          out0(cursor) = keys0(index)
          out1(cursor) = keys1(index)
          slots(cursor) = index
          cursor += 1
        index += 1
      }
      val none = Array.empty[String]
      val keys =
        Vector(keyColumn(leftKind, out0, none, rows), keyColumn(rightKind, out1, none, rows))
      WideGroup.laid(keys, sides, slots, picks)

    private def slotOf(left: Long, right: Long): Int =
      if ((size + 1) * 10 > cap * 7) then grow()
      place(left, right)

    private def place(left: Long, right: Long): Int =
      var index = mix(left, right) & (cap - 1)
      while (used(index) && (keys0(index) != left || keys1(index) != right)) {
        index = (index + 1) & (cap - 1)
      }
      if (!used(index)) then
        used(index) = true
        keys0(index) = left
        keys1(index) = right
        size += 1
      index

    private def grow(): Unit =
      val oldCap = cap
      val old0 = keys0
      val old1 = keys1
      val oldUsed = used
      val mapping = new Array[Int](oldCap)
      Arrays.fill(mapping, -1)
      cap *= 2
      keys0 = new Array[Long](cap)
      keys1 = new Array[Long](cap)
      used = new Array[Boolean](cap)
      size = 0
      var row = 0
      while (row < oldCap) {
        if (oldUsed(row)) then mapping(row) = place(old0(row), old1(row))
        row += 1
      }
      sides.foreach(_.reindex(mapping, oldCap, cap))

    private def mix(left: Long, right: Long): Int =
      val mixed = (left * 0x9e3779b97f4a7c15L) ^ (right * 0xbf58476d1ce4e5b9L)
      val folded = mixed ^ (mixed >>> 32)
      folded.toInt

  /** One key column of a batch: longs, or strings for a string key, and which rows are set. */
  private[columnar] final class KeyLongs(
      val values: Array[Long],
      val texts: Array[String],
      val present: Array[Boolean],
  )

  private[columnar] def readKeys(batch: ColumnBatch, ordinal: Int, kind: ColumnKind): KeyLongs =
    val values = new Array[Long](batch.length)
    val texts =
      if (kind == ColumnKind.Utf8) then new Array[String](batch.length) else Array.empty[String]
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
      case other =>
        throw new IllegalArgumentException(
          s"group key $other is not int, long, string, date, timestamp, or time",
        )
    new KeyLongs(values, texts, present)

  /** All-valid key column of `kind` from the first `rows` longs, or the strings. */
  private[columnar] def keyColumn(
      kind: ColumnKind,
      values: Array[Long],
      texts: Array[String],
      rows: Int,
  ): Column = kind match
    case ColumnKind.Utf8 => DictUtf8Column.allValid(texts)
    case ColumnKind.Int32 =>
      val ints = new Array[Int](rows)
      var row = 0
      while (row < rows) {
        ints(row) = values(row).toInt
        row += 1
      }
      Int32Column.of(ints, Validity.allValid(rows), rows)
    case ColumnKind.Int64 =>
      Int64Column.of(values, Validity.allValid(rows), rows)
    case ColumnKind.Date =>
      val days = new Array[Int](rows)
      var day = 0
      while (day < rows) {
        days(day) = values(day).toInt
        day += 1
      }
      DateColumn.of(days, Validity.allValid(rows), rows)
    case ColumnKind.Timestamp =>
      TimestampColumn.of(values, Validity.allValid(rows), rows)
    case ColumnKind.Time =>
      TimeColumn.of(values, Validity.allValid(rows), rows)
    case other =>
      throw new IllegalArgumentException(
        s"group key $other is not int, long, string, date, timestamp, or time",
      )
