package com.ewoodbury.scarlet.columnar

import java.util.Arrays

import com.ewoodbury.scarlet.columnar.WideGroup.{intColumn, longColumn}
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, WideAggregate}

/**
 * Groups two int or long columns and aggregates one numeric column.
 *
 * One pass over each batch. A null in either key is dropped. Measure nulls follow [[WideGroup]].
 * Output order is not a contract. This does not call `groupByKey`.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
object WideGroupPair:

  def aggregate(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      key: Int,
      key2: Int,
      measure: Int,
  ): (Vector[ColumnField], ColumnBatch) =
    val out = WideAggregate.output(fields, key, measure, Some(key2)).getOrElse {
      throw new IllegalArgumentException(
        s"columns $key, $key2, and $measure of ${fields.map(_.kind)} do not group",
      )
    }
    val sides = Vector(new WideGroup.Measures(fields(measure).kind))
    (out, listed(batches, fields, key, key2, Vector(measure), sides, Vector.empty))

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
    val table = new PairKeys(sides, fields(key).kind, fields(key2).kind)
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
        sides.indices.foreach { index =>
          sides(index).rows(batch, ordinals(index)) { row =>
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
      val keys = Vector(keyColumn(leftKind, out0, rows), keyColumn(rightKind, out1, rows))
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

  private final class KeyLongs(val values: Array[Long], val present: Array[Boolean])

  private def readKeys(batch: ColumnBatch, ordinal: Int, kind: ColumnKind): KeyLongs =
    val values = new Array[Long](batch.length)
    val present = new Array[Boolean](batch.length)
    kind match
      case ColumnKind.Int32 =>
        val column = intColumn(batch, ordinal)
        var row = 0
        while (row < batch.length) {
          val valid = column.isValid(row)
          present(row) = valid
          if (valid) then values(row) = column.values(row).toLong
          row += 1
        }
      case ColumnKind.Int64 =>
        val column = longColumn(batch, ordinal)
        var row = 0
        while (row < batch.length) {
          val valid = column.isValid(row)
          present(row) = valid
          if (valid) then values(row) = column.values(row)
          row += 1
        }
      case other =>
        throw new IllegalArgumentException(s"group key $other is not int or long")
    new KeyLongs(values, present)

  private def keyColumn(kind: ColumnKind, values: Array[Long], rows: Int): Column = kind match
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
    case other =>
      throw new IllegalArgumentException(s"group key $other is not int or long")
