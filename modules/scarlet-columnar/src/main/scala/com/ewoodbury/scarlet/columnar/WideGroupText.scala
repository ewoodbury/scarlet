package com.ewoodbury.scarlet.columnar

import java.util.Arrays

import com.ewoodbury.scarlet.columnar.WideGroup.{columnAt, intColumn, longColumn}
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, WideAggregate}

/**
 * Groups when one key is a string.
 *
 * The hash is of the string contents, so two batches group together even when their dictionary
 * codes differ. A null key is dropped. An empty string is a key. Measure nulls follow
 * [[WideGroup]]. Output order is not a contract.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
object WideGroupText:

  def aggregate(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      key: Int,
      measure: Int,
      key2: Option[Int],
  ): (Vector[ColumnField], ColumnBatch) =
    val out = WideAggregate.output(fields, key, measure, key2).getOrElse {
      throw new IllegalArgumentException(
        s"columns $key, $key2, and $measure of ${fields.map(_.kind)} do not group",
      )
    }
    val batch = key2 match
      case None =>
        listed(batches, key, Vector(measure), Vector(new WideGroup.Measures(fields(measure).kind)), Vector.empty)
      case Some(second) =>
        val sides = Vector(new WideGroup.Measures(fields(measure).kind))
        listedPair(batches, fields, key, second, Vector(measure), sides, Vector.empty)
    (out, batch)

  /** One string key: the columns [[WideGroup.laid]] writes for `ordinals`, after the key. */
  private[columnar] def listed(
      batches: Seq[ColumnBatch],
      key: Int,
      ordinals: Vector[Int],
      sides: Vector[WideGroup.Measures],
      picks: Vector[(Int, Int)],
  ): ColumnBatch =
    val table = new TextKeys(sides)
    table.absorb(batches, key, ordinals)
    table.emit(picks)

  /** Two keys, at least one a string: the columns [[WideGroup.laid]] writes, after both keys. */
  private[columnar] def listedPair(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      key: Int,
      key2: Int,
      ordinals: Vector[Int],
      sides: Vector[WideGroup.Measures],
      picks: Vector[(Int, Int)],
  ): ColumnBatch =
    val table = new MixedKeys(sides, fields(key).kind, fields(key2).kind)
    table.absorb(batches, key, key2, ordinals)
    table.emit(picks)

  private final class TextKeys(sides: Vector[WideGroup.Measures]):
    private var cap = 16
    private var keys = new Array[String](cap)
    private var used = new Array[Boolean](cap)
    private var size = 0

    def absorb(batches: Seq[ColumnBatch], key: Int, ordinals: Vector[Int]): Unit =
      batches.foreach { batch =>
        val texts = textColumn(batch, key)
        sides.indices.foreach { index =>
          sides(index).rows(batch, ordinals(index)) { row =>
            if texts.isValid(row) then slotOf(texts.dictionary(texts.codes(row))) else -1
          }
        }
      }

    def emit(picks: Vector[(Int, Int)]): ColumnBatch =
      val rows = size
      val out = new Array[String](rows)
      val slots = new Array[Int](rows)
      var cursor = 0
      var index = 0
      while index < cap do
        if used(index) then
          out(cursor) = keys(index)
          slots(cursor) = index
          cursor += 1
        index += 1
      WideGroup.laid(Vector(DictUtf8Column.allValid(out)), sides, slots, picks)

    private def slotOf(key: String): Int =
      if (size + 1) * 10 > cap * 7 then grow()
      place(key)

    private def place(key: String): Int =
      var index = mix(key) & (cap - 1)
      while used(index) && !keys(index).equals(key) do index = (index + 1) & (cap - 1)
      if !used(index) then
        used(index) = true
        keys(index) = key
        size += 1
      index

    private def grow(): Unit =
      val oldCap = cap
      val oldKeys = keys
      val oldUsed = used
      val mapping = new Array[Int](oldCap)
      Arrays.fill(mapping, -1)
      cap *= 2
      keys = new Array[String](cap)
      used = new Array[Boolean](cap)
      size = 0
      var row = 0
      while row < oldCap do
        if oldUsed(row) then mapping(row) = place(oldKeys(row))
        row += 1
      sides.foreach(_.reindex(mapping, oldCap, cap))

  private final class MixedKeys(
      sides: Vector[WideGroup.Measures],
      leftKind: ColumnKind,
      rightKind: ColumnKind,
  ):
    private val leftText = leftKind == ColumnKind.Utf8
    private val rightText = rightKind == ColumnKind.Utf8
    private var cap = 16
    private var text0 = new Array[String](cap)
    private var text1 = new Array[String](cap)
    private var num0 = new Array[Long](cap)
    private var num1 = new Array[Long](cap)
    private var used = new Array[Boolean](cap)
    private var size = 0

    def absorb(batches: Seq[ColumnBatch], key: Int, key2: Int, ordinals: Vector[Int]): Unit =
      batches.foreach { batch =>
        val left = read(batch, key, leftKind)
        val right = read(batch, key2, rightKind)
        sides.indices.foreach { index =>
          sides(index).rows(batch, ordinals(index)) { row =>
            if left.present(row) && right.present(row) then slotOf(left.at(row), right.at(row))
            else -1
          }
        }
      }

    def emit(picks: Vector[(Int, Int)]): ColumnBatch =
      val rows = size
      val slots = new Array[Int](rows)
      val leftOut = new Array[Held](rows)
      val rightOut = new Array[Held](rows)
      var cursor = 0
      var index = 0
      while index < cap do
        if used(index) then
          leftOut(cursor) = Held(leftText, num0(index), text0(index), present = true)
          rightOut(cursor) = Held(rightText, num1(index), text1(index), present = true)
          slots(cursor) = index
          cursor += 1
        index += 1
      val keys = Vector(emitKey(leftKind, leftOut), emitKey(rightKind, rightOut))
      WideGroup.laid(keys, sides, slots, picks)

    private def slotOf(left: Held, right: Held): Int =
      if (size + 1) * 10 > cap * 7 then grow()
      place(left, right)

    private def place(left: Held, right: Held): Int =
      var index = mixPair(left, right) & (cap - 1)
      while used(index) && !same(index, left, right) do index = (index + 1) & (cap - 1)
      if !used(index) then
        used(index) = true
        if leftText then text0(index) = left.text else num0(index) = left.num
        if rightText then text1(index) = right.text else num1(index) = right.num
        size += 1
      index

    private def same(index: Int, left: Held, right: Held): Boolean =
      val leftSame = if leftText then text0(index).equals(left.text) else num0(index) == left.num
      val rightSame =
        if rightText then text1(index).equals(right.text) else num1(index) == right.num
      leftSame && rightSame

    private def grow(): Unit =
      val oldCap = cap
      val oldText0 = text0
      val oldText1 = text1
      val oldNum0 = num0
      val oldNum1 = num1
      val oldUsed = used
      val mapping = new Array[Int](oldCap)
      Arrays.fill(mapping, -1)
      cap *= 2
      text0 = new Array[String](cap)
      text1 = new Array[String](cap)
      num0 = new Array[Long](cap)
      num1 = new Array[Long](cap)
      used = new Array[Boolean](cap)
      size = 0
      var row = 0
      while row < oldCap do
        if oldUsed(row) then
          val left = Held(leftText, oldNum0(row), oldText0(row), present = true)
          val right = Held(rightText, oldNum1(row), oldText1(row), present = true)
          mapping(row) = place(left, right)
        row += 1
      sides.foreach(_.reindex(mapping, oldCap, cap))

  private final class Held(
      val textSide: Boolean,
      val num: Long,
      val text: String,
      val present: Boolean,
  )

  private def read(batch: ColumnBatch, ordinal: Int, kind: ColumnKind): Side =
    kind match
      case ColumnKind.Utf8 => readText(batch, ordinal)
      case ColumnKind.Int32 => readInts(batch, ordinal)
      case ColumnKind.Int64 => readLongs(batch, ordinal)
      case other =>
        throw new IllegalArgumentException(s"group key $other is not int, long, or string")

  private def readText(batch: ColumnBatch, ordinal: Int): Side =
    val column = textColumn(batch, ordinal)
    val held = Array.tabulate(batch.length) { row =>
      if column.isValid(row) then
        Held(textSide = true, 0L, column.dictionary(column.codes(row)), present = true)
      else Held(textSide = true, 0L, "", present = false)
    }
    new Side(held)

  private def readInts(batch: ColumnBatch, ordinal: Int): Side =
    val column = intColumn(batch, ordinal)
    val held = Array.tabulate(batch.length) { row =>
      if column.isValid(row) then
        Held(textSide = false, column.values(row).toLong, "", present = true)
      else Held(textSide = false, 0L, "", present = false)
    }
    new Side(held)

  private def readLongs(batch: ColumnBatch, ordinal: Int): Side =
    val column = longColumn(batch, ordinal)
    val held = Array.tabulate(batch.length) { row =>
      if column.isValid(row) then Held(textSide = false, column.values(row), "", present = true)
      else Held(textSide = false, 0L, "", present = false)
    }
    new Side(held)

  private final class Side(val rows: Array[Held]):
    def present(row: Int): Boolean = rows(row).present
    def at(row: Int): Held = rows(row)

  private def emitKey(kind: ColumnKind, held: Array[Held]): Column =
    val rows = held.length
    kind match
      case ColumnKind.Utf8 =>
        val values = new Array[String](rows)
        var row = 0
        while row < rows do
          values(row) = held(row).text
          row += 1
        DictUtf8Column.allValid(values)
      case ColumnKind.Int32 =>
        val values = new Array[Int](rows)
        var row = 0
        while row < rows do
          values(row) = held(row).num.toInt
          row += 1
        Int32Column.of(values, Validity.allValid(rows), rows)
      case ColumnKind.Int64 =>
        val values = new Array[Long](rows)
        var row = 0
        while row < rows do
          values(row) = held(row).num
          row += 1
        Int64Column.of(values, Validity.allValid(rows), rows)
      case other =>
        throw new IllegalArgumentException(s"group key $other is not int, long, or string")

  private def mix(text: String): Int =
    var hash = 0x811c9dc5
    var index = 0
    while index < text.length do
      hash ^= text.charAt(index).toInt
      hash *= 0x01000193
      index += 1
    hash

  private def mixPair(left: Held, right: Held): Int =
    val first = if left.textSide then mix(left.text) else mixLong(left.num)
    val second = if right.textSide then mix(right.text) else mixLong(right.num)
    first ^ Integer.rotateLeft(second, 13)

  private def mixLong(key: Long): Int =
    val mixed = key * 0x9e3779b97f4a7c15L
    val folded = mixed ^ (mixed >>> 32)
    folded.toInt

  private def textColumn(batch: ColumnBatch, ordinal: Int): DictUtf8Column =
    columnAt(batch, ordinal) match
      case column: DictUtf8Column => column
      case other =>
        throw new IllegalStateException(s"column $ordinal is ${other.logicalType}, expected Utf8")
