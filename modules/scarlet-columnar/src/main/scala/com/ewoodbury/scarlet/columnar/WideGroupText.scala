package com.ewoodbury.scarlet.columnar

import java.util.Arrays

import com.ewoodbury.scarlet.columnar.WideGroup.columnAt
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * Groups when one key is a string.
 *
 * The hash is of the string contents, so two batches group together even when their dictionary
 * codes differ. A null key is dropped. An empty string is a key. Measure nulls follow
 * [[WideGroup]]. Output order is not a contract.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
object WideGroupText:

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
        val left = WideGroupPair.readKeys(batch, key, leftKind)
        val right = WideGroupPair.readKeys(batch, key2, rightKind)
        sides.indices.foreach { index =>
          sides(index).rows(batch, ordinals(index)) { row =>
            if left.present(row) && right.present(row) then
              val leftStr = if leftText then left.texts(row) else ""
              slotOf(
                left.values(row),
                leftStr,
                right.values(row),
                if rightText then right.texts(row) else "",
              )
            else -1
          }
        }
      }

    def emit(picks: Vector[(Int, Int)]): ColumnBatch =
      val rows = size
      val slots = new Array[Int](rows)
      val (nums0, nums1) = (new Array[Long](rows), new Array[Long](rows))
      val (texts0, texts1) = (new Array[String](rows), new Array[String](rows))
      var cursor = 0
      var index = 0
      while index < cap do
        if used(index) then
          nums0(cursor) = num0(index)
          nums1(cursor) = num1(index)
          texts0(cursor) = text0(index)
          texts1(cursor) = text1(index)
          slots(cursor) = index
          cursor += 1
        index += 1
      val keys = Vector(
        WideGroupPair.keyColumn(leftKind, nums0, texts0, rows),
        WideGroupPair.keyColumn(rightKind, nums1, texts1, rows),
      )
      WideGroup.laid(keys, sides, slots, picks)

    private def slotOf(leftNum: Long, leftStr: String, rightNum: Long, rightStr: String): Int =
      if (size + 1) * 10 > cap * 7 then grow()
      place(leftNum, leftStr, rightNum, rightStr)

    private def place(leftNum: Long, leftStr: String, rightNum: Long, rightStr: String): Int =
      val first = if leftText then mix(leftStr) else mixLong(leftNum)
      val second = if rightText then mix(rightStr) else mixLong(rightNum)
      var index = (first ^ Integer.rotateLeft(second, 13)) & (cap - 1)
      def same(at: Int) =
        (if leftText then text0(at).equals(leftStr) else num0(at) == leftNum) &&
          (if rightText then text1(at).equals(rightStr) else num1(at) == rightNum)
      while used(index) && !same(index) do index = (index + 1) & (cap - 1)
      if !used(index) then
        used(index) = true
        text0(index) = leftStr
        num0(index) = leftNum
        text1(index) = rightStr
        num1(index) = rightNum
        size += 1
      index

    private def grow(): Unit =
      val (oldCap, oldUsed) = (cap, used)
      val (oldText0, oldText1, oldNum0, oldNum1) = (text0, text1, num0, num1)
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
          mapping(row) = place(oldNum0(row), oldText0(row), oldNum1(row), oldText1(row))
        row += 1
      sides.foreach(_.reindex(mapping, oldCap, cap))

  private def mix(text: String): Int =
    var hash = 0x811c9dc5
    var index = 0
    while index < text.length do
      hash ^= text.charAt(index).toInt
      hash *= 0x01000193
      index += 1
    hash

  private def mixLong(key: Long): Int =
    val mixed = key * 0x9e3779b97f4a7c15L
    val folded = mixed ^ (mixed >>> 32)
    folded.toInt

  private[columnar] def textColumn(batch: ColumnBatch, ordinal: Int): DictUtf8Column =
    columnAt(batch, ordinal) match
      case column: DictUtf8Column => column
      case other =>
        throw new IllegalStateException(s"column $ordinal is ${other.logicalType}, expected Utf8")
