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

  /** Two or more keys of any int, long, or string kind: the columns [[WideGroup.laid]] writes. */
  private[columnar] def listedMany(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      ordinals: Vector[Int],
      sides: Vector[WideGroup.Measures],
      picks: Vector[(Int, Int)],
  ): ColumnBatch =
    val table = new ManyKeys(sides, keys.map(fields(_).kind))
    table.absorb(batches, keys, ordinals)
    table.emit(picks)

  private final class TextKeys(sides: Vector[WideGroup.Measures]):
    private val rowSlots = new WideGroup.RowSlots(sides)
    private var cap = 16
    private var keys = new Array[String](cap)
    private var used = new Array[Boolean](cap)
    private var size = 0

    def absorb(batches: Seq[ColumnBatch], key: Int, ordinals: Vector[Int]): Unit =
      batches.foreach { batch =>
        val texts = textColumn(batch, key)
        rowSlots.feed(batch, ordinals) { row =>
          if texts.isValid(row) then slotOf(texts.dictionary(texts.codes(row))) else -1
        }
      }

    def emit(picks: Vector[(Int, Int)]): ColumnBatch =
      val slots = WideGroup.liveSlots(used, size)
      WideGroup.laid(
        Vector(DictUtf8Column.allValid(WideGroup.picked(slots, keys))),
        sides,
        slots,
        picks,
      )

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
      rowSlots.reindex(mapping, oldCap, cap)

  private final class ManyKeys(sides: Vector[WideGroup.Measures], kinds: Vector[ColumnKind]):
    private val rowSlots = new WideGroup.RowSlots(sides)
    private val width = kinds.size
    private val text = kinds.map(_ == ColumnKind.Utf8).toArray
    private val rowNums = new Array[Long](width)
    private val rowTexts = new Array[String](width)
    private var cap = 16
    private var nums = Array.fill(width)(new Array[Long](cap))
    private var texts = Array.fill(width)(new Array[String](cap))
    private var used = new Array[Boolean](cap)
    private var size = 0

    def absorb(batches: Seq[ColumnBatch], keys: Vector[Int], ordinals: Vector[Int]): Unit =
      batches.foreach { batch =>
        val read = kinds.indices.map(k => WideGroupPair.readKeys(batch, keys(k), kinds(k))).toArray
        rowSlots.feed(batch, ordinals) { row =>
          var present = true
          var k = 0
          while present && k < width do
            val side = read(k)
            present = side.present(row)
            if present then
              rowNums(k) = side.values(row)
              rowTexts(k) = if text(k) then side.texts(row) else ""
            k += 1
          if present then slotOf() else -1
        }
      }

    def emit(picks: Vector[(Int, Int)]): ColumnBatch =
      val slots = WideGroup.liveSlots(used, size)
      val keys = kinds.indices.toVector.map { k =>
        val (keyNums, keyTexts) =
          (WideGroup.picked(slots, nums(k)), WideGroup.picked(slots, texts(k)))
        WideGroupPair.keyColumn(kinds(k), keyNums, keyTexts, size)
      }
      WideGroup.laid(keys, sides, slots, picks)

    private def slotOf(): Int =
      if (size + 1) * 10 > cap * 7 then grow()
      place(rowNums, rowTexts)

    private def place(keyNums: Array[Long], keyTexts: Array[String]): Int =
      var hash = 0
      var k = 0
      while k < width do
        hash = Integer.rotateLeft(hash, 13) ^ (if text(k) then mix(keyTexts(k))
                                               else mixLong(keyNums(k)))
        k += 1
      var index = hash & (cap - 1)
      while used(index) && !same(index, keyNums, keyTexts) do index = (index + 1) & (cap - 1)
      if !used(index) then
        used(index) = true
        k = 0
        while k < width do
          nums(k)(index) = keyNums(k)
          texts(k)(index) = keyTexts(k)
          k += 1
        size += 1
      index

    private def same(index: Int, keyNums: Array[Long], keyTexts: Array[String]): Boolean =
      var equal = true
      var k = 0
      while equal && k < width do
        equal =
          if text(k) then texts(k)(index).equals(keyTexts(k)) else nums(k)(index) == keyNums(k)
        k += 1
      equal

    private def grow(): Unit =
      val (oldCap, oldUsed, oldNums, oldTexts) = (cap, used, nums, texts)
      val mapping = new Array[Int](oldCap)
      Arrays.fill(mapping, -1)
      cap *= 2
      nums = Array.fill(width)(new Array[Long](cap))
      texts = Array.fill(width)(new Array[String](cap))
      used = new Array[Boolean](cap)
      size = 0
      val (keyNums, keyTexts) = (new Array[Long](width), new Array[String](width))
      var row = 0
      while row < oldCap do
        if oldUsed(row) then
          var k = 0
          while k < width do
            keyNums(k) = oldNums(k)(row)
            keyTexts(k) = oldTexts(k)(row)
            k += 1
          mapping(row) = place(keyNums, keyTexts)
        row += 1
      rowSlots.reindex(mapping, oldCap, cap)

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
