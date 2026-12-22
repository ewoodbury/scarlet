package com.ewoodbury.scarlet.columnar

import java.util.{Arrays, HashMap}

import com.ewoodbury.scarlet.core.TextRule
import com.ewoodbury.scarlet.core.note.DictPageNote

/**
 * Resolves a [[DictUtf8Column]] dictionary once. Callers intern or look up; the row loop then
 * reads the returned code array. A dictionary no longer than the batch is mapped in full. A longer
 * one maps only codes on valid rows, so an unused entry is not visited.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.Equals",
    "org.wartremover.warts.MutableDataStructures",
  ),
)
private[columnar] object DictCode:

  /**
   * `empty` marks a code this call did not resolve. `apply` must not return `empty`.
   */
  def map(column: DictUtf8Column, empty: Int)(apply: String => Int): Array[Int] =
    val dictionary = column.dictionary
    val out = new Array[Int](dictionary.length)
    if empty != 0 then Arrays.fill(out, empty)
    if dictionary.length <= column.length then
      var code = 0
      while code < dictionary.length do
        out(code) = apply(dictionary(code))
        code += 1
    else
      val codes = column.codes
      val words = column.validity.words
      val rows = column.length
      var row = 0
      while row < rows do
        if Validity.isSet(words, row) then
          val code = codes(row)
          if out(code) == empty then out(code) = apply(dictionary(code))
        row += 1
    out

  /**
   * Hands one wide string column directly to a dictionary column, with no intermediate boxed
   * option per row. `present(row)` is true for a value and false for a null; `length` is the live
   * row count and must match both arrays.
   *
   * When pass-through is on and the first present string was noted from a Parquet dictionary,
   * repeated instances resolve with one identity probe and each distinct string is interned once,
   * in first-seen row order. Production leaves pass-through off, because that probe measured
   * slower than the per-row intern. A plain string, or a batch that was not noted, keeps the
   * per-row intern. The identity table is sized to the dictionary, not the row count.
   */
  def encode(values: Array[String], present: Array[Boolean], length: Int): DictUtf8Column =
    require(values.length == length, s"values length ${values.length} does not match $length")
    require(present.length == length, s"presence length ${present.length} does not match $length")
    val dictionary = DictPageNote.adopt(values, present, length)
    if dictionary < 0 then encodeRows(values, present, length)
    else encodeNoted(values, present, length, dictionary)

  /**
   * Identity cache in front of [[DictUtf8Column.Words]]. A repeated dictionary instance hits the
   * cache; a new instance is interned once and stored. Equal strings that are different instances
   * still share a code, because the miss calls `intern`.
   */
  private def encodeNoted(
      values: Array[String],
      present: Array[Boolean],
      length: Int,
      dictionary: Int,
  ): DictUtf8Column =
    val codes = new Array[Int](length)
    val words = DictUtf8Column.Words.withExpected(math.max(dictionary, 1))
    var slotCap = nextPow2(math.max(dictionary, 1) * 2)
    var mask = slotCap - 1
    var slots = new Array[String](slotCap)
    var slotCodes = new Array[Int](slotCap)
    var filled = 0
    var row = 0
    var entries = 0
    while row < length do
      if present(row) then
        val text = values(row)
        var slot = System.identityHashCode(text) & mask
        var found = slots(slot)
        while (found ne null) && (found ne text) do
          slot = (slot + 1) & mask
          found = slots(slot)
        if (found ne null) then codes(row) = slotCodes(slot)
        else
          if filled * 2 >= slotCap then
            val grown = growSlots(slots, slotCodes)
            slots = grown._1
            slotCodes = grown._2
            slotCap = slots.length
            mask = slotCap - 1
            slot = System.identityHashCode(text) & mask
            found = slots(slot)
            while (found ne null) && (found ne text) do
              slot = (slot + 1) & mask
              found = slots(slot)
          val code = words.intern(text)
          slots(slot) = text
          slotCodes(slot) = code
          filled += 1
          entries += 1
          codes(row) = code
      row += 1
    DictPageNote.addEntryInterns(entries)
    DictUtf8Column.of(words.toArray, codes, Validity.packed(present), length)

  private def growSlots(
      slots: Array[String],
      codes: Array[Int],
  ): (Array[String], Array[Int]) =
    val grownSlots = new Array[String](slots.length * 2)
    val grownCodes = new Array[Int](grownSlots.length)
    val grownMask = grownSlots.length - 1
    var index = 0
    while index < slots.length do
      val text = slots(index)
      if text ne null then
        var slot = System.identityHashCode(text) & grownMask
        while grownSlots(slot) ne null do slot = (slot + 1) & grownMask
        grownSlots(slot) = text
        grownCodes(slot) = codes(index)
      index += 1
    (grownSlots, grownCodes)

  private def nextPow2(n: Int): Int =
    val v = Integer.highestOneBit(math.max(1, n - 1)) << 1
    if v > 0 then v else 1 << 30

  private def encodeRows(
      values: Array[String],
      present: Array[Boolean],
      length: Int,
  ): DictUtf8Column =
    val codes = new Array[Int](length)
    val words = DictUtf8Column.Words.withExpected(length)
    var row = 0
    var presentRows = 0
    while row < length do
      if present(row) then
        codes(row) = words.intern(values(row))
        presentRows += 1
      row += 1
    DictPageNote.addRowInterns(presentRows)
    DictUtf8Column.of(words.toArray, codes, Validity.packed(present), length)

  /** Ascending [[TextRule]] order of each dictionary code. Equal strings keep a total order. */
  def rank(dictionary: Array[String]): Array[Int] =
    val count = dictionary.length
    val order = new Array[Int](count)
    var index = 0
    while index < count do
      order(index) = index
      index += 1
    heapSort(order, dictionary)
    val out = new Array[Int](count)
    index = 0
    while index < count do
      out(order(index)) = index
      index += 1
    out

  private def heapSort(order: Array[Int], dictionary: Array[String]): Unit =
    val count = order.length
    var start = count / 2
    while start > 0 do
      start -= 1
      sift(order, dictionary, start, count)
    var end = count
    while end > 1 do
      end -= 1
      swap(order, 0, end)
      sift(order, dictionary, 0, end)

  private def sift(
      order: Array[Int],
      dictionary: Array[String],
      start: Int,
      end: Int,
  ): Unit =
    var root = start
    var down = true
    while down do
      val child = root * 2 + 1
      if child >= end then down = false
      else
        val right = child + 1
        val pick =
          if right < end && TextRule.compare(
              dictionary(order(right)),
              dictionary(order(child)),
            ) > 0
          then right
          else child
        if TextRule.compare(dictionary(order(pick)), dictionary(order(root))) > 0 then
          swap(order, root, pick)
          root = pick
        else down = false

  private def swap(order: Array[Int], left: Int, right: Int): Unit =
    val held = order(left)
    order(left) = order(right)
    order(right) = held

/**
 * One id per distinct string, stable for the life of this table. Id `0` means unmapped. The string
 * is hashed once; later rows read [[hashOf]].
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.Equals",
    "org.wartremover.warts.MutableDataStructures",
  ),
)
private[columnar] final class DictIntern:
  private val ids = new HashMap[String, Integer]
  private var hashes = new Array[Int](16)
  private var nextId = 1

  def idOf(text: String): Int =
    val existing = ids.get(text)
    if existing eq null then
      val id = nextId
      nextId += 1
      if id >= hashes.length then hashes = Arrays.copyOf(hashes, hashes.length * 2)
      hashes(id) = fnv(text)
      ids.put(text, Integer.valueOf(id))
      id
    else existing.intValue()

  def hashOf(id: Int): Int = hashes(id)

  private def fnv(text: String): Int =
    if text eq null then 0
    else
      var hash = 0x811c9dc5
      var index = 0
      while index < text.length do
        hash ^= text.charAt(index).toInt
        hash *= 0x01000193
        index += 1
      hash
