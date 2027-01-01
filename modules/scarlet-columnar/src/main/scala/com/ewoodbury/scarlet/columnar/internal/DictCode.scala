package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

import com.ewoodbury.scarlet.core.internal.{HeapArrays, Reservation, TextRule, Texts, Utf8Codes}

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
   */
  def encode(values: Array[String], present: Array[Boolean], length: Int): DictUtf8Column =
    encode(values, present, length, fullyPresent = false)

  def encode(
      values: Array[String],
      present: Array[Boolean],
      length: Int,
      fullyPresent: Boolean,
      held: Reservation = new Reservation(None),
  ): DictUtf8Column =
    require(values.length == length, s"values length ${values.length} does not match $length")
    require(
      fullyPresent || present.length == length,
      s"presence length ${present.length} does not match $length",
    )
    held.add(HeapArrays.bytes(length, 4))
    val codes = new Array[Int](length)
    val words = DictUtf8Column.Words.withExpected(length, held)
    // A dictionary-decoded column repeats one String instance per value across rows; this small
    // identity table resolves those references without hashing or comparing the text again.
    val cacheMask = 127
    val cacheLimit = 96
    val refs = new Array[String](cacheMask + 1)
    val cached = new Array[Int](cacheMask + 1)
    var cachedCount = 0
    var row = 0
    while row < length do
      if present(row) then
        val text = values(row)
        if cachedCount >= cacheLimit then codes(row) = words.intern(text)
        else
          var slot = System.identityHashCode(text) & cacheMask
          while (refs(slot) ne null) && !(refs(slot) eq text) do slot = (slot + 1) & cacheMask
          if refs(slot) eq text then codes(row) = cached(slot)
          else
            val code = words.intern(text)
            refs(slot) = text
            cached(slot) = code
            cachedCount += 1
            codes(row) = code
      row += 1
    // The entries and their hashes are copied out.
    held.add(words.count * (HeapArrays.Reference + 4L))
    words.column(
      codes,
      if fullyPresent then Validity.allValid(length) else Validity.packed(present),
      length,
    )

  /**
   * The rows of `view` over its own dictionary, when no entry repeats. Every batch cut from one
   * decoded dictionary then holds the same array, so joining them again and mapping their entries
   * is done once. An absent row is code zero.
   */
  def share(
      view: Utf8Codes,
      present: Array[Boolean],
      length: Int,
      fullyPresent: Boolean,
  ): Option[DictUtf8Column] =
    if !view.hashes.distinct then None
    else if fullyPresent then
      Some(
        DictUtf8Column
          .hashed(view.texts, view.hashes, view.codes, Validity.allValid(length), length),
      )
    else
      var codes = view.codes
      var row = 0
      while row < length do
        if !present(row) && codes(row) != 0 then
          if codes eq view.codes then codes = view.codes.clone()
          codes(row) = 0
        row += 1
      Some(
        DictUtf8Column
          .hashed(view.texts, view.hashes, codes, Validity.packed(present), length),
      )

  /**
   * [[encode]] for rows that already carry dictionary codes. The result is the same column: codes
   * follow first appearance, the dictionary holds only referenced values without repeats, and an
   * absent row is code zero. Each referenced entry is hashed once instead of once per row, and
   * `view.codes` is shared when it already has that form. `held` gets the bytes of the arrays that
   * are made on the way, here as in [[encode]], and the caller closes it once it holds the column.
   */
  def recode(
      view: Utf8Codes,
      present: Array[Boolean],
      length: Int,
      fullyPresent: Boolean,
      held: Reservation = new Reservation(None),
  ): DictUtf8Column =
    val source = view.codes
    val dictionary = view.texts
    require(source.length == length, s"codes length ${source.length} does not match $length")
    require(
      fullyPresent || present.length == length,
      s"presence length ${present.length} does not match $length",
    )
    // The output code plus one for each input code; zero marks an entry no row has used yet.
    held.add(HeapArrays.bytes(dictionary.length, 4))
    val mapped = new Array[Int](dictionary.length)
    val hashes = view.hashes.values
    val words = DictUtf8Column.Words.withExpected(math.min(dictionary.length, length), held)
    var codes = source
    var row = 0
    while row < length do
      var code = 0
      if present(row) then
        val from = source(row)
        var found = mapped(from)
        if found == 0 then
          found = words.intern(dictionary, from, hashes(from)) + 1
          mapped(from) = found
        code = found - 1
      if code != codes(row) then
        if codes eq source then
          held.add(HeapArrays.bytes(length, 4))
          codes = source.clone()
        codes(row) = code
      row += 1
    held.add(words.count * 12L)
    words.column(
      codes,
      if fullyPresent then Validity.allValid(length) else Validity.packed(present),
      length,
    )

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
    // Hole version: shift the larger child up into the hole and drop the root once at the end,
    // instead of swapping the root down one level at a time.
    val rootIndex = order(start)
    val rootValue = dictionary(rootIndex)
    var hole = start
    var child = hole * 2 + 1
    while child < end do
      val right = child + 1
      val pick =
        if right < end && TextRule.compare(dictionary(order(right)), dictionary(order(child))) > 0
        then right
        else child
      if TextRule.compare(dictionary(order(pick)), rootValue) > 0 then
        order(hole) = order(pick)
        hole = pick
        child = hole * 2 + 1
      else child = end
    order(hole) = rootIndex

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
private[columnar] final class DictIntern(room: Reservation = new Reservation(None)):
  private val words = new Words(16, 16, room)

  // The last few dictionaries [[idsOf]] mapped, and the ids found so far for each.
  private val mapped = new Array[Texts](DictIntern.Remembered)
  private val mappedIds = new Array[Array[Int]](DictIntern.Remembered)
  private val mappedWhole = new Array[Boolean](DictIntern.Remembered)
  private var nextMapped = 0

  def idOf(text: String): Int = idOf(text, StringHash.hash(text))

  private[columnar] def idOf(text: String, hash: Int): Int =
    words.intern(text, hash) + 1

  private[columnar] def idOf(texts: Texts, code: Int, hash: Int): Int =
    words.intern(texts, code, hash) + 1

  /**
   * The id of each dictionary code of `column`. A dictionary longer than the column maps only the
   * codes on valid rows, and leaves `0` for the rest. The array is kept with its dictionary, and a
   * later column over the same one adds the codes it uses. Ids already in it never change.
   */
  def idsOf(column: DictUtf8Column): Array[Int] =
    val dictionary = column.texts
    val hashes = column.hashesFor(column.length)
    val known = mapped.indexWhere(_ eq dictionary)
    val out =
      if known >= 0 then mappedIds(known)
      else
        val made = new Array[Int](dictionary.length)
        mapped(nextMapped) = dictionary
        mappedIds(nextMapped) = made
        mappedWhole(nextMapped) = false
        nextMapped = (nextMapped + 1) % DictIntern.Remembered
        made
    // A dictionary no longer than its batch gets every id the first time it is seen.
    if known >= 0 && mappedWhole(known) then ()
    else if known < 0 && dictionary.length <= column.length then
      mappedWhole((nextMapped + DictIntern.Remembered - 1) % DictIntern.Remembered) = true
      val adopted = words.adopt(column)
      var code = 0
      while code < dictionary.length do
        out(code) = if adopted then code + 1 else idOf(dictionary, code, hashes(code))
        code += 1
    else
      val codes = column.codes
      val bits = column.validity.words
      var row = 0
      while row < column.length do
        if Validity.isSet(bits, row) then
          val code = codes(row)
          if out(code) == 0 then
            out(code) = idOf(dictionary, code, DictUtf8Column.hashAt(hashes, dictionary, code))
        row += 1
    out

  /** A column over the strings of this table. A code is an id less one. */
  def column(codes: Array[Int], validity: Validity, length: Int): DictUtf8Column =
    words.column(codes, validity, length).fitted(2 * length)

  /** Mixed, because an exchange has already split rows by the low bits of the string's hash. */
  def hashOf(id: Int): Int = ColumnHash.mixHash(words.hashOf(id - 1))

private[columnar] object DictIntern:
  /** One dictionary for each of a few key columns. */
  private inline val Remembered = 4
