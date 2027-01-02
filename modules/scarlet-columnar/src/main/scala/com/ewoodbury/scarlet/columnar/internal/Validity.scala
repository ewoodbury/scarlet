package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays
import java.util.concurrent.ConcurrentHashMap

import scala.annotation.tailrec

import com.ewoodbury.scarlet.core.internal.Check.require

/**
 * Presence bits for a column. Bit 0 of word 0 is row 0. A set bit means the value is present; a
 * clear bit means null. The payload array is not consulted for a null row.
 *
 * `capacity` is the number of rows the bitmap can describe. A column may use a shorter live
 * `length`.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] final class Validity private (val words: Array[Long], val capacity: Int):

  // The words are never mutated after this instance is built, so the answer for one `live`
  // prefix is computed once and reused. Callers ask again and again for the same column, and
  // a full scan of an all-null bitmap is the expensive case.
  private var cachedLive: Int = -1
  private var cachedAny: Boolean = false

  def isValid(row: Int): Boolean =
    require(row >= 0 && row < capacity, s"row $row outside validity capacity $capacity")
    Validity.isSet(words, row)

  /**
   * True when any row in `[0, live)` is set. The answer for a given `live` is cached on this
   * instance; bits at `live` and beyond are ignored. Use [[Validity.anySet]] on a raw array when
   * there is no instance to cache on.
   */
  def anySet(live: Int): Boolean =
    if cachedLive == live then cachedAny
    else
      val found = Validity.anySet(words, live)
      cachedLive = live
      cachedAny = found
      found

private[scarlet] object Validity:

  /** Word that holds bit `bit`. */
  private[columnar] inline def wordIndex(bit: Int): Int = bit >>> 6

  /** First bit index of word `word`. */
  private[columnar] inline def wordStart(word: Int): Int = word << 6

  /** Position of `bit` inside its word, from 0 to 63. */
  private[columnar] inline def bitOffset(bit: Int): Int = bit & 63

  /** Count of complete 64-bit words in a prefix of `live` rows. */
  private[columnar] inline def liveWords(live: Int): Int = live >>> 6

  /** Rows past the last full word of a prefix of `live` rows, from 0 to 63. */
  private[columnar] inline def tailBits(live: Int): Int = live & 63

  /**
   * The low `bits` bits set. `bits` is 0 to 63, and `bits == 0` yields `0L`. A count of 64 wraps
   * to a zero-bit shift: the JVM masks the shift distance, so `1L << 64` is `1L << 0`. Callers
   * that need a full word keep a `width == 64` guard and do not pass 64 here.
   */
  private[columnar] inline def tailMask(bits: Int): Long =
    (1L << bits) - 1L

  /**
   * Returns true when every row in `[0, live)` is present, and false when any of those rows is
   * null. `live == 0` returns true. Bits at index `live` and beyond are ignored, so a filter
   * result whose bitmap is longer than the survivor count still returns true. This is not
   * [[allValid]]: spare capacity past `live` may be clear, and a null inside the live prefix
   * returns false even when every other bit is set.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private[columnar] def livePresent(validity: Validity, live: Int): Boolean =
    livePresent(validity.words, live)

  /** [[livePresent]] on a bitmap the caller already holds. `live` must fit in `words`. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private[columnar] def livePresent(words: Array[Long], live: Int): Boolean =
    if (live == 0) then true
    else
      val fullWords = liveWords(live)
      var index = 0
      var dense = true
      while (index < fullWords && dense) {
        if (words(index) != -1L) then dense = false
        index += 1
      }
      if (!dense) then false
      else
        val tail = tailBits(live)
        if (tail == 0) then true
        else
          val mask = tailMask(tail)
          (words(fullWords) & mask) == mask

  /**
   * Every bit in `[start, start + length)` is set. An empty range is present. The caller keeps the
   * range inside the bitmap.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private[columnar] def rangePresent(validity: Validity, start: Int, length: Int): Boolean =
    if (length <= 0) then true
    else
      val words = validity.words
      val end = start + length
      var row = start
      var dense = true
      while (dense && row < end && bitOffset(row) != 0) {
        dense = isSet(words, row)
        row += 1
      }
      while (dense && end - row >= 64) {
        if (words(wordIndex(row)) != -1L) then dense = false
        row += 64
      }
      while (dense && row < end) {
        dense = isSet(words, row)
        row += 1
      }
      dense

  /**
   * True when any row in `[0, live)` is set. `live == 0` is false. Bits at index `live` and beyond
   * are ignored, so spare capacity past the live prefix does not count.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private[columnar] def anySet(words: Array[Long], live: Int): Boolean =
    if (live == 0) then false
    else
      val fullWords = liveWords(live)
      var index = 0
      var found = false
      while (index < fullWords && !found) {
        if (words(index) != 0L) then found = true
        index += 1
      }
      if (found) then true
      else
        val tail = tailBits(live)
        if (tail == 0) then false
        else (words(fullWords) & tailMask(tail)) != 0L

  /** Row is in range and `words` covers it. Kernels use this on the hot path. */
  private[columnar] inline def isSet(words: Array[Long], row: Int): Boolean =
    ((words(wordIndex(row)) >>> bitOffset(row)) & 1L) != 0L

  /** Sets bit `row`. The caller guarantees `row` is inside the bitmap. */
  private[columnar] inline def setBit(words: Array[Long], row: Int): Unit =
    val index = wordIndex(row)
    words(index) = words(index) | (1L << bitOffset(row))

  /** Clears bit `row`. The caller guarantees `row` is inside the bitmap. */
  private[columnar] inline def clearBit(words: Array[Long], row: Int): Unit =
    val index = wordIndex(row)
    words(index) = words(index) & ~(1L << bitOffset(row))

  /**
   * Every row present except `holes(0 until count)`. `count == 0` is [[allValid]]. A repeated hole
   * stays clear. The caller keeps each hole inside `[0, capacity)`. The cleared bitmap is a copy,
   * so this does not punch holes into another column's words.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private[columnar] def except(capacity: Int, holes: Array[Int], count: Int): Validity =
    require(count >= 0 && count <= holes.length, s"hole count $count outside ${holes.length}")
    val base = allValid(capacity)
    if (count == 0) then base
    else
      val words = Arrays.copyOf(base.words, base.words.length)
      var index = 0
      while (index < count) {
        clearBit(words, holes(index))
        index += 1
      }
      new Validity(words, capacity)

  private[columnar] def allocate(capacity: Int): Array[Long] =
    require(capacity >= 0, s"capacity must be >= 0, got $capacity")
    new Array[Long](wordCount(capacity))

  private[columnar] def fromWords(words: Array[Long], capacity: Int): Validity =
    require(capacity >= 0, s"capacity must be >= 0, got $capacity")
    require(
      words.length == wordCount(capacity),
      s"validity words ${words.length} do not match capacity $capacity",
    )
    new Validity(words, capacity)

  /**
   * The first `live` rows are present. `capacity` may be larger. Bits at `live` and beyond are
   * clear.
   */
  private[columnar] def prefixValid(capacity: Int, live: Int): Validity =
    require(capacity >= 0, s"capacity must be >= 0, got $capacity")
    require(live >= 0 && live <= capacity, s"live $live outside capacity $capacity")
    val words = new Array[Long](wordCount(capacity))
    val fullWords = liveWords(live)
    Arrays.fill(words, 0, fullWords, -1L)
    val tail = tailBits(live)
    if (tail != 0) then words(fullWords) = tailMask(tail)
    new Validity(words, capacity)

  /**
   * The first `live` rows of `source`, at capacity `live`. The same bitmap is returned when it
   * already has that capacity. A fully present prefix is [[allValid]]. Any other prefix is copied,
   * and bits past `live` are clear, so a column does not pack those rows again.
   */
  private[columnar] def copyPrefix(source: Validity, live: Int): Validity =
    require(
      live >= 0 && live <= source.capacity,
      s"live $live outside validity capacity ${source.capacity}",
    )
    if live == source.capacity then source
    else if livePresent(source, live) then allValid(live)
    else
      val words = new Array[Long](wordCount(live))
      val full = liveWords(live)
      System.arraycopy(source.words, 0, words, 0, full)
      val tail = tailBits(live)
      if tail != 0 then words(full) = source.words(full) & tailMask(tail)
      new Validity(words, live)

  /**
   * Every row present. One capacity keeps one word array. The words are not written after they are
   * published: [[except]] copies before it clears a bit. A scan asks for the same capacities on
   * every fully present column, and a fresh bitmap there was the largest single allocation on a
   * TPC-H lineitem aggregate.
   */
  def allValid(capacity: Int): Validity =
    require(capacity >= 0, s"capacity must be >= 0, got $capacity")
    new Validity(sharedAllValid(capacity), capacity)

  /** Distinct capacities kept. A new size past this cap is filled and not stored. */
  private val SharedAllValidCap = 64

  @SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
  private val sharedAllValidWords = new ConcurrentHashMap[java.lang.Integer, Array[Long]]

  @SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
  private def sharedAllValid(capacity: Int): Array[Long] =
    val key = java.lang.Integer.valueOf(capacity)
    if sharedAllValidWords.size >= SharedAllValidCap && !sharedAllValidWords.containsKey(key) then
      filledAllValid(capacity)
    else
      sharedAllValidWords.computeIfAbsent(
        key,
        (same: java.lang.Integer) => filledAllValid(same.intValue),
      )

  private def filledAllValid(capacity: Int): Array[Long] =
    val words = new Array[Long](wordCount(capacity))
    Arrays.fill(words, -1L)
    val tail = tailBits(capacity)
    if tail != 0 then words(liveWords(capacity)) = tailMask(tail)
    words

  /** `present(row) == true` means row `row` is not null. A plain loop: no row is boxed. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def pack(capacity: Int, present: Int => Boolean): Validity =
    require(capacity >= 0, s"capacity must be >= 0, got $capacity")
    val words = new Array[Long](wordCount(capacity))
    var row = 0
    var word = 0L
    while (row < capacity) do
      if (present(row)) then word |= 1L << (row & 63)
      if ((row & 63) == 63) then
        words(row >>> 6) = word
        word = 0L
      row += 1
    if ((capacity & 63) != 0) then words(capacity >>> 6) = word
    new Validity(words, capacity)

  @tailrec private def packWord(
      bits: Array[Boolean],
      row: Int,
      end: Int,
      bit: Int,
      acc: Long,
  ): Long =
    if row >= end then acc
    else if bits(row) then packWord(bits, row + 1, end, bit + 1, acc | (1L << bit))
    else packWord(bits, row + 1, end, bit + 1, acc)

  @tailrec private def packedWords(
      bits: Array[Boolean],
      words: Array[Long],
      wordAt: Int,
      row: Int,
  ): Unit =
    if row < bits.length then
      val end = math.min(row + 64, bits.length)
      words(wordAt) = packWord(bits, row, end, 0, 0L)
      packedWords(bits, words, wordAt + 1, row + 64)

  /** One bit per flag: `bits(row)` set means row `row` is not null. */
  def packed(bits: Array[Boolean]): Validity =
    val words = new Array[Long](wordCount(bits.length))
    packedWords(bits, words, 0, 0)
    new Validity(words, bits.length)

  /**
   * Copy `words` to cover `rowCapacity` rows. The same array is returned when it already has that
   * many words. Extra bits in a copied tail word are kept; a shorter copy drops them.
   */
  private[columnar] def growWords(words: Array[Long], rowCapacity: Int): Array[Long] =
    val needed = wordCount(rowCapacity)
    if (words.length == needed) then words else Arrays.copyOf(words, needed)

  /**
   * OR `bitsets` into the first array. The caller has joined the threads that wrote them, so the
   * words are plain loads and stores.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private[scarlet] def orMatched(bitsets: Array[Array[Long]]): Array[Long] =
    require(bitsets.length > 0, "matched bitsets are empty")
    val merged = bitsets(0)
    var index = 1
    while (index < bitsets.length) {
      val from = bitsets(index)
      require(from.length == merged.length, "matched bitsets differ in length")
      var word = 0
      while (word < merged.length) {
        merged(word) = merged(word) | from(word)
        word += 1
      }
      index += 1
    }
    merged

  /**
   * Set bits in `[0, live)`. `live == 0` is zero. Bits at `live` and beyond are ignored, including
   * spare bits in the tail word.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private[scarlet] def countSet(words: Array[Long], live: Int): Int =
    if (live == 0) then 0
    else
      val fullWords = liveWords(live)
      var index = 0
      var count = 0
      while (index < fullWords) {
        count += java.lang.Long.bitCount(words(index))
        index += 1
      }
      val tail = tailBits(live)
      if (tail != 0) then count += java.lang.Long.bitCount(words(fullWords) & tailMask(tail))
      count

  private[columnar] def prefix(validity: Validity, length: Int): Validity =
    require(
      length >= 0 && length <= validity.capacity,
      s"prefix $length outside validity capacity ${validity.capacity}",
    )
    Validity.fromWords(Arrays.copyOf(validity.words, wordCount(length)), length)

  private def wordCount(capacity: Int): Int =
    (capacity + 63) >>> 6
