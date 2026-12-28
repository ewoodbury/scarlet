package com.ewoodbury.scarlet.columnar.internal

/**
 * The position of each key of a set among the sorted keys, for integer keys in a range too wide to
 * give every value a slot. One bit marks each key, and each word of 64 bits has the count of the
 * keys before it, so a lookup reads one place and keys that are near each other stay near.
 *
 * `cells` holds each word of bits followed by its count.
 */
private[columnar] final class KeyRanks private (cells: Array[Long], base: Long, val size: Int):

  /** The position of `key`, or `-1` for a key that is not in the set. */
  def of(key: Long): Int =
    val at = key - base
    val cell = at >>> 6
    if at < 0L || cell >= (cells.length >> 1).toLong then -1
    else
      val index = cell.toInt << 1
      val word = cells(index)
      val bit = 1L << (at & 63L)
      if (word & bit) == 0L then -1
      else cells(index + 1).toInt + java.lang.Long.bitCount(word & (bit - 1L))

@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] object KeyRanks:

  /** Most values of the range for each row: at 64 the bits and counts take 16 bytes a row. */
  private val Widest = 64L

  /** The ranks of no keys. */
  val empty: KeyRanks = new KeyRanks(Array.emptyLongArray, 0L, 0)

  /** True when a range of `span` values is worth marking for `rows` keys. */
  def fits(span: Long, rows: Int): Boolean =
    span <= math.max(rows.toLong, 1024L) * Widest && span <= (1L << 32)

  /** Ranks the present keys among `rows` values, all from `base` to `base + span - 1`. */
  def apply(keys: Int64Column, allPresent: Boolean, base: Long, span: Long): KeyRanks =
    val cells = new Array[Long]((((span + 63L) >>> 6) << 1).toInt)
    mark(keys, allPresent, base, cells)
    new KeyRanks(cells, base, count(cells))

  private def mark(
      keys: Int64Column,
      allPresent: Boolean,
      base: Long,
      cells: Array[Long],
  ): Unit =
    val values = keys.values
    val words = keys.validity.words
    val rows = keys.length
    var row = 0
    while row < rows do
      if allPresent || Validity.isSet(words, row) then
        val at = values(row) - base
        val index = (at >>> 6).toInt << 1
        cells(index) |= 1L << (at & 63L)
      row += 1

  private def count(cells: Array[Long]): Int =
    var before = 0
    var index = 0
    while index < cells.length do
      cells(index + 1) = before.toLong
      before += java.lang.Long.bitCount(cells(index))
      index += 2
    before
