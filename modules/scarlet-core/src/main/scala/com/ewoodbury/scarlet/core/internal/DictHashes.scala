package com.ewoodbury.scarlet.core.internal

/**
 * `String.hashCode` of every entry of one dictionary, in dictionary order, made on first use. A
 * null entry hashes to `0`.
 *
 * Columns that share a dictionary share this too. A string's cached hash is in the string object,
 * so a pass that reads it for a million strings in code order misses the cache for nearly each
 * one. An `int` array does not.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[scarlet] final class DictHashes(dictionary: Texts):
  def this(strings: Array[String]) = this(Texts.of(strings))

  @volatile private var made: Array[Int] = null

  def known: Boolean = made ne null

  /** True when the table that made the dictionary gave each string one entry. */
  @volatile private var single = false

  /** Whether every entry is known to be a different string. Never reads the dictionary. */
  def knownDistinct: Boolean = single

  def values: Array[Int] =
    val found = made
    if found ne null then found
    else
      synchronized {
        if made eq null then
          val out = new Array[Int](dictionary.length)
          var code = 0
          while code < out.length do
            out(code) = dictionary.hash(code)
            code += 1
          made = out
        made
      }

  /**
   * Open-addressed codes plus one, zero for empty. Null until asked for, and when text repeats.
   */
  @volatile private var slots: Array[Int] = null
  @volatile private var checked = false

  /** Whether every entry is a different string. The first call reads the whole dictionary. */
  def distinct: Boolean = single || repeatsNone

  private def repeatsNone: Boolean =
    if !checked then
      synchronized {
        if !checked then
          slots = indexed(values)
          checked = true
      }
    slots ne null

  /** What [[distinct]] and [[values]] have still to make. */
  def unmade: Long =
    val hashes = if made eq null then HeapArrays.bytes(dictionary.length, 4) else 0L
    val table = if single || checked then 0L else HeapArrays.bytes(tableSize, 4)
    hashes + table

  private def tableSize: Int = Integer.highestOneBit(math.max(dictionary.length, 4)) * 4

  /** Names the arrays made so far. */
  def visit(out: HeapArrays): Unit =
    val hashes = made
    if hashes ne null then out.held(hashes, HeapArrays.bytes(hashes.length, 4))
    val table = slots
    if table ne null then out.held(table, HeapArrays.bytes(table.length, 4))

  /** The code of `text`, or -1. */
  def codeOf(text: String): Int =
    if !checked || (slots eq null) then dictionary.indexOf(text)
    else
      val table = slots
      table(slotOf(table, text)) - 1

  private def indexed(hashes: Array[Int]): Array[Int] =
    val table = new Array[Int](tableSize)
    var code = 0
    var fresh = true
    while fresh && code < dictionary.length do
      if !dictionary.encoded && (dictionary(code) eq null) then fresh = false
      else
        val at = slotOf(table, hashes, code)
        if table(at) != 0 then fresh = false
        else table(at) = code + 1
      code += 1
    if fresh then table else null

  // A string hash keeps short, similar strings close together.
  private def home(hash: Int, mask: Int): Int =
    (hash * 0x9e3779b1) >>> Integer.numberOfLeadingZeros(mask)

  /** The slot that holds the text of entry `code`, or the empty one where it would go. */
  private def slotOf(table: Array[Int], hashes: Array[Int], code: Int): Int =
    val mask = table.length - 1
    val hash = hashes(code)
    var at = home(hash, mask)
    while table(at) != 0 &&
      !(hashes(table(at) - 1) == hash && dictionary.same(table(at) - 1, dictionary, code))
    do at = (at + 1) & mask
    at

  /** The slot that holds `text`, or an empty one. */
  private def slotOf(table: Array[Int], text: String): Int =
    val hashes = values
    val mask = table.length - 1
    val hash = text.hashCode
    var at = home(hash, mask)
    while table(at) != 0 &&
      !(hashes(table(at) - 1) == hash && dictionary(table(at) - 1).equals(text))
    do at = (at + 1) & mask
    at

private[scarlet] object DictHashes:
  /** Hashes that were already at hand. Retains `hashes`. */
  def of(dictionary: Array[String], hashes: Array[Int]): DictHashes =
    of(Texts.of(dictionary), hashes)

  def of(dictionary: Texts, hashes: Array[Int]): DictHashes =
    require(
      hashes.length == dictionary.length,
      s"${hashes.length} hashes for ${dictionary.length} strings",
    )
    val out = new DictHashes(dictionary)
    out.made = hashes
    out

  /** [[of]] for a dictionary in which no string repeats. */
  def ofDistinct(dictionary: Array[String], hashes: Array[Int]): DictHashes =
    ofDistinct(Texts.of(dictionary), hashes)

  def ofDistinct(dictionary: Texts, hashes: Array[Int]): DictHashes =
    val out = of(dictionary, hashes)
    out.single = true
    out
