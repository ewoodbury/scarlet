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
private[scarlet] final class DictHashes(dictionary: Array[String]):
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
            val text = dictionary(code)
            if text ne null then out(code) = text.hashCode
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
  def distinct: Boolean =
    if !checked then
      synchronized {
        if !checked then
          slots = indexed(values)
          checked = true
      }
    slots ne null

  /** The code of `text`, or -1. */
  def codeOf(text: String): Int =
    if !checked || (slots eq null) then dictionary.indexOf(text)
    else
      val table = slots
      val at = slotOf(table, text, text.hashCode)
      table(at) - 1

  private def indexed(hashes: Array[Int]): Array[Int] =
    val table = new Array[Int](Integer.highestOneBit(math.max(dictionary.length, 4)) * 4)
    var code = 0
    var fresh = true
    while fresh && code < dictionary.length do
      val text = dictionary(code)
      if text eq null then fresh = false
      else
        val at = slotOf(table, text, hashes(code))
        if table(at) != 0 then fresh = false
        else table(at) = code + 1
      code += 1
    if fresh then table else null

  /** The slot that holds `text`, or the empty one where it would go. */
  private def slotOf(table: Array[Int], text: String, hash: Int): Int =
    val hashes = made
    val mask = table.length - 1
    // A string hash keeps short, similar strings close together.
    var at = (hash * 0x9e3779b1) >>> Integer.numberOfLeadingZeros(mask)
    while table(at) != 0 &&
      !(hashes(table(at) - 1) == hash && dictionary(table(at) - 1).equals(text))
    do at = (at + 1) & mask
    at

private[scarlet] object DictHashes:
  /** Hashes that were already at hand. Retains `hashes`. */
  def of(dictionary: Array[String], hashes: Array[Int]): DictHashes =
    require(
      hashes.length == dictionary.length,
      s"${hashes.length} hashes for ${dictionary.length} strings",
    )
    val out = new DictHashes(dictionary)
    out.made = hashes
    out

  /** [[of]] for a dictionary in which no string repeats. */
  def ofDistinct(dictionary: Array[String], hashes: Array[Int]): DictHashes =
    val out = of(dictionary, hashes)
    out.single = true
    out
