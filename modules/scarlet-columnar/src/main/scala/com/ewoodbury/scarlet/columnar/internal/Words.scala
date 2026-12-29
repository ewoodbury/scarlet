package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

import com.ewoodbury.scarlet.core.internal.{DictHashes, Texts}

/**
 * First-seen strings, interned by open addressing: `slots` holds code+1 per occupied slot (0 is
 * empty), the entries and their cached `hashes` are append-only per code, probing is linear over a
 * power-of-two `mask`, and slots double when the load passes 0.5. Confined to construction;
 * [[toTexts]] is the published dictionary, in first-seen order.
 *
 * The entries are UTF-8 bytes in one array while every entry came from such a dictionary, and
 * strings otherwise. The first string that arrives turns the bytes held into strings.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[columnar] final class Words(initialSlots: Int, initialEntries: Int):
  private var slots = new Array[Int](initialSlots)
  private var mask = slots.length - 1
  private var size = 0
  private var hashes = new Array[Int](initialEntries)
  // True after [[adopt]], until a string has to be looked up.
  private var unindexed = false

  // Exactly one of `strings` and `bytes` is not null.
  private var strings: Array[String] = new Array[String](initialEntries)
  private var bytes: Array[Byte] = null
  // Entry `i` is `bytes` from `starts(i)` until `starts(i + 1)`.
  private var starts: Array[Int] = null
  // How much of `bytes` this table may write. Adopted bytes belong to their column.
  private var room = 0
  private var ascii = true

  /**
   * Takes the dictionary of `column` as the first entries of an empty table: the id of each code
   * is the code. False when the table has entries, or the dictionary may repeat a string. The
   * arrays are shared and never written, because a new entry finds them full.
   */
  def adopt(column: DictUtf8Column): Boolean =
    val store = column.hashStore
    val texts = column.texts
    if size > 0 || !store.knownDistinct || texts.length == 0 then false
    else
      hashes = store.values
      size = texts.length
      unindexed = true
      if texts.encoded then
        val (held, ends) = texts.packed
        strings = null
        bytes = held
        starts = ends
        room = ends(size)
        ascii = texts.ascii
      else strings = texts.all
      true

  private def index(): Unit =
    unindexed = false
    val space = Integer.highestOneBit(math.max(size, 8)) * 4
    mask = space - 1
    slots = new Array[Int](space)
    place()

  /** The `hashCode` of the string `code` stands for. */
  def hashOf(code: Int): Int = hashes(code)

  def intern(text: String): Int = intern(text, text.hashCode())

  /** [[intern]] of a string whose `hashCode` is already at hand. */
  def intern(text: String, hash: Int): Int =
    if strings eq null then toStrings()
    if unindexed then index()
    var slot = mix(hash) & mask
    var code = slots(slot) - 1
    while code >= 0 &&
      (hashes(code) != hash || ((strings(code) ne text) && strings(code) != text))
    do
      slot = (slot + 1) & mask
      code = slots(slot) - 1
    if code >= 0 then code
    else
      if size == strings.length then strings = Arrays.copyOf(strings, strings.length * 2)
      strings(size) = text
      added(slot, hash)

  /** [[intern]] of entry `at` of `texts`, whose `hashCode` is `hash`. */
  def intern(texts: Texts, at: Int, hash: Int): Int =
    if size == 0 && texts.encoded && (bytes eq null) then
      strings = null
      // One array of about the right size, in place of one for each doubling.
      room = math.max(1024L, math.min(texts.sizeOf(hashes.length), Words.MostGuessed)).toInt
      bytes = new Array[Byte](room)
      starts = new Array[Int](hashes.length + 1)
    if (bytes eq null) || !texts.encoded then intern(texts(at), hash)
    else
      if unindexed then index()
      var slot = mix(hash) & mask
      var code = slots(slot) - 1
      while code >= 0 &&
        (hashes(code) != hash || !texts.holds(at, bytes, starts(code), starts(code + 1)))
      do
        slot = (slot + 1) & mask
        code = slots(slot) - 1
      if code >= 0 then code
      else append(texts, at, hash, slot)

  private def append(texts: Texts, at: Int, hash: Int, slot: Int): Int =
    val length = texts.size(at)
    val from = starts(size)
    if length > Words.MostBytes - from then intern(texts(at), hash)
    else
      if from + length > room then
        room = math.max(math.max(from + length, 1024), math.min(from * 2L, Words.MostBytes).toInt)
        bytes = Arrays.copyOf(bytes, room)
      if size + 1 == starts.length then starts = Arrays.copyOf(starts, size * 2 + 1)
      texts.copyTo(at, bytes, from)
      starts(size + 1) = from + length
      ascii = ascii && texts.ascii
      added(slot, hash)

  private def added(slot: Int, hash: Int): Int =
    if size == hashes.length then hashes = Arrays.copyOf(hashes, hashes.length * 2)
    hashes(size) = hash
    size += 1
    slots(slot) = size
    if size * 2 > slots.length then growSlots()
    size - 1

  private def toStrings(): Unit =
    val out = new Array[String](math.max(hashes.length, 1))
    System.arraycopy(held.all, 0, out, 0, size)
    strings = out
    bytes = null
    starts = null

  /** Mixes the full [[String.hashCode]] so every character feeds the probe start. */
  private def mix(hash: Int): Int =
    val mixed = hash * 0x9e3779b1
    mixed ^ (mixed >>> 16)

  private def growSlots(): Unit =
    val grown = new Array[Int](slots.length * 2)
    mask = grown.length - 1
    slots = grown
    place()

  private def place(): Unit =
    var code = 0
    while code < size do
      var slot = mix(hashes(code)) & mask
      while slots(slot) != 0 do slot = (slot + 1) & mask
      slots(slot) = code + 1
      code += 1

  /** The entries over this table's own arrays, for a reader that is done before the next entry. */
  private def held: Texts = Texts.trusted(bytes, starts, size, ascii)

  /** The entries so far. A later entry does not change them. */
  def toTexts: Texts =
    if bytes eq null then Texts.of(Arrays.copyOf(strings, size))
    else
      // Later entries go behind these bytes, so only an array at most half full is worth a copy.
      val used = starts(size)
      val kept = if bytes.length - used > used then Arrays.copyOf(bytes, used) else bytes
      Texts.trusted(kept, Arrays.copyOf(starts, size + 1), size, ascii)

  def toArray: Array[String] = toTexts.all

  def count: Int = size

  /** A column of codes this table gave. */
  def column(codes: Array[Int], validity: Validity, length: Int): DictUtf8Column =
    val texts = toTexts
    val store = DictHashes.ofDistinct(texts, Arrays.copyOf(hashes, size))
    DictUtf8Column.hashed(texts, store, codes, validity, length)

private[columnar] object Words:
  /** The most bytes one table holds. A table with more text keeps strings. */
  private inline val MostBytes = 1 << 30

  /** The largest first array that a guess may ask for. */
  private inline val MostGuessed = 4L << 20

  def empty: Words = new Words(16, 16)

  /** Pre-sized open-addressing table for roughly `expected` distinct strings. */
  def withExpected(expected: Int): Words =
    val capped = math.min(math.max(16, expected), 1 << 16)
    val targetSlots = math.min(1 << 17, math.max(16, nextPow2(capped * 2)))
    new Words(targetSlots, capped)

  private def nextPow2(n: Int): Int =
    val v = Integer.highestOneBit(math.max(1, n - 1)) << 1
    if v > 0 then v else 1 << 30
