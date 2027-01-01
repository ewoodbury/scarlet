package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

import com.ewoodbury.scarlet.core.internal.{
  DictHashes,
  HeapArrays,
  MemoryScope,
  Reservation,
  Texts,
}

/**
 * First-seen strings, interned by open addressing: `slots` holds code+1 per occupied slot (0 is
 * empty), the entries and their cached `hashes` are append-only per code, probing is linear over a
 * power-of-two `mask`, and slots double when the load passes 0.5. Confined to construction;
 * [[toTexts]] is the published dictionary, in first-seen order.
 *
 * While every entry comes from a dictionary of UTF-8 bytes, an entry is only a reference into that
 * dictionary, and no text is copied. The first string that arrives turns the entries into strings.
 *
 * `room` gets the bytes of each array before it is made. The strings are the caller's.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[columnar] final class Words(
    initialSlots: Int,
    initialEntries: Int,
    room: Reservation = new Reservation(None),
):
  room.add(
    HeapArrays.bytes(initialSlots, 4) + HeapArrays.bytes(initialEntries, 4) +
      HeapArrays.bytes(initialEntries, HeapArrays.Reference),
  )
  private var slots = new Array[Int](initialSlots)
  private var mask = slots.length - 1
  private var size = 0
  private var hashes = new Array[Int](initialEntries)
  // True after [[adopt]], until a string has to be looked up.
  private var unindexed = false

  // Exactly one of `strings` and `refs` is not null.
  private var strings: Array[String] = new Array[String](initialEntries)
  // The entries as [[Texts.refs]] into the first `leafCount` of `leaves`.
  private var refs: Array[Long] = null
  private var leaves: Array[Texts] = null
  private var leafCount = 0
  private var ascii = true
  // The dictionary the last new entry came from, and the place in `leaves` plus one of each of
  // its leaves.
  private var from: Texts = Texts.empty
  private var places = Array.emptyIntArray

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
        strings = null
        ascii = texts.ascii
        if texts.picked then
          leaves = texts.leaves
          refs = texts.refs
        else
          leaves = Array(texts)
          room.add(HeapArrays.bytes(size, 8))
          refs = new Array[Long](size)
          var code = 0
          while code < size do
            refs(code) = code.toLong
            code += 1
        leafCount = leaves.length
      else strings = texts.all
      true

  private def index(): Unit =
    unindexed = false
    val space = Integer.highestOneBit(math.max(size, 8)) * 4
    slots = allocateSlots(space)
    mask = slots.length - 1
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
      if size == strings.length then
        room.add(HeapArrays.bytes(size * 2, HeapArrays.Reference))
        strings = Arrays.copyOf(strings, size * 2)
        room.add(-HeapArrays.bytes(size, HeapArrays.Reference))
      strings(size) = text
      added(slot, hash)

  /** [[intern]] of entry `at` of `texts`, whose `hashCode` is `hash`. */
  def intern(texts: Texts, at: Int, hash: Int): Int =
    if size == 0 && texts.encoded && (refs eq null) then
      strings = null
      // In place of the strings, which had a reference for each entry.
      room.add(HeapArrays.bytes(hashes.length, 8 - HeapArrays.Reference))
      refs = new Array[Long](hashes.length)
      leaves = new Array[Texts](4)
    if (refs eq null) || !texts.encoded then intern(texts(at), hash)
    else
      if unindexed then index()
      var slot = mix(hash) & mask
      var code = slots(slot) - 1
      while code >= 0 && (hashes(code) != hash || !holds(code, texts, at)) do
        slot = (slot + 1) & mask
        code = slots(slot) - 1
      if code >= 0 then code
      else
        if size == refs.length then
          room.add(HeapArrays.bytes(size * 2, 8))
          refs = Arrays.copyOf(refs, size * 2)
          room.add(-HeapArrays.bytes(size, 8))
        refs(size) = refOf(texts, at)
        added(slot, hash)

  private def holds(code: Int, texts: Texts, at: Int): Boolean =
    val ref = refs(code)
    leaves((ref >>> 32).toInt).same(ref.toInt, texts, at)

  /** Entry `at` of `texts` as a reference into `leaves`, which gets its leaf when that is new. */
  private def refOf(texts: Texts, at: Int): Long =
    if !(from eq texts) then
      from = texts
      room.add(HeapArrays.bytes(if texts.picked then texts.leaves.length else 1, 4))
      places = new Array[Int](if texts.picked then texts.leaves.length else 1)
      ascii = ascii && texts.ascii
    val ref = if texts.picked then texts.refs(at) else at.toLong
    val leaf = (ref >>> 32).toInt
    if places(leaf) == 0 then
      if leafCount == leaves.length then
        room.add(HeapArrays.bytes(leafCount, HeapArrays.Reference))
        leaves = Arrays.copyOf(leaves, leafCount * 2)
        room.add(-HeapArrays.bytes(leafCount, HeapArrays.Reference))
      leaves(leafCount) = if texts.picked then texts.leaves(leaf) else texts
      leafCount += 1
      places(leaf) = leafCount
    ((places(leaf) - 1).toLong << 32) | (ref & 0xffffffffL)

  private def added(slot: Int, hash: Int): Int =
    if size == hashes.length then
      room.add(HeapArrays.bytes(size * 2, 4))
      hashes = Arrays.copyOf(hashes, size * 2)
      room.add(-HeapArrays.bytes(size, 4))
    hashes(size) = hash
    size += 1
    slots(slot) = size
    if size * 2 > slots.length then growSlots()
    size - 1

  private def toStrings(): Unit =
    room.add(HeapArrays.bytes(math.max(hashes.length, 1), HeapArrays.Reference))
    val out = new Array[String](math.max(hashes.length, 1))
    System.arraycopy(held.all, 0, out, 0, size)
    strings = out
    refs = null
    leaves = null
    leafCount = 0
    from = Texts.empty

  /** Mixes the full [[String.hashCode]] so every character feeds the probe start. */
  private def mix(hash: Int): Int =
    val mixed = hash * 0x9e3779b1
    mixed ^ (mixed >>> 16)

  private def growSlots(): Unit =
    val before = HeapArrays.bytes(slots.length, 4)
    room.add(before * 2L)
    val grown = allocateSlots(slots.length * 2)
    mask = grown.length - 1
    slots = grown
    room.add(-before)
    place()

  /**
   * The new slot array, reserved before it is allocated. The charge is only the growth: the old
   * array is still live. Both are released before this returns, and nothing is counted outside a
   * query.
   */
  private def allocateSlots(length: Int): Array[Int] =
    val growth = HeapArrays.bytes(length, 4) - HeapArrays.bytes(slots.length, 4)
    val held = new Reservation(MemoryScope.current)
    try
      if growth > 0L then held.add(growth)
      new Array[Int](length)
    finally held.close()

  private def place(): Unit =
    var code = 0
    while code < size do
      var slot = mix(hashes(code)) & mask
      while slots(slot) != 0 do slot = (slot + 1) & mask
      slots(slot) = code + 1
      code += 1

  /** The entries over this table's own arrays, for a reader that is done before the next entry. */
  private def held: Texts = Texts.pick(leaves, refs, size, ascii)

  /** The entries so far. A later entry does not change them. */
  def toTexts: Texts =
    if refs eq null then Texts.of(Arrays.copyOf(strings, size))
    else
      var used = 0L
      var code = 0
      while code < size do
        used += held(refs(code))
        code += 1
      var kept = 0L
      var leaf = 0
      while leaf < leafCount do
        kept += leaves(leaf).kept
        leaf += 1
      // A few short strings must not keep whole chunks of a file alive. A table for one part of a
      // split uses little of each chunk too, but the other parts use the rest.
      if used <= Words.SmallBytes || (used < kept / Words.Sparse && used < Words.MostBytes) then
        held.packed
      else Texts.pick(Arrays.copyOf(leaves, leafCount), Arrays.copyOf(refs, size), size, ascii)

  private def held(ref: Long): Int = leaves((ref >>> 32).toInt).size(ref.toInt)

  def toArray: Array[String] = toTexts.all

  def count: Int = size

  /** A column of codes this table gave. */
  def column(codes: Array[Int], validity: Validity, length: Int): DictUtf8Column =
    val texts = toTexts
    val store = DictHashes.ofDistinct(texts, Arrays.copyOf(hashes, size))
    DictUtf8Column.hashed(texts, store, codes, validity, length)

private[columnar] object Words:
  /** The most bytes that are packed into one array. */
  private inline val MostBytes = 1L << 30

  /** Text is packed when it is less than one part in this many of what it keeps alive. */
  private inline val Sparse = 32

  /** Text that is packed whatever it comes from, because it is cheap to copy and quick to read. */
  private inline val SmallBytes = 1L << 16

  def empty: Words = new Words(16, 16)

  /** Pre-sized open-addressing table for roughly `expected` distinct strings. */
  def withExpected(expected: Int): Words = withExpected(expected, new Reservation(None))

  /** [[withExpected]], with every array reserved with `room`, which the caller closes. */
  def withExpected(expected: Int, room: Reservation): Words =
    val capped = math.min(math.max(16, expected), 1 << 16)
    val targetSlots = math.min(1 << 17, math.max(16, nextPow2(capped * 2)))
    new Words(targetSlots, capped, room)

  private def nextPow2(n: Int): Int =
    val v = Integer.highestOneBit(math.max(1, n - 1)) << 1
    if v > 0 then v else 1 << 30
