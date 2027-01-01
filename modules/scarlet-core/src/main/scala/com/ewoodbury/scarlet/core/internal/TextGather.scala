package com.ewoodbury.scarlet.core.internal

import java.nio.charset.StandardCharsets
import java.util.Arrays

/**
 * Collects the text of rows into one dictionary, from bytes. A text seen before gets the code it
 * had, so nothing is copied twice and no string is made.
 *
 * There is room for `rows` different texts at first, and it grows. `room` is told the bytes of
 * each array before it is made, and gets a negative count when one is dropped.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[scarlet] final class TextGather(rows: Int, room: Long => Unit = _ => ()):
  import TextGather.*

  room(tables(rows))

  // A code plus one, by the `String.hashCode` of its text. Zero is empty.
  private var slots = new Array[Int](Integer.highestOneBit(math.max(rows, 4)) * 4)
  private var mask = slots.length - 1
  private var hashes = new Array[Int](rows)
  private var starts = new Array[Int](rows + 1)
  private var bytes = Array.emptyByteArray
  private var count = 0
  // How much the last dictionary held, which is about what the next one will.
  private var expected = 1024
  // Every entry so far, once one of them cannot stay in `bytes`.
  private var strings: Array[String] = null
  private var ascii = true
  // What the strings take, and how much of it `room` was told.
  private var used = 0L
  private var counted = 0L

  /** The code of the text in `source` from `from` until `until`. */
  def add(source: Array[Byte], from: Int, until: Int): Int =
    if strings ne null then addString(TextBytes.string(source, from, until))
    else
      var hash = 0
      var at = from
      var words = true
      while words && at <= until - 8 do
        val word = TextBytes.Longs.get(source, at): Long
        if (word & TextBytes.High) == 0L then
          hash = hash * TextBytes.Eighth + TextBytes.eight(word)
          at += 8
        else words = false
      while at < until && source(at) >= 0 do
        hash = hash * 31 + source(at)
        at += 1
      if at == until then find(source, from, until, hash)
      else
        val all = TextBytes.checkedHash(hash, source, at, until)
        if all >= 0L then
          ascii = false
          find(source, from, until, all.toInt)
        else
          toStrings()
          addString(TextBytes.string(source, from, until))

  private def find(source: Array[Byte], from: Int, until: Int, hash: Int): Int =
    var slot = home(hash)
    var code = slots(slot) - 1
    while code >= 0 && (hashes(code) != hash ||
        !Arrays.equals(bytes, starts(code), starts(code + 1), source, from, until))
    do
      slot = (slot + 1) & mask
      code = slots(slot) - 1
    if code >= 0 then code
    else if count < hashes.length then append(source, from, until - from, hash, slot)
    else
      grow()
      find(source, from, until, hash)

  /** Adds entry `code` of `texts`. */
  def add(texts: Texts, code: Int): Int = texts.addTo(this, code)

  /** The arrays for `count` texts, without the bytes. */
  private def tables(count: Int): Long =
    HeapArrays.bytes(Integer.highestOneBit(math.max(count, 4)) * 4, 4) +
      HeapArrays.bytes(count, 4) + HeapArrays.bytes(count + 1, 4)

  private def grow(): Unit =
    val (before, next) = (hashes.length, math.max(hashes.length * 2, 16))
    room(tables(next))
    hashes = Arrays.copyOf(hashes, next)
    starts = Arrays.copyOf(starts, next + 1)
    if strings ne null then
      room(HeapArrays.bytes(next, HeapArrays.Reference))
      strings = Arrays.copyOf(strings, next)
      room(-HeapArrays.bytes(before, HeapArrays.Reference))
    slots = new Array[Int](Integer.highestOneBit(math.max(next, 4)) * 4)
    mask = slots.length - 1
    // Every text so far is a different one, so its hash is enough to place it.
    if strings eq null then
      var code = 0
      while code < count do
        var slot = home(hashes(code))
        while slots(slot) != 0 do slot = (slot + 1) & mask
        slots(slot) = code + 1
        code += 1
    room(-tables(before))

  private def home(hash: Int): Int =
    val mixed = hash * 0x9e3779b1
    (mixed ^ (mixed >>> 16)) & mask

  def add(text: String): Int =
    val encoded = text.getBytes(StandardCharsets.UTF_8)
    if paired(text) then add(encoded, 0, encoded.length)
    else
      if strings eq null then toStrings()
      addString(text)

  /** False when `text` has half of a surrogate pair, which has no UTF-8 form. */
  private def paired(text: String): Boolean =
    var at = 0
    var good = true
    while good && at < text.length do
      if Character.isSurrogate(text.charAt(at)) then
        good = Character.isSupplementaryCodePoint(text.codePointAt(at))
        at += 1
      at += 1
    good

  private def append(source: Array[Byte], from: Int, length: Int, hash: Int, slot: Int): Int =
    val at = starts(count)
    if length > Limit - at then
      toStrings()
      addString(TextBytes.string(source, from, from + length))
    else
      if at + length > bytes.length then
        val size = math.max(math.max(at + length, expected), math.min(at.toLong * 2L, Limit).toInt)
        val before = bytes.length
        room(HeapArrays.bytes(size, 1))
        bytes = Arrays.copyOf(bytes, size)
        room(-HeapArrays.bytes(before, 1))
      System.arraycopy(source, from, bytes, at, length)
      hashes(count) = hash
      count += 1
      starts(count) = at + length
      slots(slot) = count
      count - 1

  private def addString(text: String): Int =
    if count == hashes.length then grow()
    addText(HeapArrays.EmptyString + text.length)
    strings(count) = text
    count += 1
    count - 1

  private def addText(bytes: Long): Unit =
    used += bytes
    if used > counted then
      val step = math.max(StringStep, used - counted)
      room(step)
      counted += step

  private def toStrings(): Unit =
    room(HeapArrays.bytes(hashes.length, HeapArrays.Reference))
    addText(count * HeapArrays.EmptyString + starts(count))
    val out = new Array[String](hashes.length)
    var code = 0
    while code < count do
      out(code) = TextBytes.string(bytes, starts(code), starts(code + 1))
      code += 1
    strings = out

  /** How many texts there are. */
  def size: Int = count

  /** The dictionary so far with its hashes, which does not change when more is added. */
  def view: (Texts, DictHashes) =
    if strings ne null then
      val texts = Texts.of(Arrays.copyOf(strings, count))
      (texts, new DictHashes(texts))
    else
      val end = starts(count)
      if bytes.length - end > bytes.length / 8 then
        val before = bytes.length
        room(HeapArrays.bytes(end, 1))
        bytes = Arrays.copyOf(bytes, end)
        room(-HeapArrays.bytes(before, 1))
      val texts = Texts.trusted(bytes, Arrays.copyOf(starts, count + 1), count, ascii)
      (texts, DictHashes.ofDistinct(texts, Arrays.copyOf(hashes, count)))

  /** The dictionary with its hashes. This is empty again after it, and shares no array with it. */
  def take(): (Texts, DictHashes) =
    val out =
      if strings ne null then
        val texts = Texts.of(Arrays.copyOf(strings, count))
        (texts, new DictHashes(texts))
      else
        val texts = Texts.trusted(bytes, Arrays.copyOf(starts, count + 1), count, ascii)
        (texts, DictHashes.ofDistinct(texts, Arrays.copyOf(hashes, count)))
    expected = math.max(starts(count) + (starts(count) >>> 3), 64)
    val left =
      if strings eq null then 0L else HeapArrays.bytes(strings.length, HeapArrays.Reference)
    room(-HeapArrays.bytes(bytes.length, 1) - left - counted)
    used = 0L
    counted = 0L
    bytes = Array.emptyByteArray
    strings = null
    ascii = true
    count = 0
    Arrays.fill(slots, 0)
    out

private[scarlet] object TextGather:
  /** The most bytes one dictionary holds. Longer text is kept as strings. */
  private inline val Limit = 1 << 30

  /** Strings are counted this many bytes at a time. */
  private val StringStep = 1L << 18
