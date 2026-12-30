package com.ewoodbury.scarlet.core.internal

import java.nio.charset.StandardCharsets
import java.util.Arrays

/**
 * Collects the text of up to `rows` rows into one dictionary, from bytes. A text seen before gets
 * the code it had, so nothing is copied twice and no string is made.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[scarlet] final class TextGather(rows: Int):
  import TextGather.*

  // A code plus one, by the `String.hashCode` of its text. Zero is empty.
  private val slots = new Array[Int](Integer.highestOneBit(math.max(rows, 4)) * 4)
  private val mask = slots.length - 1
  private val hashes = new Array[Int](rows)
  private val starts = new Array[Int](rows + 1)
  private var bytes = Array.emptyByteArray
  private var count = 0
  // How much the last dictionary held, which is about what the next one will.
  private var expected = 1024
  // Every entry so far, once one of them cannot stay in `bytes`.
  private var strings: Array[String] = null
  private var ascii = true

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
    val mixed = hash * 0x9e3779b1
    var slot = (mixed ^ (mixed >>> 16)) & mask
    var code = slots(slot) - 1
    while code >= 0 && (hashes(code) != hash ||
        !Arrays.equals(bytes, starts(code), starts(code + 1), source, from, until))
    do
      slot = (slot + 1) & mask
      code = slots(slot) - 1
    if code >= 0 then code else append(source, from, until - from, hash, slot)

  def add(text: String): Int =
    val encoded = text.getBytes(StandardCharsets.UTF_8)
    add(encoded, 0, encoded.length)

  private def append(source: Array[Byte], from: Int, length: Int, hash: Int, slot: Int): Int =
    val at = starts(count)
    if length > Limit - at then
      toStrings()
      addString(TextBytes.string(source, from, from + length))
    else
      if at + length > bytes.length then
        val room = math.max(math.max(at + length, expected), math.min(at.toLong * 2L, Limit).toInt)
        bytes = Arrays.copyOf(bytes, room)
      System.arraycopy(source, from, bytes, at, length)
      hashes(count) = hash
      count += 1
      starts(count) = at + length
      slots(slot) = count
      count - 1

  private def addString(text: String): Int =
    strings(count) = text
    count += 1
    count - 1

  private def toStrings(): Unit =
    val out = new Array[String](hashes.length)
    var code = 0
    while code < count do
      out(code) = TextBytes.string(bytes, starts(code), starts(code + 1))
      code += 1
    strings = out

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
    bytes = Array.emptyByteArray
    strings = null
    ascii = true
    count = 0
    Arrays.fill(slots, 0)
    out

private[scarlet] object TextGather:
  /** The most bytes one dictionary holds. Longer text is kept as strings. */
  private inline val Limit = 1 << 30
