package com.ewoodbury.scarlet.core.internal

import java.nio.charset.StandardCharsets
import java.util.Arrays

/**
 * The entries of one string dictionary. They are strings, or well-formed UTF-8 bytes that become
 * strings one at a time when a reader asks. The hash, the length and equality need no string.
 *
 * Entry `i` is `bytes` from `starts(i)` until `gap` bytes before `starts(i + 1)`. Neither array
 * changes after this is made. `ascii` is true when every byte is known to be ASCII. Threads may
 * share it: two of them can make the same string twice, and either one serves.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[scarlet] final class Texts private (
    bytes: Array[Byte],
    starts: Array[Int],
    gap: Int,
    val length: Int,
    val ascii: Boolean,
    given0: Array[String],
):
  @volatile private var made: Array[String] = given0
  @volatile private var complete = given0 ne null

  /** Whether the entries are held as bytes. */
  def encoded: Boolean = bytes ne null

  private inline def end(code: Int): Int = starts(code + 1) - gap

  private def strings: Array[String] =
    val held = made
    if held ne null then held
    else
      synchronized {
        if made eq null then made = new Array[String](length)
        made
      }

  def apply(code: Int): String =
    val held = strings
    val known = held(code)
    if (known ne null) || (bytes eq null) then known
    else
      val text = TextBytes.string(bytes, starts(code), end(code))
      held(code) = text
      text

  /** Every entry as a string. The same array each time, which nobody writes. */
  def all: Array[String] =
    val held = strings
    if !complete then
      var code = 0
      while code < length do
        val _ = apply(code)
        code += 1
      complete = true
    held

  /** The UTF-8 length of the entry. Only for [[encoded]] entries, like the next three. */
  def size(code: Int): Int = end(code) - starts(code)

  /** About how many bytes `count` such entries take. */
  def sizeOf(count: Int): Long =
    if length == 0 then 0L else (starts(length) - starts(0)).toLong * count / length

  /** Whether entry `code` is the bytes of `text` from `from` until `until`. */
  def holds(code: Int, text: Array[Byte], from: Int, until: Int): Boolean =
    Arrays.equals(bytes, starts(code), end(code), text, from, until)

  def copyTo(code: Int, target: Array[Byte], at: Int): Unit =
    System.arraycopy(bytes, starts(code), target, at, size(code))

  /**
   * The entries one after another, and where each starts, with the end of the last one behind. The
   * second array has no room to spare, so nobody who appends to it can write to this one.
   */
  def packed: (Array[Byte], Array[Int]) =
    if gap == 0 && starts(0) == 0 && starts.length == length + 1 then (bytes, starts)
    else
      val from = new Array[Int](length + 1)
      var code = 0
      while code < length do
        from(code + 1) = from(code) + size(code)
        code += 1
      val out = new Array[Byte](from(length))
      code = 0
      while code < length do
        copyTo(code, out, from(code))
        code += 1
      (out, from)

  /** What `count` strings take, from the sizes of a few hundred of them. */
  private lazy val stringBytes: Long =
    if length == 0 then 0L
    else
      val step = math.max(length / Texts.Sampled, 1)
      var units = 0L
      var read = 0
      var code = 0
      while code < length do
        val text = given0(code)
        if text ne null then units += text.length
        read += 1
        code += step
      length * HeapArrays.EmptyString + units * length / read

  /** Names the arrays the entries take. Strings made from bytes are counted once all are made. */
  def visit(out: HeapArrays): Unit =
    if encoded then
      out.held(bytes, HeapArrays.bytes(bytes.length, 1))
      out.held(starts, HeapArrays.bytes(starts.length, 4))
    val held = made
    if held ne null then
      val slots = HeapArrays.bytes(held.length, HeapArrays.Reference)
      val text =
        if !encoded then stringBytes
        else if complete then length * HeapArrays.EmptyString + sizeOf(length)
        else 0L
      out.held(held, slots + text)

  /** `String.hashCode` of the entry, or zero for a null one. */
  def hash(code: Int): Int =
    if bytes ne null then TextBytes.hash(bytes, starts(code), end(code))
    else
      val text = made(code)
      if text eq null then 0 else text.hashCode

  /** `String.length` of the entry. */
  def units(code: Int): Int =
    if bytes eq null then made(code).length
    else if ascii then size(code)
    else TextBytes.units(bytes, starts(code), end(code))

  /** Whether entry `code` is the same text as entry `at` of `other`. */
  def same(code: Int, other: Texts, at: Int): Boolean =
    if encoded && other.encoded then other.holds(at, bytes, starts(code), end(code))
    else apply(code) == other(at)

  /** The first entry that is `text`, or -1. */
  def indexOf(text: String): Int =
    var code = 0
    if bytes eq null then while code < length && made(code) != text do code += 1
    else
      val wanted = text.getBytes(StandardCharsets.UTF_8)
      // Half of a surrogate pair has no UTF-8 form, so no entry can hold it.
      if TextBytes.string(wanted, 0, wanted.length) != text then code = length
      else while code < length && !holds(code, wanted, 0, wanted.length) do code += 1
    if code < length then code else -1

private[scarlet] object Texts:

  /** How many strings are read to tell how long they are. */
  private inline val Sampled = 256

  val empty: Texts = of(Array.empty[String])

  /** Retains `strings`. */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def of(strings: Array[String]): Texts = new Texts(null, null, 0, strings.length, false, strings)

  /**
   * Retains both arrays. Entry `i` is `bytes` from `starts(i)` until `starts(i + 1) - gap`. Bytes
   * that are not well formed are read as strings at once, because two different ones can decode to
   * equal strings.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def checked(bytes: Array[Byte], starts: Array[Int], gap: Int, count: Int): Texts =
    var ascii = true
    var good = true
    var code = 0
    while good && code < count do
      val until = starts(code + 1) - gap
      val at = TextBytes.asciiEnd(bytes, starts(code), until)
      if at < until then
        ascii = false
        good = TextBytes.wellFormed(bytes, at, until)
      code += 1
    val out = new Texts(bytes, starts, gap, count, ascii, null)
    if good then out else of(out.all)

  /** [[checked]] for entries without gaps that are known to be well formed. */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def trusted(bytes: Array[Byte], starts: Array[Int], count: Int, ascii: Boolean): Texts =
    new Texts(bytes, starts, 0, count, ascii, null)
