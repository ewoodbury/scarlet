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
 *
 * Only a small dictionary of bytes keeps the strings it makes. The strings of short texts take
 * several times what the bytes do, nobody counts them, and a scan holds a dictionary for as long
 * as its rows.
 *
 * A picked dictionary holds no text. Entry `i` is an entry of another dictionary, one of `leaves`,
 * so a table of long strings costs eight bytes for each. `refs(i)` has the leaf in its high half
 * and the entry of the leaf in its low half. A leaf is never picked itself.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[scarlet] final class Texts private (
    bytes: Array[Byte],
    starts: Array[Int],
    gap: Int,
    val length: Int,
    val ascii: Boolean,
    given0: Array[String],
    val leaves: Array[Texts],
    val refs: Array[Long],
    keepsAll: Boolean,
):
  @volatile private var made: Array[String] = given0
  @volatile private var complete = given0 ne null

  /** Whether the entries are held as bytes. */
  def encoded: Boolean = (bytes ne null) || (leaves ne null)

  def picked: Boolean = leaves ne null

  private inline def leaf(code: Int): Texts = leaves((refs(code) >>> 32).toInt)

  private inline def end(code: Int): Int = starts(code + 1) - gap

  private def strings: Array[String] =
    val held = made
    if held ne null then held
    else
      synchronized {
        if made eq null then made = new Array[String](length)
        made
      }

  /** Whether [[apply]] gives the same string each time. */
  lazy val keeps: Boolean =
    !encoded || keepsAll || (length <= Texts.KeptBytes / HeapArrays.EmptyString &&
      length * HeapArrays.EmptyString + textBytes <= Texts.KeptBytes)

  /** The string of the entry. A large dictionary of bytes makes it again each time. */
  def apply(code: Int): String =
    val known = made
    if (known ne null) && (known(code) ne null) then known(code)
    else if !encoded then null
    else
      val text =
        if picked then leaf(code).text(refs(code).toInt)
        else TextBytes.string(bytes, starts(code), end(code))
      if keeps then strings(code) = text
      text

  /** The string of the entry, kept here for a reader that holds it about as long as this. */
  def shared(code: Int): String =
    val text = apply(code)
    if !keeps then
      val held = strings
      if held(code) eq null then held(code) = text
      held(code)
    else text

  /**
   * The same entries, with strings of their own that are all kept. For a reader of many batches
   * that counts them, so that nobody else holds them after it.
   */
  def keeping: Texts =
    if keeps then this
    else new Texts(bytes, starts, gap, length, ascii, null, leaves, refs, keepsAll = true)

  /** The string of one entry of a leaf, which keeps no copy of it. */
  private def text(code: Int): String = TextBytes.string(bytes, starts(code), end(code))

  /**
   * Every entry as a string. The same array each time, which nobody writes. This keeps the strings
   * of a large dictionary too, so ask for one entry at a time where that will do.
   */
  def all: Array[String] =
    val held = strings
    if !complete then
      var code = 0
      while code < length do
        if held(code) eq null then held(code) = apply(code)
        code += 1
      complete = true
    held

  /** The UTF-8 length of the entry. Only for [[encoded]] entries, like the next three. */
  def size(code: Int): Int =
    if picked then leaf(code).size(refs(code).toInt) else end(code) - starts(code)

  /** The bytes this keeps from being freed. Zero for a picked dictionary. */
  def kept: Int = if bytes eq null then 0 else bytes.length

  /** Whether entry `code` is the bytes of `text` from `from` until `until`. */
  def holds(code: Int, text: Array[Byte], from: Int, until: Int): Boolean =
    if picked then leaf(code).holds(refs(code).toInt, text, from, until)
    else Arrays.equals(bytes, starts(code), end(code), text, from, until)

  def copyTo(code: Int, target: Array[Byte], at: Int): Unit =
    if picked then leaf(code).copyTo(refs(code).toInt, target, at)
    else System.arraycopy(bytes, starts(code), target, at, size(code))

  /** Adds entry `code` to `gather`, and gives its code there. */
  def addTo(gather: TextGather, code: Int): Int =
    if picked then leaf(code).addTo(gather, refs(code).toInt)
    else if bytes eq null then gather.add(made(code))
    else gather.add(bytes, starts(code), end(code))

  /** The bytes and where each entry starts in them, of entries that are [[packed]]. */
  def stored: (Array[Byte], Array[Int]) = (bytes, starts)

  /** The same entries in arrays of their own. All of them together must fit one array. */
  def packed: Texts =
    val from = new Array[Int](length + 1)
    var code = 0
    while code < length do
      from(code + 1) = Math.addExact(from(code), size(code))
      code += 1
    val out = new Array[Byte](from(length))
    code = 0
    while code < length do
      copyTo(code, out, from(code))
      code += 1
    Texts.trusted(out, from, length, ascii)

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

  private lazy val textBytes: Long =
    if picked then
      refs.iterator.take(length).map(ref => leaves((ref >>> 32).toInt).size(ref.toInt).toLong).sum
    else (starts(length) - starts(0)).toLong

  /** What the strings take that reading `reads` entries can still make. */
  def unmade(reads: Int): Long =
    if !encoded || complete || length == 0 then 0L
    else
      val most = math.min(reads, length)
      val slots = if made eq null then HeapArrays.bytes(length, HeapArrays.Reference) else 0L
      slots + made(most.toLong)

  /** What `count` strings of these entries take, when each of them is made anew. */
  def made(count: Long): Long =
    if !encoded || complete || length == 0 then 0L
    else count * HeapArrays.EmptyString + (textBytes.toDouble / length * count).toLong

  /** Names the arrays the entries take. Strings made from bytes are counted once all are made. */
  def visit(out: HeapArrays): Unit =
    if picked then
      out.held(refs, HeapArrays.bytes(refs.length, 8))
      leaves.foreach(leaf => out.within(leaf)(leaf.visit))
    else if encoded then
      out.held(bytes, HeapArrays.bytes(bytes.length, 1))
      out.held(starts, HeapArrays.bytes(starts.length, 4))
    val held = made
    if held ne null then
      val slots = HeapArrays.bytes(held.length, HeapArrays.Reference)
      val text =
        if !encoded then stringBytes
        else if complete then length * HeapArrays.EmptyString + textBytes
        else 0L
      out.held(held, slots + text)

  /** `String.hashCode` of the entry, or zero for a null one. */
  def hash(code: Int): Int =
    if bytes ne null then TextBytes.hash(bytes, starts(code), end(code))
    else if picked then leaf(code).hash(refs(code).toInt)
    else
      val text = made(code)
      if text eq null then 0 else text.hashCode

  /** `String.length` of the entry. */
  def units(code: Int): Int =
    if picked then leaf(code).units(refs(code).toInt)
    else if bytes eq null then made(code).length
    else if ascii then size(code)
    else TextBytes.units(bytes, starts(code), end(code))

  /** [[TextBytes.lead]] of the entry. */
  def lead(code: Int): Long =
    if bytes ne null then TextBytes.lead(bytes, starts(code), end(code))
    else if picked then leaf(code).lead(refs(code).toInt)
    else
      val text = made(code)
      if text eq null then 0L else TextBytes.lead(text)

  /** [[TextRule.compare]] of entries `left` and `right` without decoding strings. */
  def compare(left: Int, right: Int): Int =
    if left == right then 0
    else if bytes ne null then
      Arrays.compareUnsigned(bytes, starts(left), end(left), bytes, starts(right), end(right))
    else if picked then leaf(left).compareTo(refs(left).toInt, leaf(right), refs(right).toInt)
    else TextRule.compare(made(left), made(right))

  /** [[TextRule.compare]] of entry `left` and entry `right` of `other`. */
  def compareTo(left: Int, other: Texts, right: Int): Int =
    if picked then leaf(left).compareTo(refs(left).toInt, other, right)
    else if encoded && other.encoded then -other.compareWith(right, bytes, starts(left), end(left))
    else TextRule.compare(apply(left), other(right))

  private def compareWith(code: Int, other: Array[Byte], from: Int, until: Int): Int =
    if picked then leaf(code).compareWith(refs(code).toInt, other, from, until)
    else Arrays.compareUnsigned(bytes, starts(code), end(code), other, from, until)

  /** Whether entry `code` is the same text as entry `at` of `other`. */
  def same(code: Int, other: Texts, at: Int): Boolean =
    if picked then leaf(code).same(refs(code).toInt, other, at)
    else if encoded && other.encoded then other.holds(at, bytes, starts(code), end(code))
    else apply(code) == other(at)

  /** The first entry that is `text`, or -1. */
  def indexOf(text: String): Int =
    var code = 0
    if !encoded then while code < length && made(code) != text do code += 1
    else
      val wanted = text.getBytes(StandardCharsets.UTF_8)
      // Half of a surrogate pair has no UTF-8 form, so no entry can hold it.
      if TextBytes.string(wanted, 0, wanted.length) != text then code = length
      else while code < length && !holds(code, wanted, 0, wanted.length) do code += 1
    if code < length then code else -1

private[scarlet] object Texts:

  /** How many strings are read to tell how long they are. */
  private inline val Sampled = 256

  /** A dictionary whose strings take no more than this keeps them. */
  private inline val KeptBytes = 1L << 18

  val empty: Texts = of(Array.empty[String])

  /** Retains `strings`. */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def of(strings: Array[String]): Texts =
    new Texts(null, null, 0, strings.length, false, strings, null, null, false)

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
    val out = new Texts(bytes, starts, gap, count, ascii, null, null, null, false)
    if good then out else of(out.all)

  /** [[checked]] for entries without gaps that are known to be well formed. */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def trusted(bytes: Array[Byte], starts: Array[Int], count: Int, ascii: Boolean): Texts =
    new Texts(bytes, starts, 0, count, ascii, null, null, null, false)

  /** Entries of `leaves`, none of which is picked and all of which are encoded. Retains both. */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def pick(leaves: Array[Texts], refs: Array[Long], count: Int, ascii: Boolean): Texts =
    new Texts(null, null, 0, count, ascii, null, leaves, refs, false)
