package com.ewoodbury.scarlet.core.internal

import java.text.BreakIterator
import java.util.Locale

import scala.annotation.tailrec

/**
 * String order, UTF-16 length, and the case and trim maps shared by the wide row path and the wide
 * columnar path.
 *
 * Order is by Unicode code point, so a supplementary character orders after every BMP character,
 * as DuckDB's UTF-8 order does. Length is `String.length`. `slice` is 1-based in those same units.
 * A start past the end is empty. The end is exclusive and clamped to the length. `upper` and
 * `lower` map one Unicode code point at a time. `Character.toUpperCase` leaves `ß` unchanged; the
 * map uses `ẞ` so the result matches DuckDB. Default `trim` drops Unicode space separators
 * (`Character.isSpaceChar`) from the named ends. A second argument lists the code points to drop
 * instead. An empty list leaves the string. `concat` joins two strings in order. `concatWs` joins
 * present strings with a separator; an empty list is empty. `left` and `right` take a UTF-16 count
 * from that end; a negative count drops that many units from the other end. `startsWith` and
 * `endsWith` are case-sensitive and treat an empty pattern as a match. `position` is the 1-based
 * UTF-16 start of a needle, or 0 if it is missing; an empty needle is 1. `replace` substitutes
 * each non-overlapping left-to-right occurrence of a search string; an empty search leaves the
 * string. `translate` maps one Unicode code point at a time; a repeated from character keeps the
 * first mapping, a shorter to list deletes, a longer to list ignores the extra, and an empty from
 * leaves the string. `ascii` is the first Unicode code point, or 0 if the string is empty. `chr`
 * of a valid Int32 code point is that character; a value outside 0..10FFFF or a UTF-16 surrogate
 * names the code point. `splitPart` takes a 1-based index; 0 or an out-of-range index is empty,
 * and a negative index counts from the end. An empty delimiter splits by Unicode code point.
 * `repeat` concatenates a positive number of copies; a non-positive count is empty, and a result
 * longer than `Int.MaxValue` units names the count. `reverse` is by Unicode grapheme cluster, so a
 * combining mark stays with its base. `lpad` and `rpad` use a Unicode code-point width; a
 * non-positive width is empty, a longer string is truncated to that many leading code points, and
 * an empty pad is an error only when padding is needed. `LIKE` stays [[LikeMatch]]. Equality of a
 * dictionary string stays on its codes.
 */
private[scarlet] enum TextTrim:
  case Both, Leading, Trailing

private[scarlet] object TextRule:

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def compare(left: String, right: String): Int =
    var li = 0
    var ri = 0
    while li < left.length && ri < right.length do
      val lc = Character.codePointAt(left, li)
      val rc = Character.codePointAt(right, ri)
      if lc != rc then return lc - rc
      li += Character.charCount(lc)
      ri += Character.charCount(rc)
    if li < left.length then 1
    else if ri < right.length then -1
    else 0

  def length(text: String): Int = text.length

  def slice(text: String, start: Int, units: Int): String =
    val count = text.codePointCount(0, text.length)
    val begin = start - 1
    if begin >= count || units <= 0 then ""
    else
      val end = math.min(count.toLong, begin.toLong + units.toLong).toInt
      val from = text.offsetByCodePoints(0, math.max(begin, 0))
      val until = text.offsetByCodePoints(0, end)
      text.substring(from, until)

  def upper(text: String): String = mapCodes(text, toUpper)

  def lower(text: String): String = mapCodes(text, Character.toLowerCase)

  def trim(text: String, end: TextTrim): String = cut(text, end, Character.isSpaceChar)

  def concat(left: String, right: String): String = left.concat(right)

  def concatWs(sep: String, parts: Seq[String]): String = parts.mkString(sep)

  def left(text: String, units: Int): String =
    if units >= 0 then slice(text, 1, units)
    else
      val keep = text.length.toLong + units.toLong
      if keep <= 0L then "" else slice(text, 1, keep.toInt)

  def right(text: String, units: Int): String =
    val count = text.length
    if units >= 0 then
      if units >= count then text
      else if units == 0 then ""
      else slice(text, count - units + 1, units)
    else
      val drop = -units.toLong
      if drop >= count then ""
      else slice(text, (drop + 1L).toInt, (count - drop).toInt)

  def startsWith(text: String, prefix: String): Boolean = text.startsWith(prefix)

  def endsWith(text: String, suffix: String): Boolean = text.endsWith(suffix)

  def contains(text: String, needle: String): Boolean = text.contains(needle)

  /** The 1-based character (code point) start of the needle, or 0 when it is absent. */
  def position(text: String, needle: String): Int =
    val at = text.indexOf(needle)
    if at < 0 then 0 else text.codePointCount(0, at) + 1

  def replace(text: String, from: String, to: String): String =
    if from.isEmpty then text else text.replace(from, to)

  def translate(text: String, from: String, to: String): String =
    if from.isEmpty then text
    else
      val src = from.codePoints.toArray
      val dst = to.codePoints.toArray
      val subst =
        src.zipWithIndex.foldLeft(Map.empty[Int, Option[Int]]) { case (acc, (cp, i)) =>
          if acc.contains(cp) then acc
          else if i < dst.length then acc.updated(cp, Some(dst(i)))
          else acc.updated(cp, None)
        }
      val out = text.codePoints.toArray.flatMap { cp =>
        subst.get(cp) match
          case None => Array(cp)
          case Some(None) => Array.empty[Int]
          case Some(Some(repl)) => Array(repl)
      }
      new String(out, 0, out.length)

  def ascii(text: String): Int =
    if text.isEmpty then 0 else text.codePointAt(0)

  def chr(code: Int): String =
    if !Character.isValidCodePoint(code) || (code >= 0xd800 && code <= 0xdfff) then
      throw new IllegalArgumentException(s"Invalid UTF8 Codepoint $code")
    else new String(Array(code), 0, 1)

  def splitPart(text: String, delim: String, index: Long): String =
    if index == 0L then ""
    else if delim.isEmpty then partAt(codeParts(text), index)
    else if index > 0L then partFromStart(text, delim, index)
    else
      val wanted = partsOf(text, delim) + index + 1L
      if wanted <= 0L then "" else partFromStart(text, delim, wanted)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def partsOf(text: String, delim: String): Long =
    var count = 1L
    var start = 0
    var at = text.indexOf(delim, start)
    while at >= 0 do
      count += 1L
      start = at + delim.length
      at = text.indexOf(delim, start)
    count

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def partFromStart(text: String, delim: String, index: Long): String =
    if index > text.length.toLong + 1L then ""
    else
      var start = 0
      var part = 1L
      var at = text.indexOf(delim, 0)
      while part < index && at >= 0 do
        start = at + delim.length
        part += 1L
        at = text.indexOf(delim, start)
      if part < index then ""
      else if at < 0 then text.substring(start)
      else text.substring(start, at)

  def repeat(text: String, units: Long): String =
    if units <= 0L || text.isEmpty then ""
    else
      val length = text.length.toLong * units
      if units > Int.MaxValue || length > Int.MaxValue then
        throw new IllegalArgumentException(s"repeat count of $units is not supported")
      if units == 1L then text
      else text * units.toInt

  def reverse(text: String): String =
    if text.length <= 1 then text
    else
      val it = BreakIterator.getCharacterInstance(Locale.ROOT)
      it.setText(text)
      clusters(it, text, it.first(), it.next(), Nil).mkString

  def lpad(text: String, width: Int, pad: String): String = padded(text, width, pad, left = true)

  def rpad(text: String, width: Int, pad: String): String = padded(text, width, pad, left = false)

  def trim(text: String, end: TextTrim, chars: String): String =
    if chars.isEmpty then text
    else
      val dropped = codesOf(chars)
      cut(text, end, cp => dropped.contains(cp))

  private def mapCodes(text: String, map: Int => Int): String =
    val mapped = text.codePoints.toArray.map(map)
    new String(mapped, 0, mapped.length)

  /** DuckDB upper of U+00DF is U+1E9E, not the two-letter `SS` full mapping. */
  private def toUpper(code: Int): Int =
    if code == 0x00df then 0x1e9e else Character.toUpperCase(code)

  private def cut(text: String, end: TextTrim, drop: Int => Boolean): String =
    val start = end match
      case TextTrim.Trailing => 0
      case TextTrim.Both | TextTrim.Leading => skipLead(text, drop, 0)
    val stop = end match
      case TextTrim.Leading => text.length
      case TextTrim.Both | TextTrim.Trailing => skipTrail(text, drop, start, text.length)
    if start == 0 && stop == text.length then text else text.substring(start, stop)

  @tailrec
  private def skipLead(text: String, drop: Int => Boolean, at: Int): Int =
    if at >= text.length then at
    else
      val code = text.codePointAt(at)
      if drop(code) then skipLead(text, drop, at + Character.charCount(code)) else at

  @tailrec
  private def skipTrail(text: String, drop: Int => Boolean, start: Int, at: Int): Int =
    if at <= start then start
    else
      val code = text.codePointBefore(at)
      if drop(code) then skipTrail(text, drop, start, at - Character.charCount(code)) else at

  private def padded(text: String, width: Int, pad: String, left: Boolean): String =
    if width <= 0 then ""
    else
      val count = text.codePointCount(0, text.length)
      if count >= width then takeCodePoints(text, width)
      else if pad.codePointCount(0, pad.length) == 0 then
        val name = if left then "LPAD" else "RPAD"
        throw new IllegalArgumentException(s"Insufficient padding in $name")
      else if width.toLong * 2L > Int.MaxValue then
        val name = if left then "lpad" else "rpad"
        throw new IllegalArgumentException(s"$name count of $width is not supported")
      else
        val fill = fillCodePoints(pad, width - count)
        if left then fill.concat(text) else text.concat(fill)

  private def takeCodePoints(text: String, width: Int): String =
    val count = text.codePointCount(0, text.length)
    if width >= count then text
    else text.substring(0, text.offsetByCodePoints(0, width))

  private def fillCodePoints(pad: String, need: Int): String =
    val cps = pad.codePoints.toArray
    new String(Array.tabulate(need)(i => cps(i % cps.length)), 0, need)

  @tailrec
  private def clusters(
      it: BreakIterator,
      text: String,
      start: Int,
      end: Int,
      acc: List[String],
  ): List[String] =
    if end == BreakIterator.DONE then acc
    else clusters(it, text, end, it.next(), text.substring(start, end) :: acc)

  private def partAt(parts: List[String], index: Long): String =
    val n = parts.length.toLong
    if index > 0L then if index > n then "" else parts.lift((index - 1L).toInt).getOrElse("")
    else if index == Long.MinValue || -index > n then ""
    else parts.lift((n + index).toInt).getOrElse("")

  private def codeParts(text: String): List[String] =
    text.codePoints.toArray.toList.map(cp => new String(Array(cp), 0, 1))

  private def codesOf(text: String): Set[Int] =
    text.codePoints.toArray.toSet
