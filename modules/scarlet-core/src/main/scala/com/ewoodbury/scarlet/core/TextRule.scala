package com.ewoodbury.scarlet.core

import scala.annotation.tailrec

/**
 * String order, UTF-16 length, and the case and trim maps shared by the wide row path and the wide
 * columnar path.
 *
 * Order is JVM `compareTo`. Length is `String.length`. `slice` is 1-based in those same units. A
 * start past the end is empty. The end is exclusive and clamped to the length. `upper` and `lower`
 * map one Unicode code point at a time. `Character.toUpperCase` leaves `ß` unchanged; the map uses
 * `ẞ` so the result matches DuckDB. Default `trim` drops Unicode space separators
 * (`Character.isSpaceChar`) from the named ends. A second argument lists the code points to drop
 * instead. An empty list leaves the string. `concat` joins two strings in order. `LIKE` stays
 * [[LikeMatch]]. Equality of a dictionary string stays on its codes.
 */
enum TextTrim:
  case Both, Leading, Trailing

object TextRule:

  def compare(left: String, right: String): Int = left.compareTo(right)

  def length(text: String): Int = text.length

  def slice(text: String, start: Int, units: Int): String =
    val count = text.length
    val begin = start - 1
    if begin >= count || units <= 0 then ""
    else
      val end = math.min(count.toLong, begin.toLong + units.toLong).toInt
      text.substring(begin, end)

  def upper(text: String): String = mapCodes(text, toUpper)

  def lower(text: String): String = mapCodes(text, Character.toLowerCase)

  def trim(text: String, end: TextTrim): String = cut(text, end, Character.isSpaceChar)

  def concat(left: String, right: String): String = left.concat(right)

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

  private def codesOf(text: String): Set[Int] =
    text.codePoints.toArray.toSet
