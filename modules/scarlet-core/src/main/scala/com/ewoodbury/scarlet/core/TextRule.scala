package com.ewoodbury.scarlet.core

/**
 * String order and UTF-16 length for the wide row path and the wide columnar path.
 *
 * Order is JVM `compareTo`. Length is `String.length`. `slice` is 1-based in those same units. A
 * start past the end is empty. The end is exclusive and clamped to the length. `LIKE` stays
 * [[LikeMatch]]. Equality of a dictionary string stays on its codes.
 */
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
