package com.ewoodbury.scarlet.parquet.internal

import java.nio.charset.StandardCharsets
import java.util.Arrays

/**
 * The strings already made from one page of plain text values. A log repeats a URL or a title
 * within a few rows, so most values are the bytes of one just read. Such a value gets the same
 * `String`, which costs no decoding or memory and already knows its hash.
 *
 * Each value has one place, and a newer value takes the place of an older one.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] final class PageTexts:
  import PageTexts.*

  private var made = Array.empty[String]
  private var starts = Array.emptyIntArray
  private var lengths = Array.emptyIntArray

  /** Forgets every string. The page they were read from is gone. */
  def clear(): Unit = if starts.length > 0 then Arrays.fill(starts, Free)

  /** The text of `length` bytes of the page at `from`. */
  def apply(page: Array[Byte], from: Int, length: Int): String =
    if length <= 0 || from < 0 || length > page.length - from then decoded(page, from, length)
    else
      if starts.length == 0 then
        made = new Array[String](Places)
        starts = new Array[Int](Places)
        lengths = new Array[Int](Places)
        Arrays.fill(starts, Free)
      val place = placeOf(page, from, length)
      val start = starts(place)
      if start != Free && lengths(place) == length &&
        Arrays.equals(page, start, start + length, page, from, from + length)
      then made(place)
      else
        val text = decoded(page, from, length)
        made(place) = text
        starts(place) = from
        lengths(place) = length
        text

private[parquet] object PageTexts:
  private inline val Bits = 12
  private inline val Places = 4096
  private inline val Free = -1

  private def decoded(page: Array[Byte], from: Int, length: Int): String =
    new String(page, from, length, StandardCharsets.UTF_8)

  /** Mixes the ends and the middle. Values that differ only elsewhere share a place, no more. */
  private def placeOf(page: Array[Byte], from: Int, length: Int): Int =
    val mixed: Long =
      if length >= 8 then
        val first = Rle.LongView.get(page, from): Long
        val middle = Rle.LongView.get(page, from + (length >>> 1) - 4): Long
        val last = Rle.LongView.get(page, from + length - 8): Long
        ((first * 0x9e3779b97f4a7c15L + middle) ^ (middle >>> 29)) * 0xbf58476d1ce4e5b9L + last
      else if length >= 4 then
        val first = (Rle.IntView.get(page, from): Int).toLong
        val last = (Rle.IntView.get(page, from + length - 4): Int).toLong
        (first << 32) ^ last
      else
        val ends = (page(from) << 16) ^ page(from + length - 1)
        (ends ^ (page(from + (length >>> 1)) << 8)).toLong
    val spread = (mixed ^ (mixed >>> 32) ^ length.toLong) * 0x94d049bb133111ebL
    (spread >>> (64 - Bits)).toInt
