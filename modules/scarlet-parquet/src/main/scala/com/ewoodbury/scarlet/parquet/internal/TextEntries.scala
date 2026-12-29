package com.ewoodbury.scarlet.parquet.internal

import java.nio.charset.StandardCharsets
import java.util.Arrays

import com.ewoodbury.scarlet.core.TableCompareOp
import com.ewoodbury.scarlet.core.internal.{ByteLike, LikeMatch}

/**
 * The entries of one UTF-8 dictionary page. An entry becomes a `String` when it is first read, and
 * a filter that ASCII bytes can decide makes none, so a scan that keeps few rows makes few.
 *
 * One reader owns it. `starts(i)` is where entry `i` begins in `page`, and each entry ends four
 * bytes before the next one begins.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[parquet] final class TextEntries private (page: Array[Byte], starts: Array[Int]):

  val size: Int = starts.length - 1

  private val made = new Array[String](size)
  private var complete = size == 0
  private var askedOp: TableCompareOp = TableCompareOp.Eq
  private var askedText: String = null
  private var answer: Array[Boolean] = Array.emptyBooleanArray

  private def end(code: Int): Int = starts(code + 1) - 4

  def apply(code: Int): String =
    val known = made(code)
    if known ne null then known
    else
      val text = new String(page, starts(code), end(code) - starts(code), StandardCharsets.UTF_8)
      made(code) = text
      text

  /** Every entry. The array does not change once it is given out. */
  def all: Array[String] =
    if !complete then
      var code = 0
      while code < size do
        val _ = apply(code)
        code += 1
      complete = true
    made

  /** Which entries pass one comparison. The caller does not change the mask. */
  def matching(op: TableCompareOp, text: String): Array[Boolean] =
    if (askedText eq null) || askedOp != op || askedText != text then
      answer = decide(op, text)
      askedOp = op
      askedText = text
    answer

  private def decide(op: TableCompareOp, text: String): Array[Boolean] =
    val mask = new Array[Boolean](size)
    op match
      case TableCompareOp.Like | TableCompareOp.Unlike if LikeMatch.asciiNoUnderscore(text) =>
        markLike(new ByteLike(text), mask)
        if op == TableCompareOp.Unlike then flip(mask)
      case TableCompareOp.Eq | TableCompareOp.Ne if ascii(text) =>
        markEqual(text.getBytes(StandardCharsets.US_ASCII), mask)
        if op == TableCompareOp.Ne then flip(mask)
      case _ =>
        var code = 0
        while code < size do
          mask(code) = ParquetChunkDecode.matchString(op, apply(code), text)
          code += 1
    mask

  private def ascii(text: String): Boolean =
    var at = 0
    while at < text.length && text.charAt(at) < 128 do at += 1
    at == text.length

  private def flip(mask: Array[Boolean]): Unit =
    var code = 0
    while code < mask.length do
      mask(code) = !mask(code)
      code += 1

  private def markEqual(text: Array[Byte], mask: Array[Boolean]): Unit =
    var code = 0
    while code < size do
      val from = starts(code)
      mask(code) = end(code) - from == text.length &&
        Arrays.equals(page, from, from + text.length, text, 0, text.length)
      code += 1

  /**
   * The page is searched once for the first text of the pattern. An entry that ends before the
   * next hit cannot match.
   */
  private def markLike(like: ByteLike, mask: Array[Boolean]): Unit =
    like.first match
      case Some(first) =>
        val last = page.length - first.length
        var hit = -1
        var code = 0
        while code < size do
          val from = starts(code)
          if hit < from then
            val found = if from > last then -1 else first.indexOf(page, from, last)
            hit = if found < 0 then Int.MaxValue else found
          val until = end(code)
          mask(code) = hit <= until - first.length && like.matches(page, hit, until - hit)
          code += 1
      case None =>
        var code = 0
        while code < size do
          mask(code) = like.matches(page, starts(code), end(code) - starts(code))
          code += 1

private[parquet] object TextEntries:

  /** The first `count` length-prefixed values of `page`, which this keeps. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def of(page: Array[Byte], count: Int, where: String): TextEntries =
    val starts = new Array[Int](count + 1)
    var at = 4
    var code = 0
    while code < count do
      val length = if at > page.length then -1 else Rle.IntView.get(page, at - 4): Int
      if length < 0 || length > page.length - at then
        throw new IllegalArgumentException(s"$where: the dictionary page ends inside entry $code")
      starts(code) = at
      at += length + 4
      code += 1
    starts(count) = at
    new TextEntries(page, starts)
