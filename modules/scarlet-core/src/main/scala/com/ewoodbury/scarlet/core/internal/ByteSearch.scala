package com.ewoodbury.scarlet.core.internal

import java.lang.invoke.{MethodHandles, VarHandle}
import java.nio.ByteOrder
import java.nio.charset.StandardCharsets
import java.util.Arrays

/**
 * Finds one ASCII literal of at least one character in byte windows, eight positions at a time.
 *
 * Its first and last characters are compared at once against eight consecutive start positions, and
 * only a position where both agree is compared in full. The reads go through a byte-array view
 * handle, so they are bounds checked and stay on the heap.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] final class ByteSearch(literal: String):
  import ByteSearch.*

  private val text = literal.getBytes(StandardCharsets.US_ASCII)
  val length: Int = text.length
  private val head = text(0).toLong * Ones
  private val tail = text(length - 1).toLong * Ones
  // The first eight characters, or all of them with the rest masked out.
  private val start: Long = Words.get(Arrays.copyOf(text, math.max(length, 8)), 0)
  private val used = if length >= 8 then -1L else (1L << (length * 8)) - 1L

  /** The first index in `[from, last]` where the literal starts, or `-1`. It fits at `last`. */
  def indexOf(bytes: Array[Byte], from: Int, last: Int): Int =
    val gap = length - 1
    // A word read at `at + gap` must end inside the array. It may pass `last`: such a hit is
    // dropped below.
    val wordLast = math.min(last, bytes.length - 8 - gap)
    var at = from
    while at <= wordLast do
      val word: Long = Words.get(bytes, at)
      val far: Long = Words.get(bytes, at + gap)
      val differ = (word ^ head) | (far ^ tail)
      var hits = (differ - Ones) & ~differ & Highs
      while hits != 0L do
        val found = at + (java.lang.Long.numberOfTrailingZeros(hits) >>> 3)
        if found > last then return -1
        if isAt(bytes, found) then return found
        hits &= hits - 1L
      at += 8
    while at <= last do
      if isAt(bytes, at) then return at
      at += 1
    -1

  /** Whether the literal is at `from`. The caller keeps all of it inside the array. */
  def isAt(bytes: Array[Byte], from: Int): Boolean =
    if from + 8 <= bytes.length then
      val word: Long = Words.get(bytes, from)
      ((word ^ start) & used) == 0L && (length <= 8 || same(bytes, from, 8))
    else same(bytes, from, 0)

  private def same(bytes: Array[Byte], from: Int, first: Int): Boolean =
    Arrays.equals(bytes, from + first, from + length, text, first, length)

private[scarlet] object ByteSearch:

  private val Words: VarHandle =
    MethodHandles.byteArrayViewVarHandle(classOf[Array[Long]], ByteOrder.LITTLE_ENDIAN)

  private val Ones = 0x0101010101010101L
  private val Highs = 0x8080808080808080L
