package com.ewoodbury.scarlet.core.internal

import java.lang.invoke.{MethodHandles, VarHandle}
import java.nio.ByteOrder

/**
 * Finds an ASCII literal in a byte window, eight positions at a time.
 *
 * Two characters of the literal are compared at once against eight consecutive start positions,
 * and only a position where both agree is compared in full. The reads go through a byte-array view
 * handle, so they are bounds checked and stay on the heap.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object ByteSearch:

  private val Words: VarHandle =
    MethodHandles.byteArrayViewVarHandle(classOf[Array[Long]], ByteOrder.LITTLE_ENDIAN)

  private val Ones = 0x0101010101010101L
  private val Highs = 0x8080808080808080L

  /**
   * The first index in `[from, last]` where `pattern[patternFrom, patternFrom + n)` starts, or
   * `-1`. `n` is at least one, the literal is ASCII, and `last + n` does not pass the array end.
   */
  def indexOf(
      bytes: Array[Byte],
      from: Int,
      last: Int,
      pattern: String,
      patternFrom: Int,
      n: Int,
  ): Int =
    val gap = n - 1
    val head = pattern.charAt(patternFrom).toLong * Ones
    val tail = pattern.charAt(patternFrom + gap).toLong * Ones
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
        if same(bytes, found, pattern, patternFrom, n) then return found
        hits &= hits - 1L
      at += 8
    while at <= last do
      if same(bytes, at, pattern, patternFrom, n) then return at
      at += 1
    -1

  /** The literal is at `from`. The caller keeps `from + n` inside the array. */
  def same(
      bytes: Array[Byte],
      from: Int,
      pattern: String,
      patternFrom: Int,
      n: Int,
  ): Boolean =
    var i = 0
    while i < n && (bytes(from + i) & 0xff) == pattern.charAt(patternFrom + i) do i += 1
    i == n
