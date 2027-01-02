package com.ewoodbury.scarlet.core.internal

import java.lang.invoke.{MethodHandles, VarHandle}
import java.nio.ByteOrder
import java.nio.charset.StandardCharsets

/**
 * What a `String` would answer, read from its UTF-8 bytes. [[hash]] and [[units]] need well-formed
 * bytes; ask [[wellFormed]] first.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object TextBytes:

  private[internal] val Longs: VarHandle =
    MethodHandles.byteArrayViewVarHandle(classOf[Array[Long]], ByteOrder.LITTLE_ENDIAN)
  private[internal] val Ints: VarHandle =
    MethodHandles.byteArrayViewVarHandle(classOf[Array[Int]], ByteOrder.LITTLE_ENDIAN)

  /** Set in a word when one of its bytes is not ASCII. */
  private[internal] inline val High = 0x8080808080808080L

  def string(bytes: Array[Byte], from: Int, until: Int): String =
    new String(bytes, from, until - from, StandardCharsets.UTF_8)

  /** The bytes of a text that [[lead]] holds. */
  inline val LeadBytes = 7L

  /**
   * The first seven bytes, and below them the length, or 8 when there are more. Read without a
   * sign, leads compare as the texts do. Equal leads are equal texts unless both are longer.
   */
  def lead(bytes: Array[Byte], from: Int, until: Int): Long =
    val size = until - from
    val head =
      if from + 8 <= bytes.length then java.lang.Long.reverseBytes(Longs.get(bytes, from): Long)
      else
        var word = 0L
        var at = 0
        while at < 8 do
          word = (word << 8) | (if from + at < bytes.length then bytes(from + at) & 0xffL else 0L)
          at += 1
        word
    if size > LeadBytes then (head & -256L) | 8L
    else if size == 0 then 0L
    else (head & (-1L << (64 - 8 * size))) | size.toLong

  /** [[lead]] of the bytes of `text`. Half of a surrogate pair counts as three bytes. */
  def lead(text: String): Long =
    var word = 0L
    var size = 0
    def add(byte: Int): Unit =
      if size < LeadBytes then word |= (byte & 0xffL) << (56 - 8 * size)
      size += 1
    var at = 0
    while at < text.length && size <= LeadBytes do
      val code = text.codePointAt(at)
      if code < 0x80 then add(code)
      else
        if code < 0x800 then add(0xc0 | (code >> 6))
        else
          if code < 0x10000 then add(0xe0 | (code >> 12))
          else
            add(0xf0 | (code >> 18))
            add(0x80 | ((code >> 12) & 0x3f))
          add(0x80 | ((code >> 6) & 0x3f))
        add(0x80 | (code & 0x3f))
      at += Character.charCount(code)
    word | math.min(size, 8).toLong

  /** The first index in `[from, until)` whose byte is not ASCII, or `until`. */
  private[internal] def asciiEnd(bytes: Array[Byte], from: Int, until: Int): Int =
    var at = from
    while at <= until - 8 && ((Longs.get(bytes, at): Long) & High) == 0L do at += 8
    while at < until && bytes(at) >= 0 do at += 1
    at

  /**
   * Whether a decoder reads these bytes without a replacement character. Then two texts are equal
   * exactly when their bytes are.
   */
  def wellFormed(bytes: Array[Byte], from: Int, until: Int): Boolean =
    var at = asciiEnd(bytes, from, until)
    var good = true
    while good && at < until do
      val lead = bytes(at) & 0xff
      if lead < 0x80 then at = asciiEnd(bytes, at, until)
      else
        val more = following(bytes, at, until, lead)
        good = more > 0
        at += more + 1
    good

  /**
   * How many bytes follow the valid sequence that starts at `at`, or zero when it is not valid.
   */
  private def following(bytes: Array[Byte], at: Int, until: Int, lead: Int): Int =
    if lead >= 0xc2 && lead <= 0xdf then if tail(bytes, at + 1, until, 1) then 1 else 0
    else if lead >= 0xe0 && lead <= 0xef && tail(bytes, at + 1, until, 2) then
      val second = bytes(at + 1) & 0xff
      // Not longer than needed, and not half of a surrogate pair.
      if (lead == 0xe0 && second < 0xa0) || (lead == 0xed && second > 0x9f) then 0 else 2
    else if lead >= 0xf0 && lead <= 0xf4 && tail(bytes, at + 1, until, 3) then
      val second = bytes(at + 1) & 0xff
      if (lead == 0xf0 && second < 0x90) || (lead == 0xf4 && second > 0x8f) then 0 else 3
    else 0

  private def tail(bytes: Array[Byte], from: Int, until: Int, count: Int): Boolean =
    var at = 0
    while at < count && from + at < until && (bytes(from + at) & 0xc0) == 0x80 do at += 1
    at == count

  /**
   * What the next eight characters add to a hash that was multiplied by [[Eighth]]. They are
   * ASCII, the first one lowest in `word`. Pairs, then fours, then all eight are summed side by
   * side.
   */
  private[internal] inline def eight(word: Long): Int =
    val pairs = (word & 0x00ff00ff00ff00ffL) * 31L + ((word >>> 8) & 0x00ff00ff00ff00ffL)
    val fours = (pairs & 0x0000ffff0000ffffL) * 961L + ((pairs >>> 16) & 0x0000ffff0000ffffL)
    fours.toInt * 923521 + (fours >>> 32).toInt

  /** 31 to the eighth power, as an `Int`. */
  private[internal] inline val Eighth = -1807454463

  /** `String.hashCode` of the text. */
  def hash(bytes: Array[Byte], from: Int, until: Int): Int = hashOn(0, bytes, from, until)

  /** The hash of a text whose characters before `from` hash to `begun`. */
  private[internal] def hashOn(begun: Int, bytes: Array[Byte], from: Int, until: Int): Int =
    var hash = begun
    var at = from
    var words = true
    while words && at <= until - 8 do
      val word = Longs.get(bytes, at): Long
      if (word & High) == 0L then
        hash = hash * Eighth + eight(word)
        at += 8
      else words = false
    while at < until do
      // Four characters at a time, while they are ASCII.
      while at <= until - 4 && ((Ints.get(bytes, at): Int) & 0x80808080) == 0 do
        hash = hash * (31 * 31 * 31 * 31) + bytes(at) * (31 * 31 * 31) +
          bytes(at + 1) * (31 * 31) + bytes(at + 2) * 31 + bytes(at + 3)
        at += 4
      if at < until then
        val lead = bytes(at) & 0xff
        if lead < 0x80 then
          hash = hash * 31 + lead
          at += 1
        else if lead < 0xe0 then
          hash = hash * 31 + (((lead & 0x1f) << 6) | (bytes(at + 1) & 0x3f))
          at += 2
        else if lead < 0xf0 then
          hash = hash * 31 +
            (((lead & 0x0f) << 12) | ((bytes(at + 1) & 0x3f) << 6) | (bytes(at + 2) & 0x3f))
          at += 3
        else
          val point = ((lead & 0x07) << 18) | ((bytes(at + 1) & 0x3f) << 12) |
            ((bytes(at + 2) & 0x3f) << 6) | (bytes(at + 3) & 0x3f)
          hash = (hash * 31 + Character.highSurrogate(point)) * 31 + Character.lowSurrogate(point)
          at += 4
    hash

  /**
   * [[hashOn]] and [[wellFormed]] in one pass: the hash in the low half, or -1 for bytes that are
   * not well formed.
   */
  private[internal] def checkedHash(
      begun: Int,
      bytes: Array[Byte],
      from: Int,
      until: Int,
  ): Long =
    var hash = begun
    var at = from
    var good = true
    while good && at < until do
      val lead = bytes(at).toInt
      if lead >= 0 then
        val word = if at <= until - 8 then (Longs.get(bytes, at): Long) else High
        if (word & High) == 0L then
          hash = hash * Eighth + eight(word)
          at += 8
        else
          hash = hash * 31 + lead
          at += 1
      else
        val more = following(bytes, at, until, lead & 0xff)
        good = more > 0
        if more == 1 then hash = hash * 31 + (((lead & 0x1f) << 6) | (bytes(at + 1) & 0x3f))
        else if good then hash = hashOn(hash, bytes, at, at + more + 1)
        at += more + 1
    if good then hash & 0xffffffffL else -1L

  /** `String.length` of the text: each character once, and one past the basic plane twice. */
  def units(bytes: Array[Byte], from: Int, until: Int): Int =
    val ascii = asciiEnd(bytes, from, until)
    var count = ascii - from
    var at = ascii
    while at < until do
      val b = bytes(at)
      if (b & 0xc0) != 0x80 then count += (if (b & 0xf8) == 0xf0 then 2 else 1)
      at += 1
    count
