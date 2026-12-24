package com.ewoodbury.scarlet.io.internal

import java.nio.charset.StandardCharsets

import com.ewoodbury.scarlet.core.BinaryBytes

/**
 * The standard base64 text form of a binary column: the alphabet `A-Z`, `a-z`, `0-9`, `+`, `/`,
 * with `=` padding to a multiple of four. A read is strict: a field whose length is not a multiple
 * of four, a character outside the alphabet, `=` anywhere but the final one or two positions, or a
 * last unit whose leftover bits are not zero is refused.
 */
private[io] object BinaryCodec:

  /** The standard base64 with padding of `value`. */
  def encode(value: BinaryBytes): String =
    java.util.Base64.getEncoder.encodeToString(value.toArray)

  /** The bytes of the strict base64 field `bytes[from, until)`. */
  // The decode walks one quad per step by index; a while loop avoids an iterator allocation.
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def decode(bytes: Array[Byte], from: Int, until: Int): BinaryBytes =
    val length = until - from
    if (length % 4 != 0) then refuse("base64 text length must be a multiple of four")
    val padding = paddingOf(bytes, from, until)
    val data = length - padding
    val out = new Array[Byte](data * 3 / 4)
    var at = from
    var written = 0
    while (at < from + data) {
      val c0 = sextet(bytes(at))
      val c1 = sextet(bytes(at + 1))
      out(written) = ((c0 << 2) | (c1 >>> 4)).toByte
      written += 1
      if (at + 2 < from + data) then
        val c2 = sextet(bytes(at + 2))
        out(written) = (((c1 & 0xf) << 4) | (c2 >>> 2)).toByte
        written += 1
        if (at + 3 < from + data) then
          val c3 = sextet(bytes(at + 3))
          out(written) = (((c2 & 0x3) << 6) | c3).toByte
          written += 1
      at += 4
    }
    if (padding == 1 && (sextet(bytes(until - 2)) & 0x3) != 0) then
      refuse("base64 last unit has nonzero padding bits")
    if (padding == 2 && (sextet(bytes(until - 3)) & 0xf) != 0) then
      refuse("base64 last unit has nonzero padding bits")
    BinaryBytes(out)

  /**
   * The bytes of the strict base64 `text`. Characters outside Latin-1 become `?`, which the
   * alphabet rejects, so an invalid text is refused either way.
   */
  def decodeText(text: String): BinaryBytes =
    decode(text.getBytes(StandardCharsets.ISO_8859_1), 0, text.length)

  /** The trailing `=` count: zero, one, or two. */
  private def paddingOf(bytes: Array[Byte], from: Int, until: Int): Int =
    if (until - from >= 1 && bytes(until - 1) == '=') then
      if (until - from >= 2 && bytes(until - 2) == '=') then 2 else 1
    else 0

  /** The six-bit value of one alphabet character. */
  private def sextet(b: Byte): Int =
    if (b >= 'A' && b <= 'Z') b - 'A'
    else if (b >= 'a' && b <= 'z') b - 'a' + 26
    else if (b >= '0' && b <= '9') b - '0' + 52
    else if (b == '+') 62
    else if (b == '/') 63
    else refuse("not a base64 character")

  private def refuse(reason: String): Nothing =
    throw new IllegalArgumentException(reason)
