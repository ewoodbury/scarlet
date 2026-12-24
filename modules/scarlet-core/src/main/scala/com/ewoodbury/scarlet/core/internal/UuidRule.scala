package com.ewoodbury.scarlet.core.internal

private[scarlet] object UuidRule:

  /**
   * The `(msb, lsb)` pair of the canonical UUID `text`. Upper-case hex is accepted; anything else
   * is refused with an [[IllegalArgumentException]] that names the text.
   */
  // The parse walks the 36 fixed positions by index; a while loop avoids an iterator allocation.
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def parse(text: String): (Long, Long) =
    if (text == null) refuse(text)
    if (text.length != 36) refuse(text)
    if (text(8) != '-' || text(13) != '-' || text(18) != '-' || text(23) != '-') refuse(text)
    var msb = 0L
    var lsb = 0L
    var digit = 0
    var index = 0
    while (index < 36) {
      if (index == 8 || index == 13 || index == 18 || index == 23) then ()
      else
        val value = hex(text(index))
        if (digit < 16) then msb = (msb << 4) | value
        else lsb = (lsb << 4) | value
        digit += 1
      index += 1
    }
    (msb, lsb)

  /** The canonical lower-case UUID text of the `(msb, lsb)` pair. */
  def format(msb: Long, lsb: Long): String =
    group(msb >>> 32, 8) + "-" +
      group((msb >>> 16) & 0xffffL, 4) + "-" +
      group(msb & 0xffffL, 4) + "-" +
      group((lsb >>> 48) & 0xffffL, 4) + "-" +
      group(lsb & 0xffffffffffffL, 12)

  /**
   * `value` as `width` lower-case hex digits, zero padded. Every caller passes a non-negative
   * masked or shifted value, so `toHexString` never grows past `width`.
   */
  private def group(value: Long, width: Int): String =
    val hex = java.lang.Long.toHexString(value)
    "0" * (width - hex.length) + hex

  private def hex(c: Char): Int =
    if (c >= '0' && c <= '9') c - '0'
    else if (c >= 'a' && c <= 'f') c - 'a' + 10
    else if (c >= 'A' && c <= 'F') c - 'A' + 10
    else refuseChar(c)

  private def refuse(text: String): Nothing =
    throw new IllegalArgumentException(s"'$text' is not a canonical UUID text")

  private def refuseChar(c: Char): Nothing =
    throw new IllegalArgumentException(s"'$c' is not a hex digit in a UUID text")
