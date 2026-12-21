package com.ewoodbury.scarlet.core

/**
 * An immutable run of bytes for the `Binary` kind.
 *
 * Bytes are compared and hashed by content, so two `BinaryBytes` with the same bytes are equal and
 * usable as distinct-set members. Construction copies the caller's array, and [[toArray]] copies
 * the stored bytes, so neither side can reach the other's array afterwards. [[toString]] is the
 * standard base64 of the bytes, with padding.
 */
final class BinaryBytes private (private val store: Array[Byte]):

  /** The byte count. */
  def length: Int = store.length

  /** A fresh copy of the stored bytes. */
  def toArray: Array[Byte] = store.clone()

  /** Copies the stored bytes into `destination` at `offset` without an intermediate array. */
  private[scarlet] def copyInto(destination: Array[Byte], offset: Int): Unit =
    System.arraycopy(store, 0, destination, offset, store.length)

  override def equals(other: Any): Boolean = other match
    case that: BinaryBytes => java.util.Arrays.equals(store, that.store)
    case _ => false

  override def hashCode: Int = java.util.Arrays.hashCode(store)

  /** The standard base64 of the bytes, with padding. */
  override def toString: String = java.util.Base64.getEncoder.encodeToString(store)

object BinaryBytes:

  /** The empty value. */
  val empty: BinaryBytes = new BinaryBytes(Array.emptyByteArray)

  /** A value holding a copy of `bytes`. */
  // A null argument is a caller error; the explicit check names it instead of an NPE.
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def apply(bytes: Array[Byte]): BinaryBytes =
    require(bytes != null, "a binary value must not be null")
    new BinaryBytes(bytes.clone())

  /**
   * Takes ownership of `bytes` without copying. The caller must hand over an array it wrote and
   * will never write again; the value and the array then share storage.
   */
  private[scarlet] def ofStored(bytes: Array[Byte]): BinaryBytes = new BinaryBytes(bytes)

/**
 * The canonical UUID text rule: 32 hex digits in 8-4-4-4-12 groups with dashes. Reading accepts
 * upper-case hex; [[format]] always writes lower case.
 */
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
