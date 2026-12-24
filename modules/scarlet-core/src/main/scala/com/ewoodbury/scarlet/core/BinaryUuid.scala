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
