package com.ewoodbury.scarlet.arrow.internal

import java.nio.{ByteBuffer, ByteOrder}

/** A named refusal for malformed Arrow input, never a raw exception. */
private[arrow] class ArrowFailure(message: String) extends RuntimeException(message)

/** Raised when a value the reader does not support is met, by Arrow type name. */
private[arrow] final class ArrowRefused(message: String) extends ArrowFailure(message)

/**
 * A read-only FlatBuffers table over a byte slice. Tables are located through their vtable: each
 * field has a short offset, or `0` when absent. Vectors and strings are uoffsets to a
 * length-prefixed array. All reads are bounds-checked and refuse malformed input by name.
 */
private[arrow] final class Table private (buffer: ByteBuffer, pos: Int):
  private val vtablePos: Int =
    val soff = buffer.getInt(pos)
    if soff == 0 then throw new ArrowFailure("FlatBuffer table with zero vtable offset")
    pos - soff

  private def fieldOffset(field: Int): Int =
    val vtableSize = buffer.getShort(vtablePos) & 0xffff
    val fieldPos = vtablePos + 4 + field * 2
    if fieldPos + 2 > vtablePos + vtableSize then -1
    else
      val off = buffer.getShort(fieldPos) & 0xffff
      if off == 0 then -1 else pos + off

  def present(field: Int): Boolean = fieldOffset(field) >= 0

  def byte(field: Int): Option[Byte] =
    fieldOffset(field) match
      case -1 => None
      case at => Some(buffer.get(at))

  def ubyte(field: Int): Option[Int] = byte(field).map(_ & 0xff)

  def short(field: Int): Option[Int] =
    fieldOffset(field) match
      case -1 => None
      case at => Some(buffer.getShort(at))

  def int(field: Int): Option[Int] =
    fieldOffset(field) match
      case -1 => None
      case at => Some(buffer.getInt(at))

  def long(field: Int): Option[Long] =
    fieldOffset(field) match
      case -1 => None
      case at => Some(buffer.getLong(at))

  /** The table at `field`, or `None` when absent. */
  def table(field: Int): Option[Table] =
    fieldOffset(field) match
      case -1 => None
      case at =>
        val target = at + buffer.getInt(at)
        if target < 0 || target >= buffer.capacity() then
          throw new ArrowFailure(s"FlatBuffer table offset ${buffer.getInt(at)} out of bounds")
        Some(new Table(buffer, target))

  /** The vector length at `field`, or `None` when absent. */
  def vectorLength(field: Int): Option[Int] =
    fieldOffset(field) match
      case -1 => None
      case at =>
        val start = at + buffer.getInt(at)
        if start < 0 || start + 4 > buffer.capacity() then
          throw new ArrowFailure("FlatBuffer vector offset out of bounds")
        Some(buffer.getInt(start))

  /**
   * The element position in a vector at `field`: table elements sit at `start + 4 + index * 4`.
   */
  def vectorTable(field: Int, index: Int): Table =
    val start = vectorStart(field)
    val at = start + 4 + index * 4
    if at + 4 > buffer.capacity() then
      throw new ArrowFailure("FlatBuffer vector index out of bounds")
    val target = at + buffer.getInt(at)
    if target < 0 || target >= buffer.capacity() then
      throw new ArrowFailure("FlatBuffer vector element out of bounds")
    new Table(buffer, target)

  /**
   * The element position in a vector at `field`: scalar elements sit at
   * `start + 4 + index * size`.
   */
  def vectorStart(field: Int): Int =
    fieldOffset(field) match
      case -1 => throw new ArrowFailure(s"FlatBuffer vector field $field is absent")
      case at =>
        val start = at + buffer.getInt(at)
        if start < 0 || start + 4 > buffer.capacity() then
          throw new ArrowFailure("FlatBuffer vector offset out of bounds")
        start

  /** The string at `field`, or `None` when absent. */
  def string(field: Int): Option[String] =
    fieldOffset(field) match
      case -1 => None
      case at =>
        val start = at + buffer.getInt(at)
        if start < 0 || start + 4 > buffer.capacity() then
          throw new ArrowFailure("FlatBuffer string offset out of bounds")
        val len = buffer.getInt(start)
        if len < 0 || start + 4 + len > buffer.capacity() then
          throw new ArrowFailure("FlatBuffer string length out of bounds")
        val bytes = new Array[Byte](len)
        buffer.get(start + 4, bytes, 0, len)
        Some(new String(bytes, java.nio.charset.StandardCharsets.UTF_8))

private[arrow] object Table:
  /** The root table of a FlatBuffer whose bytes start at `offset`. */
  def root(buffer: ByteBuffer, offset: Int): Table =
    if offset < 0 || offset + 4 > buffer.capacity() then
      throw new ArrowFailure("truncated FlatBuffer: no root offset")
    val target = offset + buffer.getInt(offset)
    if target < 0 || target >= buffer.capacity() then
      throw new ArrowFailure("FlatBuffer root offset out of bounds")
    new Table(buffer, target)

  def wrap(bytes: Array[Byte]): ByteBuffer =
    ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN)
