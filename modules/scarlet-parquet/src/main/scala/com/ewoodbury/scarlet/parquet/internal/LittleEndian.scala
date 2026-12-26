package com.ewoodbury.scarlet.parquet.internal

import java.nio.{ByteBuffer, ByteOrder}

/**
 * Little-endian reads from uncompressed Parquet pages through `ByteBuffer` views, so the tight
 * decode loops load whole 32/64-bit values instead of shifting bytes one at a time. Every read
 * site checks its span against the real page length first, so a corrupt or truncated page fails
 * with a named `IllegalArgumentException` instead of an index error from inside the view. (The
 * typed `byteArrayViewVarHandle` overload is newer than JDK 17, which this module targets.)
 */
private[parquet] object LittleEndian:

  /** A little-endian view over `page`; wrapping copies nothing. */
  def view(page: Array[Byte]): ByteBuffer = ByteBuffer.wrap(page).order(ByteOrder.LITTLE_ENDIAN)

  /** Throws when `count` values of `width` bytes from `start` would run past the page. */
  def requireSpan(where: String, page: Array[Byte], start: Int, count: Int, width: Int): Unit =
    if start < 0 || count < 0 || start.toLong + count.toLong * width > page.length.toLong then
      throw new IllegalArgumentException(
        s"$where: a PLAIN page claims $count value(s) of $width bytes at offset $start, " +
          s"past the end of the ${page.length}-byte page",
      )

  def intAt(view: ByteBuffer, offset: Int): Int = view.getInt(offset)

  def longAt(view: ByteBuffer, offset: Int): Long = view.getLong(offset)

  def doubleAt(view: ByteBuffer, offset: Int): Double = view.getDouble(offset)

  def floatAt(view: ByteBuffer, offset: Int): Float = view.getFloat(offset)
