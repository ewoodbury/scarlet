package com.ewoodbury.scarlet.parquet.internal

import java.lang.ref.SoftReference

/**
 * Parsed footers by their exact bytes. One query opens a file once per decode worker, and a wide
 * table's footer takes longer to parse than a small column takes to scan. Every open still reads
 * the footer from the file and compares all of it, so a file that changed is parsed again and
 * never read with another file's offsets.
 *
 * The entries are few, small ones only, and softly held, so they yield to memory pressure.
 */
private[parquet] object FooterCache:

  private final class Entry(val bytes: Array[Byte], val meta: ParquetMeta.FileMeta)

  private val Slots = 32

  /** A larger footer is parsed each time and not kept. */
  private val MaxBytes = 16 * 1024 * 1024

  private val slots =
    new java.util.concurrent.atomic.AtomicReferenceArray[SoftReference[Entry]](Slots)

  /** The metadata `parse` gives for `bytes`. The caller must not change `bytes` afterwards. */
  def parsed(
      bytes: Array[Byte],
  )(parse: Array[Byte] => ParquetMeta.FileMeta): ParquetMeta.FileMeta =
    if bytes.length > MaxBytes then parse(bytes)
    else
      val slot = slotOf(bytes)
      Option(slots.get(slot)).flatMap(held => Option(held.get())) match
        case Some(entry) if java.util.Arrays.equals(entry.bytes, bytes) => entry.meta
        case _ =>
          val meta = parse(bytes)
          slots.set(slot, new SoftReference(new Entry(bytes, meta)))
          meta

  /**
   * A slot from the length and a sample of the bytes. The whole footer is compared afterwards, so
   * two footers that share a slot only take turns in it.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def slotOf(bytes: Array[Byte]): Int =
    val step = math.max(1, bytes.length / 256)
    var hash = bytes.length
    var at = 0
    while at < bytes.length do
      hash = hash * 31 + bytes(at)
      at += step
    val mixed = hash * 0x9e3779b1
    (mixed ^ (mixed >>> 16)) & (Slots - 1)
