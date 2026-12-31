package com.ewoodbury.scarlet.parquet.internal

import com.ewoodbury.scarlet.core.internal.DictHashes

/** How many data pages a scan decoded. Footer reads and dictionary inspection do not count. */
private[parquet] object ParquetPages:
  private val decoded = new java.util.concurrent.atomic.AtomicInteger

  def reset(): Unit =
    val _ = decoded.set(0)

  def note(): Unit =
    val _ = decoded.incrementAndGet()

  def count: Int = decoded.get()

/** The decoded dictionary page values, by physical kind. */
private[parquet] enum Dictionary:
  case Ints(values: Array[Long], decimalValid: Boolean = false)
  case Wides(highs: Array[Long], lows: Array[Long])
  case Doubles(values: Array[Double])
  case Floats(values: Array[Float])
  case Bools(values: Array[Boolean])
  case Texts(values: Array[Array[Byte]])
  case Strings(entries: TextEntries)
  case Uuids(msbs: Array[Long], lssbs: Array[Long])

  /** The hashes of a string dictionary, shared by every chunk that reads it. */
  lazy val textHashes: DictHashes = this match
    case Strings(entries) => new DictHashes(entries.texts)
    case other => throw new IllegalArgumentException(s"$other holds no strings")

  def size: Int = this match
    case Ints(values, _) => values.length
    case Wides(_, lows) => lows.length
    case Doubles(values) => values.length
    case Floats(values) => values.length
    case Bools(values) => values.length
    case Texts(values) => values.length
    case Strings(entries) => entries.size
    case Uuids(msbs, _) => msbs.length
end Dictionary

/**
 * One chunk's page walk: no dictionary, or a decoded dictionary and whether pages are all coded.
 */
private[parquet] enum ChunkInfo:
  case Uninspected
  case NoDictionary
  case HasDictionary(found: Dictionary, dictionaryOnly: Boolean)
