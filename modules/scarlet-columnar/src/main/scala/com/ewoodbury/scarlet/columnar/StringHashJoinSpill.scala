package com.ewoodbury.scarlet.columnar

import java.nio.charset.StandardCharsets

import com.ewoodbury.scarlet.core.ScarletConf

/**
 * Spills one string shuffle-hash build bucket that does not fit in its budget.
 *
 * Trigger: [[retainedBytes]], which includes the dictionary, not only the code arrays. In-memory
 * path: [[StringHashJoin.joinBucket]] via [[StringHashJoin.inner]]. Split:
 * [[HashExchange.partitionAllUtf8Within]]. Each spilled morsel passes through
 * [[ColumnBatches.compactDictionaries]] before it is written, so the read-back piece is charged
 * for the strings it uses, not the parent dictionary. An empty probe publishes
 * [[ColumnBatches.emptyStringJoin]] and writes nothing. An empty bucket estimates zero, so a
 * dictionary is not charged when the row count is zero, and spill off does not read it. Shared
 * spill, null-key, and refusal policy: `docs/SPILL-AND-NULLS.md`.
 */

private[scarlet] object StringHashJoinSpill:

  /** Thrown when a test asks the second over-budget bucket to fail before it probes. */
  private[scarlet] val ProbeFailed: String = "string hash join spill probe failed"

  private val core = HashJoinSpillCore(
    ProbeFailed,
    bucketBytes,
    ColumnBatches.emptyStringJoin,
    (bucket, parentWidth, parts, parallelism) =>
      HashExchange.partitionAllUtf8Within(
        Vector(bucket),
        keyOrdinal = 0,
        parentWidth = parentWidth,
        parts = parts,
        parallelism = parallelism,
      ),
    StringHashJoin.joinBucket,
    ColumnBatches.compactDictionaries,
    "string shuffle-hash build piece",
  )

  /**
   * Estimated retained bytes of the open string join build table for `rows` bucket rows,
   * `dictionaryEntries` dictionary entries, and `dictionaryBytes` of UTF-8 text.
   *
   * `rows * (4 + 4 + 1)` is a dictionary code, the `Int32` value, and one validity byte per row.
   * Validity is stored in bits; charging a byte rounds it up and covers both bitmaps. The
   * dictionary term is `dictionaryEntries * 8` for the reference array plus `dictionaryBytes` for
   * the UTF-8 payload, once per entry, including an entry no row uses. That is the same row and
   * dictionary accounting as [[StringHashReduceSpill.retainedBytes]].
   *
   * The join table is not a [[ColumnHash]] slot array. [[StringHashJoin]] keeps a `head` int and a
   * `next` int per row, sized to the row count, so those terms are `rows * 4` each. The
   * string-to-id map is charged `min(rows, dictionaryEntries) * (8 + 4)`: one reference and one id
   * per entry it can insert. Object headers are ignored. An empty bucket is `0`. The in-memory
   * join returns before it builds a table, and the dictionary is not added.
   */
  private[scarlet] def retainedBytes(
      rows: Int,
      dictionaryEntries: Int,
      dictionaryBytes: Long,
  ): Long =
    if (rows <= 0) then 0L
    else
      val rowBytes = rows.toLong * (4L + 4L + 1L)
      val dictionaryRefs = dictionaryEntries.toLong * 8L
      val headBytes = rows.toLong * 4L
      val chainBytes = rows.toLong * 4L
      val mapEntries = math.min(rows.toLong, dictionaryEntries.toLong)
      val mapBytes = mapEntries * (8L + 4L)
      rowBytes + dictionaryRefs + dictionaryBytes + headBytes + chainBytes + mapBytes

  /**
   * UTF-8 payload of every dictionary entry in the key column. A missing key column is rejected. A
   * null key is an empty slot, not a dictionary entry.
   */
  private[scarlet] def dictionaryBytes(bucket: ColumnBatch): Long =
    val keys = ColumnKernel.asUtf8(ColumnKernel.columnAt(bucket, 0), 0)
    keys.dictionary.iterator
      .map(entry => entry.getBytes(StandardCharsets.UTF_8).length.toLong)
      .sum

  /** Number of dictionary entries in the key column, including entries no row uses. */
  private[scarlet] def dictionaryEntries(bucket: ColumnBatch): Int =
    ColumnKernel.asUtf8(ColumnKernel.columnAt(bucket, 0), 0).dictionary.length

  /**
   * True when spill is on and one build table for this bucket is strictly above the spill budget.
   */
  private[scarlet] def exceeds(bucket: ColumnBatch, conf: ScarletConf): Boolean =
    core.exceeds(bucket, conf)

  /**
   * Joins each shuffle bucket. Over-budget buckets are spilled one store at a time. The result has
   * one batch per bucket, the same shape [[StringHashJoin.inner]] publishes in memory.
   */
  private[scarlet] def finish(
      buildBuckets: Vector[ColumnBatch],
      probeBuckets: Vector[ColumnBatch],
      parallelism: Int,
      conf: ScarletConf,
  ): Vector[ColumnBatch] =
    core.finish(buildBuckets, probeBuckets, parallelism, conf)

  /** Spill files published since the last [[resetForTest]]. */
  private[scarlet] def filesWrittenForTest: Long = core.filesWrittenForTest

  /** Directory of the store most recently opened, or empty when none has been. */
  private[scarlet] def lastDirectoryForTest: String = core.lastDirectoryForTest

  /**
   * Most build tables open at once since the last [[resetForTest]]. One means each piece was
   * probed and released before the next piece opened a table.
   */
  private[scarlet] def openTablesForTest: Int = core.openTablesForTest

  /** The next spilled join probes its first over-budget bucket, then throws on the second. */
  private[scarlet] def armProbeFailure(): Unit = core.armProbeFailure()

  /** Clears the file counter, the recorded directory, the table counter, and an armed failure. */
  private[scarlet] def resetForTest(): Unit = core.resetForTest()

  private def bucketBytes(bucket: ColumnBatch): Long =
    retainedBytes(bucket.length, dictionaryEntries(bucket), dictionaryBytes(bucket))
