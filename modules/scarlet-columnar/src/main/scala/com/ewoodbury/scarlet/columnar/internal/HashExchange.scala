package com.ewoodbury.scarlet.columnar.internal

import scala.reflect.ClassTag

import com.ewoodbury.scarlet.core.internal.DecimalRules

/**
 * Hash-partitions batches on an `Int32`, `Int64`, decimal, dictionary string, binary, or uuid key.
 *
 * Bucket assignment, null-key handling, within-parent splits, and selected scatter are specified
 * in `docs/SPILL-AND-NULLS.md`.
 */

@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object HashExchange:

  /** Partition a null key lands in when `carryNullKeys` is set. Matches `HashPartitioner`. */
  private val nullKeyPartition = 0

  /** Partition an `Int32` key: bucket `floorMod(key, numPartitions)`. */
  def partitionInt32(
      batch: ColumnBatch,
      keyOrdinal: Int,
      numPartitions: Int,
      carryNullKeys: Boolean = false,
  ): Vector[ColumnBatch] =
    require(numPartitions > 0, s"numPartitions must be positive, got $numPartitions")
    val keys = ColumnHash.int32At(batch, keyOrdinal)
    partitionIntKey(batch, keys, keys.values, numPartitions, carryNullKeys)

  /**
   * Split one parent int bucket into `parts` pieces. The formula and null-key rule are in
   * `docs/SPILL-AND-NULLS.md`. [[partitionInt32]] is unchanged.
   */
  private[scarlet] def partitionInt32Within(
      batch: ColumnBatch,
      keyOrdinal: Int,
      parentWidth: Int,
      parts: Int,
      carryNullKeys: Boolean = false,
  ): Vector[ColumnBatch] =
    require(parentWidth > 0, s"parentWidth must be positive, got $parentWidth")
    require(parts > 0, s"parts must be positive, got $parts")
    val keys = ColumnHash.int32At(batch, keyOrdinal)
    // One piece already holds every row. Sharing the batch is safe when null keys are kept,
    // and when there is no null key to drop. The quotient is irrelevant at one piece.
    if (shareWhole(keys, parts, carryNullKeys)) then Vector(batch)
    else
      val keyValues = keys.values
      assignParts(batch, keys.validity.words, parts, carryNullKeys) { row =>
        Math.floorMod(Math.floorDiv(keyValues(row), parentWidth), parts)
      }

  /**
   * Partition on an `Int64` key. The bucket is `floorMod(Long.hashCode(key), numPartitions)`,
   * matching `HashPartitioner` for a `Long`. [[partitionInt32]] is unchanged.
   */
  def partitionInt64(
      batch: ColumnBatch,
      keyOrdinal: Int,
      numPartitions: Int,
      carryNullKeys: Boolean = false,
  ): Vector[ColumnBatch] =
    require(numPartitions > 0, s"numPartitions must be positive, got $numPartitions")
    val keys = ColumnHash.int64At(batch, keyOrdinal)
    partitionLongKey(batch, keys, keys.values, numPartitions, carryNullKeys)

  /**
   * Partition on a date key. The bucket is `floorMod(days, numPartitions)`, the same rule as
   * [[partitionInt32]]. The output columns stay dates.
   */
  def partitionDate(
      batch: ColumnBatch,
      keyOrdinal: Int,
      numPartitions: Int,
      carryNullKeys: Boolean = false,
  ): Vector[ColumnBatch] =
    require(numPartitions > 0, s"numPartitions must be positive, got $numPartitions")
    val keys = dateAt(batch, keyOrdinal)
    partitionIntKey(batch, keys, keys.values, numPartitions, carryNullKeys)

  /**
   * Partition on a timestamp key. The bucket is `floorMod(Long.hashCode(micros), numPartitions)`,
   * the same rule as [[partitionInt64]]. The output columns stay timestamps.
   */
  def partitionTimestamp(
      batch: ColumnBatch,
      keyOrdinal: Int,
      numPartitions: Int,
      carryNullKeys: Boolean = false,
  ): Vector[ColumnBatch] =
    require(numPartitions > 0, s"numPartitions must be positive, got $numPartitions")
    val keys = timestampAt(batch, keyOrdinal)
    partitionLongKey(batch, keys, keys.values, numPartitions, carryNullKeys)

  /**
   * Partition on a time key. The bucket is `floorMod(Long.hashCode(micros), numPartitions)`, the
   * same rule as [[partitionInt64]]. The output columns stay times.
   */
  def partitionTime(
      batch: ColumnBatch,
      keyOrdinal: Int,
      numPartitions: Int,
      carryNullKeys: Boolean = false,
  ): Vector[ColumnBatch] =
    require(numPartitions > 0, s"numPartitions must be positive, got $numPartitions")
    val keys = timeAt(batch, keyOrdinal)
    partitionLongKey(batch, keys, keys.values, numPartitions, carryNullKeys)

  /**
   * Partition on a binary key. The bucket is `floorMod(BinaryKey.hashBinary(bytes),
   * numPartitions)`, matching the group and join key hash. Equal bytes land together.
   */
  def partitionBinary(
      batch: ColumnBatch,
      keyOrdinal: Int,
      numPartitions: Int,
      carryNullKeys: Boolean = false,
  ): Vector[ColumnBatch] =
    require(numPartitions > 0, s"numPartitions must be positive, got $numPartitions")
    val keys = binaryAt(batch, keyOrdinal)
    if (shareWhole(keys, numPartitions, carryNullKeys)) then Vector(batch)
    else
      val offsets = keys.offsets
      val bytes = keys.bytes
      assignParts(batch, keys.validity.words, numPartitions, carryNullKeys) { row =>
        Math.floorMod(BinaryKey.hashBinary(bytes, offsets(row), offsets(row + 1)), numPartitions)
      }

  /**
   * Partition on a uuid key. The bucket is `floorMod(BinaryKey.hashUuid(msb, lsb),
   * numPartitions)`, matching the group and join key hash. Equal pairs land together.
   */
  def partitionUuid(
      batch: ColumnBatch,
      keyOrdinal: Int,
      numPartitions: Int,
      carryNullKeys: Boolean = false,
  ): Vector[ColumnBatch] =
    require(numPartitions > 0, s"numPartitions must be positive, got $numPartitions")
    val keys = uuidAt(batch, keyOrdinal)
    if (shareWhole(keys, numPartitions, carryNullKeys)) then Vector(batch)
    else
      val msbs = keys.msbs
      val lssbs = keys.lssbs
      assignParts(batch, keys.validity.words, numPartitions, carryNullKeys) { row =>
        Math.floorMod(BinaryKey.hashUuid(msbs(row), lssbs(row)), numPartitions)
      }

  private def partitionIntKey(
      batch: ColumnBatch,
      keys: Column,
      values: Array[Int],
      numPartitions: Int,
      carryNullKeys: Boolean,
  ): Vector[ColumnBatch] =
    require(numPartitions > 0, s"numPartitions must be positive, got $numPartitions")
    if (shareWhole(keys, numPartitions, carryNullKeys)) then Vector(batch)
    else if (numPartitions & (numPartitions - 1)) == 0 then
      val mask = numPartitions - 1
      assignParts(batch, keys.validity.words, numPartitions, carryNullKeys) { row =>
        values(row) & mask
      }
    else
      assignParts(batch, keys.validity.words, numPartitions, carryNullKeys) { row =>
        Math.floorMod(values(row), numPartitions)
      }

  private def partitionLongKey(
      batch: ColumnBatch,
      keys: Column,
      values: Array[Long],
      numPartitions: Int,
      carryNullKeys: Boolean,
  ): Vector[ColumnBatch] =
    require(numPartitions > 0, s"numPartitions must be positive, got $numPartitions")
    if (shareWhole(keys, numPartitions, carryNullKeys)) then Vector(batch)
    else if (numPartitions & (numPartitions - 1)) == 0 then
      val mask = numPartitions - 1
      assignParts(batch, keys.validity.words, numPartitions, carryNullKeys) { row =>
        val value = values(row)
        ((value ^ (value >>> 32)).toInt) & mask
      }
    else
      assignParts(batch, keys.validity.words, numPartitions, carryNullKeys) { row =>
        Math.floorMod(java.lang.Long.hashCode(values(row)), numPartitions)
      }

  // Dest mirrors of the single-batch partition functions above, for the two-pass
  // [[DirectScatter.directPublish]] path. Same formulas and null-key rule; no whole-batch
  // shortcut, since the direct path writes every row into right-sized outputs anyway.

  private inline def destParts(
      batch: ColumnBatch,
      keyWords: Array[Long],
      parts: Int,
      carryNullKeys: Boolean,
  )(inline partOf: Int => Int): (Array[Int], Array[Int]) =
    val dest = new Array[Int](batch.length)
    val counts = new Array[Int](parts)
    assignSlots(batch.length, keyWords, dest, counts, carryNullKeys)(row => row, partOf)
    (dest, counts)

  private inline def destIntKey(
      batch: ColumnBatch,
      keys: Column,
      values: Array[Int],
      parts: Int,
      carryNullKeys: Boolean,
  ): (Array[Int], Array[Int]) =
    if (parts & (parts - 1)) == 0 then
      val mask = parts - 1
      destParts(batch, keys.validity.words, parts, carryNullKeys)(row => values(row) & mask)
    else
      destParts(batch, keys.validity.words, parts, carryNullKeys)(row =>
        Math.floorMod(values(row), parts),
      )

  private inline def destLongKey(
      batch: ColumnBatch,
      keys: Column,
      values: Array[Long],
      parts: Int,
      carryNullKeys: Boolean,
  ): (Array[Int], Array[Int]) =
    if (parts & (parts - 1)) == 0 then
      val mask = parts - 1
      destParts(batch, keys.validity.words, parts, carryNullKeys) { row =>
        val value = values(row)
        ((value ^ (value >>> 32)).toInt) & mask
      }
    else
      destParts(batch, keys.validity.words, parts, carryNullKeys)(row =>
        Math.floorMod(java.lang.Long.hashCode(values(row)), parts),
      )

  private def destInt32(
      batch: ColumnBatch,
      keyOrdinal: Int,
      parts: Int,
      carryNullKeys: Boolean,
  ): (Array[Int], Array[Int]) =
    val keys = ColumnHash.int32At(batch, keyOrdinal)
    destIntKey(batch, keys, keys.values, parts, carryNullKeys)

  private def destInt64(
      batch: ColumnBatch,
      keyOrdinal: Int,
      parts: Int,
      carryNullKeys: Boolean,
  ): (Array[Int], Array[Int]) =
    val keys = ColumnHash.int64At(batch, keyOrdinal)
    destLongKey(batch, keys, keys.values, parts, carryNullKeys)

  private def destDate(
      batch: ColumnBatch,
      keyOrdinal: Int,
      parts: Int,
      carryNullKeys: Boolean,
  ): (Array[Int], Array[Int]) =
    val keys = dateAt(batch, keyOrdinal)
    destIntKey(batch, keys, keys.values, parts, carryNullKeys)

  private def destTimestamp(
      batch: ColumnBatch,
      keyOrdinal: Int,
      parts: Int,
      carryNullKeys: Boolean,
  ): (Array[Int], Array[Int]) =
    val keys = timestampAt(batch, keyOrdinal)
    destLongKey(batch, keys, keys.values, parts, carryNullKeys)

  private def destTime(
      batch: ColumnBatch,
      keyOrdinal: Int,
      parts: Int,
      carryNullKeys: Boolean,
  ): (Array[Int], Array[Int]) =
    val keys = timeAt(batch, keyOrdinal)
    destLongKey(batch, keys, keys.values, parts, carryNullKeys)

  private def destBinary(
      batch: ColumnBatch,
      keyOrdinal: Int,
      parts: Int,
      carryNullKeys: Boolean,
  ): (Array[Int], Array[Int]) =
    val keys = binaryAt(batch, keyOrdinal)
    val offsets = keys.offsets
    val bytes = keys.bytes
    destParts(batch, keys.validity.words, parts, carryNullKeys) { row =>
      Math.floorMod(BinaryKey.hashBinary(bytes, offsets(row), offsets(row + 1)), parts)
    }

  private def destUuid(
      batch: ColumnBatch,
      keyOrdinal: Int,
      parts: Int,
      carryNullKeys: Boolean,
  ): (Array[Int], Array[Int]) =
    val keys = uuidAt(batch, keyOrdinal)
    val msbs = keys.msbs
    val lssbs = keys.lssbs
    destParts(batch, keys.validity.words, parts, carryNullKeys)(row =>
      Math.floorMod(BinaryKey.hashUuid(msbs(row), lssbs(row)), parts),
    )

  private def destDecimal(
      batch: ColumnBatch,
      keyOrdinal: Int,
      parts: Int,
      carryNullKeys: Boolean,
  ): (Array[Int], Array[Int]) =
    val keys = ColumnHash.decimalAt(batch, keyOrdinal)
    val keyValues = keys.values
    val keyScale = keys.scale
    destParts(batch, keys.validity.words, parts, carryNullKeys)(row =>
      Math.floorMod(DecimalRules.hash(keyValues(row), keyScale), parts),
    )

  private def destUtf8(
      batch: ColumnBatch,
      keyOrdinal: Int,
      parts: Int,
      carryNullKeys: Boolean,
  ): (Array[Int], Array[Int]) =
    val keys = utf8At(batch, keyOrdinal)
    val dictionary = keys.dictionary
    val codes = keys.codes
    if (dictionary.length > batch.length) then
      destParts(batch, keys.validity.words, parts, carryNullKeys) { row =>
        Math.floorMod(StringHash.hash(dictionary(codes(row))), parts)
      }
    else
      val hashes = StringHash.hashDictionary(dictionary)
      destParts(batch, keys.validity.words, parts, carryNullKeys)(row =>
        Math.floorMod(hashes(codes(row)), parts),
      )

  private def destKeys(
      batch: ColumnBatch,
      keys: Vector[Int],
      parts: Int,
      carryNullKeys: Boolean,
  ): (Array[Int], Array[Int]) =
    val first = keys.headOption.getOrElse(
      throw new IllegalArgumentException("partitionAllKeys needs at least one key"),
    )
    val hashAt = KeyHash.of(batch, keys)
    val words = WideGroup.columnAt(batch, first).validity.words
    destParts(batch, words, parts, carryNullKeys)(row => hashAt(row) % parts)

  private def destInt32Within(
      batch: ColumnBatch,
      keyOrdinal: Int,
      parentWidth: Int,
      parts: Int,
      carryNullKeys: Boolean,
  ): (Array[Int], Array[Int]) =
    val keys = ColumnHash.int32At(batch, keyOrdinal)
    val keyValues = keys.values
    destParts(batch, keys.validity.words, parts, carryNullKeys) { row =>
      Math.floorMod(Math.floorDiv(keyValues(row), parentWidth), parts)
    }

  private def destInt64Within(
      batch: ColumnBatch,
      keyOrdinal: Int,
      parentWidth: Int,
      parts: Int,
      carryNullKeys: Boolean,
  ): (Array[Int], Array[Int]) =
    val keys = ColumnHash.int64At(batch, keyOrdinal)
    val keyValues = keys.values
    destParts(batch, keys.validity.words, parts, carryNullKeys) { row =>
      val hash = java.lang.Long.hashCode(keyValues(row))
      Math.floorMod(Math.floorDiv(hash, parentWidth), parts)
    }

  private def destUtf8Within(
      batch: ColumnBatch,
      keyOrdinal: Int,
      parentWidth: Int,
      parts: Int,
      carryNullKeys: Boolean,
  ): (Array[Int], Array[Int]) =
    val keys = utf8At(batch, keyOrdinal)
    val dictionary = keys.dictionary
    val codes = keys.codes
    if (dictionary.length > batch.length) then
      destParts(batch, keys.validity.words, parts, carryNullKeys) { row =>
        val hash = StringHash.hash(dictionary(codes(row)))
        Math.floorMod(Math.floorDiv(hash, parentWidth), parts)
      }
    else
      val hashes = StringHash.hashDictionary(dictionary)
      destParts(batch, keys.validity.words, parts, carryNullKeys) { row =>
        val hash = hashes(codes(row))
        Math.floorMod(Math.floorDiv(hash, parentWidth), parts)
      }

  /**
   * Split one parent long bucket into `parts` pieces. The formula and null-key rule are in
   * `docs/SPILL-AND-NULLS.md`. [[partitionInt64]] is unchanged.
   */
  private[scarlet] def partitionInt64Within(
      batch: ColumnBatch,
      keyOrdinal: Int,
      parentWidth: Int,
      parts: Int,
      carryNullKeys: Boolean = false,
  ): Vector[ColumnBatch] =
    require(parentWidth > 0, s"parentWidth must be positive, got $parentWidth")
    require(parts > 0, s"parts must be positive, got $parts")
    val keys = ColumnHash.int64At(batch, keyOrdinal)
    // One piece already holds every row. Sharing the batch is safe when null keys are kept,
    // and when there is no null key to drop. The quotient is irrelevant at one piece.
    if (shareWhole(keys, parts, carryNullKeys)) then Vector(batch)
    else
      val keyValues = keys.values
      assignParts(batch, keys.validity.words, parts, carryNullKeys) { row =>
        val hash = java.lang.Long.hashCode(keyValues(row))
        Math.floorMod(Math.floorDiv(hash, parentWidth), parts)
      }

  /**
   * Partition every batch, then concatenate bucket `i` across batches. Bucket order follows
   * `batches`.
   */
  def partitionAll(
      batches: Vector[ColumnBatch],
      keyOrdinal: Int,
      numPartitions: Int,
      parallelism: Int,
      carryNullKeys: Boolean = false,
  ): Vector[ColumnBatch] =
    partitionAllWith(batches, "partitionAll", numPartitions, parallelism, carryNullKeys) {
      (batch, parts, carry) => destInt32(batch, keyOrdinal, parts, carry)
    }

  /**
   * [[partitionAll]] for a second split inside a parent bucket. Piece assignment is
   * [[partitionInt32Within]]. A null key is dropped. `parts` buckets are returned, including empty
   * ones, in piece order. [[partitionAll]] is unchanged.
   */
  def partitionAllWithin(
      batches: Vector[ColumnBatch],
      keyOrdinal: Int,
      parentWidth: Int,
      parts: Int,
      parallelism: Int,
      carryNullKeys: Boolean = false,
  ): Vector[ColumnBatch] =
    require(batches.nonEmpty, "partitionAllWithin needs at least one batch")
    require(parentWidth > 0, s"parentWidth must be positive, got $parentWidth")
    require(parts > 0, s"parts must be positive, got $parts")
    DirectScatter.directPublish(batches, parts, parallelism) { batch =>
      destInt32Within(batch, keyOrdinal, parentWidth, parts, carryNullKeys)
    }

  /**
   * [[partitionAll]] for int pairs addressed by a [[Selected]]. Only `rows(0 until count)` are
   * scattered. `numPartitions == 1` still builds one bucket and does not return the source batch.
   * A null key is dropped. A null value is copied with its validity bit. This is not the dense
   * loop with an identity index.
   */
  def partitionAllSelected(
      selected: Vector[Selected],
      keyOrdinal: Int,
      numPartitions: Int,
      parallelism: Int,
  ): Vector[ColumnBatch] =
    require(selected.nonEmpty, "partitionAllSelected needs at least one batch")
    DirectScatter.directPublishSelected(selected, numPartitions, parallelism) { one =>
      DirectScatter.destSelectedInt32(one, keyOrdinal, numPartitions)
    }

  /**
   * [[partitionAllUtf8]] for a dictionary string key addressed by a [[Selected]]. Only
   * `rows(0 until count)` are scattered. A null key is dropped. `""` hashes to 0 and is kept. Each
   * bucket shares the source dictionary. `numPartitions == 1` still builds one bucket and does not
   * return the source batch when the selection is not the whole batch. This is not the dense loop
   * with an identity index.
   */
  def partitionAllSelectedUtf8(
      selected: Vector[Selected],
      keyOrdinal: Int,
      numPartitions: Int,
      parallelism: Int,
  ): Vector[ColumnBatch] =
    require(selected.nonEmpty, "partitionAllSelectedUtf8 needs at least one batch")
    DirectScatter.directPublishSelected(selected, numPartitions, parallelism) { one =>
      DirectScatter.destSelectedUtf8(one, keyOrdinal, numPartitions)
    }

  /**
   * [[partitionAll]] for an `Int64` key. Bucket assignment is [[partitionInt64]]. `partitionAll`
   * itself still partitions `Int32` keys with `floorMod(key, numPartitions)`.
   */
  def partitionAllInt64(
      batches: Vector[ColumnBatch],
      keyOrdinal: Int,
      numPartitions: Int,
      parallelism: Int,
      carryNullKeys: Boolean = false,
  ): Vector[ColumnBatch] =
    partitionAllWith(batches, "partitionAllInt64", numPartitions, parallelism, carryNullKeys) {
      (batch, parts, carry) => destInt64(batch, keyOrdinal, parts, carry)
    }

  /** [[partitionAll]] for a date key. Bucket assignment is [[partitionDate]]. */
  def partitionAllDate(
      batches: Vector[ColumnBatch],
      keyOrdinal: Int,
      numPartitions: Int,
      parallelism: Int,
      carryNullKeys: Boolean = false,
  ): Vector[ColumnBatch] =
    partitionAllWith(batches, "partitionAllDate", numPartitions, parallelism, carryNullKeys) {
      (batch, parts, carry) => destDate(batch, keyOrdinal, parts, carry)
    }

  /** [[partitionAll]] for a timestamp key. Bucket assignment is [[partitionTimestamp]]. */
  def partitionAllTimestamp(
      batches: Vector[ColumnBatch],
      keyOrdinal: Int,
      numPartitions: Int,
      parallelism: Int,
      carryNullKeys: Boolean = false,
  ): Vector[ColumnBatch] =
    partitionAllWith(batches, "partitionAllTimestamp", numPartitions, parallelism, carryNullKeys) {
      (batch, parts, carry) => destTimestamp(batch, keyOrdinal, parts, carry)
    }

  /** [[partitionAll]] for a time key. Bucket assignment is [[partitionTime]]. */
  def partitionAllTime(
      batches: Vector[ColumnBatch],
      keyOrdinal: Int,
      numPartitions: Int,
      parallelism: Int,
      carryNullKeys: Boolean = false,
  ): Vector[ColumnBatch] =
    partitionAllWith(batches, "partitionAllTime", numPartitions, parallelism, carryNullKeys) {
      (batch, parts, carry) => destTime(batch, keyOrdinal, parts, carry)
    }

  /** [[partitionAll]] for a binary key. Bucket assignment is [[partitionBinary]]. */
  def partitionAllBinary(
      batches: Vector[ColumnBatch],
      keyOrdinal: Int,
      numPartitions: Int,
      parallelism: Int,
      carryNullKeys: Boolean = false,
  ): Vector[ColumnBatch] =
    partitionAllWith(batches, "partitionAllBinary", numPartitions, parallelism, carryNullKeys) {
      (batch, parts, carry) => destBinary(batch, keyOrdinal, parts, carry)
    }

  /** [[partitionAll]] for a uuid key. Bucket assignment is [[partitionUuid]]. */
  def partitionAllUuid(
      batches: Vector[ColumnBatch],
      keyOrdinal: Int,
      numPartitions: Int,
      parallelism: Int,
      carryNullKeys: Boolean = false,
  ): Vector[ColumnBatch] =
    partitionAllWith(batches, "partitionAllUuid", numPartitions, parallelism, carryNullKeys) {
      (batch, parts, carry) => destUuid(batch, keyOrdinal, parts, carry)
    }

  /**
   * Partition on a decimal key. The bucket is `floorMod(DecimalRules.hash(unscaled, scale),
   * numPartitions)`, so equal values at different scales land together.
   */
  def partitionDecimal(
      batch: ColumnBatch,
      keyOrdinal: Int,
      numPartitions: Int,
      carryNullKeys: Boolean = false,
  ): Vector[ColumnBatch] =
    require(numPartitions > 0, s"numPartitions must be positive, got $numPartitions")
    val keys = ColumnHash.decimalAt(batch, keyOrdinal)
    if (shareWhole(keys, numPartitions, carryNullKeys)) then Vector(batch)
    else
      val keyValues = keys.values
      val keyScale = keys.scale
      assignParts(batch, keys.validity.words, numPartitions, carryNullKeys) { row =>
        Math.floorMod(DecimalRules.hash(keyValues(row), keyScale), numPartitions)
      }

  /**
   * [[partitionAll]] for a decimal key. Bucket assignment is [[partitionDecimal]].
   */
  def partitionAllDecimal(
      batches: Vector[ColumnBatch],
      keyOrdinal: Int,
      numPartitions: Int,
      parallelism: Int,
      carryNullKeys: Boolean = false,
  ): Vector[ColumnBatch] =
    partitionAllWith(batches, "partitionAllDecimal", numPartitions, parallelism, carryNullKeys) {
      (batch, parts, carry) => destDecimal(batch, keyOrdinal, parts, carry)
    }

  /**
   * Partition on [[KeyHash]] of every key in `keys`, so a skewed or low-cardinality first key
   * still spreads over the buckets. A row whose first key is null is dropped, or goes to partition
   * 0 with `carryNullKeys`, as a split on that key alone does.
   */
  def partitionAllKeys(
      batches: Vector[ColumnBatch],
      keys: Vector[Int],
      numPartitions: Int,
      parallelism: Int,
      carryNullKeys: Boolean,
  ): Vector[ColumnBatch] =
    require(numPartitions > 0, s"numPartitions must be positive, got $numPartitions")
    partitionAllWith(batches, "partitionAllKeys", numPartitions, parallelism, carryNullKeys) {
      (batch, parts, carry) => destKeys(batch, keys, parts, carry)
    }

  private def partitionAllWith(
      batches: Vector[ColumnBatch],
      label: String,
      numPartitions: Int,
      parallelism: Int,
      carryNullKeys: Boolean,
  )(destOf: (ColumnBatch, Int, Boolean) => (Array[Int], Array[Int])): Vector[ColumnBatch] =
    require(batches.nonEmpty, s"$label needs at least one batch")
    DirectScatter.directPublish(batches, numPartitions, parallelism) { batch =>
      destOf(batch, numPartitions, carryNullKeys)
    }

  /**
   * [[partitionAllInt64]] for a second split inside a parent bucket. Piece assignment is
   * [[partitionInt64Within]]. A null key is dropped. `parts` buckets are returned, including empty
   * ones, in piece order. [[partitionAllInt64]] is unchanged.
   */
  def partitionAllInt64Within(
      batches: Vector[ColumnBatch],
      keyOrdinal: Int,
      parentWidth: Int,
      parts: Int,
      parallelism: Int,
      carryNullKeys: Boolean = false,
  ): Vector[ColumnBatch] =
    require(batches.nonEmpty, "partitionAllInt64Within needs at least one batch")
    require(parentWidth > 0, s"parentWidth must be positive, got $parentWidth")
    require(parts > 0, s"parts must be positive, got $parts")
    DirectScatter.directPublish(batches, parts, parallelism) { batch =>
      destInt64Within(batch, keyOrdinal, parentWidth, parts, carryNullKeys)
    }

  /**
   * Partition on a dictionary string key. The bucket is
   * `floorMod(StringHash.hash(text), numPartitions)`, matching `HashPartitioner`. The dictionary
   * is hashed once. A clear key bit is dropped unless `carryNullKeys` is set, in which case it
   * goes to partition 0. `""` hashes to 0 and is kept. The default is off.
   */
  def partitionUtf8(
      batch: ColumnBatch,
      keyOrdinal: Int,
      numPartitions: Int,
      carryNullKeys: Boolean = false,
  ): Vector[ColumnBatch] =
    require(numPartitions > 0, s"numPartitions must be positive, got $numPartitions")
    val keys = utf8At(batch, keyOrdinal)
    // One partition already holds every row. Sharing the batch is safe when null keys are kept,
    // and when there is no null key to drop.
    if (shareWhole(keys, numPartitions, carryNullKeys)) then Vector(batch)
    else
      val dictionary = keys.dictionary
      val codes = keys.codes
      if (dictionary.length > batch.length) then
        assignParts(batch, keys.validity.words, numPartitions, carryNullKeys) { row =>
          Math.floorMod(StringHash.hash(dictionary(codes(row))), numPartitions)
        }
      else
        val hashes = StringHash.hashDictionary(dictionary)
        assignParts(batch, keys.validity.words, numPartitions, carryNullKeys) { row =>
          Math.floorMod(hashes(codes(row)), numPartitions)
        }

  /**
   * [[partitionAll]] for a dictionary string key. Bucket assignment is [[partitionUtf8]].
   * Concatenation remaps unlike dictionaries, so each combined bucket has one dictionary.
   * `carryNullKeys` defaults to false, so a null key is dropped unless the caller opts in.
   */
  def partitionAllUtf8(
      batches: Vector[ColumnBatch],
      keyOrdinal: Int,
      numPartitions: Int,
      parallelism: Int,
      carryNullKeys: Boolean = false,
  ): Vector[ColumnBatch] =
    require(batches.nonEmpty, "partitionAllUtf8 needs at least one batch")
    partitionAllWith(batches, "partitionAllUtf8", numPartitions, parallelism, carryNullKeys) {
      (batch, parts, carry) => destUtf8(batch, keyOrdinal, parts, carry)
    }

  /**
   * Split one parent string bucket into `parts` pieces. The formula, null-key rule, and `""`
   * handling are in `docs/SPILL-AND-NULLS.md`. [[partitionUtf8]] is unchanged.
   */
  private[scarlet] def partitionUtf8Within(
      batch: ColumnBatch,
      keyOrdinal: Int,
      parentWidth: Int,
      parts: Int,
      carryNullKeys: Boolean = false,
  ): Vector[ColumnBatch] =
    require(parentWidth > 0, s"parentWidth must be positive, got $parentWidth")
    require(parts > 0, s"parts must be positive, got $parts")
    val keys = utf8At(batch, keyOrdinal)
    // One piece already holds every row. Sharing the batch is safe when null keys are kept,
    // and when there is no null key to drop. The quotient is irrelevant at one piece.
    if (shareWhole(keys, parts, carryNullKeys)) then Vector(batch)
    else
      val dictionary = keys.dictionary
      val codes = keys.codes
      if (dictionary.length > batch.length) then
        assignParts(batch, keys.validity.words, parts, carryNullKeys) { row =>
          val hash = StringHash.hash(dictionary(codes(row)))
          Math.floorMod(Math.floorDiv(hash, parentWidth), parts)
        }
      else
        val hashes = StringHash.hashDictionary(dictionary)
        assignParts(batch, keys.validity.words, parts, carryNullKeys) { row =>
          val hash = hashes(codes(row))
          Math.floorMod(Math.floorDiv(hash, parentWidth), parts)
        }

  /**
   * [[partitionAllUtf8]] for a second split inside a parent bucket. Piece assignment is
   * [[partitionUtf8Within]]. A null key is dropped. `parts` buckets are returned, including empty
   * ones, in piece order. [[partitionAllUtf8]] is unchanged.
   */
  def partitionAllUtf8Within(
      batches: Vector[ColumnBatch],
      keyOrdinal: Int,
      parentWidth: Int,
      parts: Int,
      parallelism: Int,
      carryNullKeys: Boolean = false,
  ): Vector[ColumnBatch] =
    require(batches.nonEmpty, "partitionAllUtf8Within needs at least one batch")
    require(parentWidth > 0, s"parentWidth must be positive, got $parentWidth")
    require(parts > 0, s"parts must be positive, got $parts")
    DirectScatter.directPublish(batches, parts, parallelism) { batch =>
      destUtf8Within(batch, keyOrdinal, parentWidth, parts, carryNullKeys)
    }

  private def shareWhole(keys: Column, parts: Int, carryNullKeys: Boolean): Boolean =
    parts == 1 && (carryNullKeys || ColumnHash.fullyPresent(keys))

  /**
   * Gives each of slots rows its part, partOf(row) for a set key bit, where rowAt(slot) is the row
   * the slot reads. A null key goes to nullKeyPartition when carryNullKeys is set and is dropped
   * otherwise. Fills dest and counts for the scatter. Inline, so each caller keeps its own row
   * loop with its own hash.
   */
  private inline def assignSlots(
      slots: Int,
      keyWords: Array[Long],
      dest: Array[Int],
      counts: Array[Int],
      inline carryNullKeys: Boolean,
  )(inline rowAt: Int => Int, inline partOf: Int => Int): Unit =
    var slot = 0
    while (slot < slots) {
      val row = rowAt(slot)
      if (Validity.isSet(keyWords, row)) then
        val part = partOf(row)
        dest(slot) = part
        counts(part) += 1
      else if (carryNullKeys) then
        dest(slot) = nullKeyPartition
        counts(nullKeyPartition) += 1
      else dest(slot) = -1
      slot += 1
    }

  /** [[assignSlots]] over every row of the batch, then scatters. */
  private inline def assignParts(
      batch: ColumnBatch,
      keyWords: Array[Long],
      parts: Int,
      carryNullKeys: Boolean,
  )(inline partOf: Int => Int): Vector[ColumnBatch] =
    val (dest, counts) = destParts(batch, keyWords, parts, carryNullKeys)(partOf)
    scatterToBuckets(batch, dest, counts)

  private def scatterToBuckets(
      batch: ColumnBatch,
      dest: Array[Int],
      counts: Array[Int],
  ): Vector[ColumnBatch] =
    bucketsFromScattered(
      batch,
      batch.columns.map(column => scatter(column, dest, counts)).toVector,
      counts,
    )

  private def bucketsFromScattered(
      batch: ColumnBatch,
      scattered: Vector[Vector[Column]],
      counts: Array[Int],
  ): Vector[ColumnBatch] =
    Vector.tabulate(counts.length) { part =>
      val columns = scattered.map(column => bucketAt(column, part))
      new ColumnBatch(batch.schema, columns, counts(part))
    }

  private def dateAt(batch: ColumnBatch, ordinal: Int): DateColumn =
    ColumnKernel.columnAt(batch, ordinal) match
      case dates: DateColumn => dates
      case other =>
        throw new IllegalArgumentException(
          s"column $ordinal is ${other.logicalType}, expected Date",
        )

  private def timestampAt(batch: ColumnBatch, ordinal: Int): TimestampColumn =
    ColumnKernel.columnAt(batch, ordinal) match
      case stamps: TimestampColumn => stamps
      case other =>
        throw new IllegalArgumentException(
          s"column $ordinal is ${other.logicalType}, expected Timestamp",
        )

  private def timeAt(batch: ColumnBatch, ordinal: Int): TimeColumn =
    ColumnKernel.columnAt(batch, ordinal) match
      case times: TimeColumn => times
      case other =>
        throw new IllegalArgumentException(
          s"column $ordinal is ${other.logicalType}, expected Time",
        )

  private def binaryAt(batch: ColumnBatch, ordinal: Int): BinaryColumn =
    ColumnKernel.columnAt(batch, ordinal) match
      case binaries: BinaryColumn => binaries
      case other =>
        throw new IllegalArgumentException(
          s"column $ordinal is ${other.logicalType}, expected Binary",
        )

  private def uuidAt(batch: ColumnBatch, ordinal: Int): UuidColumn =
    ColumnKernel.columnAt(batch, ordinal) match
      case uuids: UuidColumn => uuids
      case other =>
        throw new IllegalArgumentException(
          s"column $ordinal is ${other.logicalType}, expected Uuid",
        )

  private def utf8At(batch: ColumnBatch, ordinal: Int): DictUtf8Column =
    ColumnKernel.asUtf8(ColumnKernel.columnAt(batch, ordinal), ordinal)

  private def bucketAt[A](buckets: Vector[A], part: Int): A =
    ColumnBatches.bucketAt(buckets, part)

  private def scatter(column: Column, dest: Array[Int], counts: Array[Int]): Vector[Column] =
    column match
      case int32: Int32Column => scatterInt32(int32, dest, counts)
      case int64: Int64Column => scatterInt64(int64, dest, counts)
      case float64: Float64Column => scatterFloat64(float64, dest, counts)
      case float32: Float32Column => scatterFloat32(float32, dest, counts)
      case bool: BoolColumn => scatterBool(bool, dest, counts)
      case utf8: DictUtf8Column => scatterUtf8(utf8, dest, counts)
      case decimal: DecimalColumn => scatterDecimal(decimal, dest, counts)
      case date: DateColumn =>
        scatterValues(date.values, date.validity, dest, counts, dest.length, s => s)(DateColumn.of)
      case stamp: TimestampColumn =>
        scatterValues(stamp.values, stamp.validity, dest, counts, dest.length, s => s)(
          TimestampColumn.of,
        )
      case time: TimeColumn =>
        scatterValues(time.values, time.validity, dest, counts, dest.length, s => s)(TimeColumn.of)
      case binary: BinaryColumn =>
        scatterIndexed(dest, counts)((indices, count) =>
          BinaryColumn.gather(binary, indices, count, count),
        )
      case uuid: UuidColumn =>
        scatterIndexed(dest, counts)((indices, count) =>
          UuidColumn.gather(uuid, indices, count, count),
        )

  /* The scatter fills one index array per part by slot; a while loop avoids an iterator
   * allocation. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def scatterIndexed(
      dest: Array[Int],
      counts: Array[Int],
  )(gather: (Array[Int], Int) => Column): Vector[Column] =
    val indices = counts.map(count => new Array[Int](count))
    val cursor = new Array[Int](counts.length)
    var slot = 0
    while (slot < dest.length) {
      val part = dest(slot)
      if (part >= 0) then
        indices(part)(cursor(part)) = slot
        cursor(part) += 1
      slot += 1
    }
    indices.indices.map(part => gather(indices(part), counts(part))).toVector

  private def scatterInt32(c: Int32Column, dest: Array[Int], counts: Array[Int]): Vector[Column] =
    scatterValues(c.values, c.validity, dest, counts, dest.length, s => s)(Int32Column.of)

  private def scatterInt64(c: Int64Column, dest: Array[Int], counts: Array[Int]): Vector[Column] =
    scatterValues(c.values, c.validity, dest, counts, dest.length, s => s)(Int64Column.of)

  private def scatterFloat64(
      c: Float64Column,
      dest: Array[Int],
      counts: Array[Int],
  ): Vector[Column] =
    scatterValues(c.values, c.validity, dest, counts, dest.length, s => s)(Float64Column.of)

  private def scatterFloat32(
      c: Float32Column,
      dest: Array[Int],
      counts: Array[Int],
  ): Vector[Column] =
    scatterValues(c.values, c.validity, dest, counts, dest.length, s => s)(Float32Column.of)

  private def scatterBool(c: BoolColumn, dest: Array[Int], counts: Array[Int]): Vector[Column] =
    scatterValues(c.values, c.validity, dest, counts, dest.length, s => s)(BoolColumn.of)

  /** The dictionary is shared. */
  private def scatterUtf8(
      c: DictUtf8Column,
      dest: Array[Int],
      counts: Array[Int],
  ): Vector[Column] =
    scatterValues(c.codes, c.validity, dest, counts, dest.length, s => s)(
      DictUtf8Column.of(c.dictionary, _, _, _),
    )

  private def scatterDecimal(
      c: DecimalColumn,
      dest: Array[Int],
      counts: Array[Int],
  ): Vector[Column] =
    scatterValues(c.values, c.validity, dest, counts, dest.length, s => s)(
      DecimalColumn.trusted(c.precision, c.scale, _, _, _),
    )

  /** Same builders as [[scatterInt32]]. Each read is `values(rows(slot))`. */
  private inline def scatterValues[A: ClassTag](
      values: Array[A],
      validity: Validity,
      dest: Array[Int],
      counts: Array[Int],
      slots: Int,
      inline rowOf: Int => Int,
  )(inline build: (Array[A], Validity, Int) => Column): Vector[Column] =
    val allPresent = Validity.livePresent(validity, values.length)
    if counts.length == 2 then
      val out0 = new Array[A](counts(0))
      val out1 = new Array[A](counts(1))
      var slot = 0
      if allPresent then
        var at0 = 0
        var at1 = 0
        while (slot < slots) do
          val part = dest(slot)
          if (part == 0) then
            out0(at0) = values(rowOf(slot))
            at0 += 1
          else if (part == 1) then
            out1(at1) = values(rowOf(slot))
            at1 += 1
          slot += 1
        Vector(
          build(out0, Validity.allValid(counts(0)), counts(0)),
          build(out1, Validity.allValid(counts(1)), counts(1)),
        )
      else
        val bits = validity.words
        val w0 = Validity.allocate(counts(0))
        val w1 = Validity.allocate(counts(1))
        var at0 = 0
        var at1 = 0
        while (slot < slots) do
          val part = dest(slot)
          if (part == 0) then
            val row = rowOf(slot)
            out0(at0) = values(row)
            if (Validity.isSet(bits, row)) then Validity.setBit(w0, at0)
            at0 += 1
          else if (part == 1) then
            val row = rowOf(slot)
            out1(at1) = values(row)
            if (Validity.isSet(bits, row)) then Validity.setBit(w1, at1)
            at1 += 1
          slot += 1
        Vector(
          build(out0, Validity.fromWords(w0, counts(0)), counts(0)),
          build(out1, Validity.fromWords(w1, counts(1)), counts(1)),
        )
    else
      val outputs = counts.map(count => new Array[A](count))
      val words =
        if allPresent then Array.empty[Array[Long]]
        else counts.map(count => Validity.allocate(count))
      val cursor = new Array[Int](counts.length)
      var slot = 0
      if allPresent then
        // Present rows need no validity copy; every bucket is all-valid.
        while (slot < slots) do
          val part = dest(slot)
          if (part >= 0) then
            val at = cursor(part)
            outputs(part)(at) = values(rowOf(slot))
            cursor(part) = at + 1
          slot += 1
      else
        val bits = validity.words
        while (slot < slots) do
          val part = dest(slot)
          if (part >= 0) then
            val at = cursor(part)
            val row = rowOf(slot)
            outputs(part)(at) = values(row)
            if (Validity.isSet(bits, row)) then Validity.setBit(words(part), at)
            cursor(part) = at + 1
          slot += 1
      outputs.indices.map { part =>
        val bucketValidity =
          if allPresent then Validity.allValid(counts(part))
          else Validity.fromWords(words(part), counts(part))
        build(outputs(part), bucketValidity, counts(part))
      }.toVector
