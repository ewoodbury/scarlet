package com.ewoodbury.scarlet.columnar.internal

import scala.reflect.ClassTag

import com.ewoodbury.scarlet.core.ColumnKind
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
      (batch, parts, carry) => partitionInt32(batch, keyOrdinal, parts, carry)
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
    scatterThenPublish(batches, parts, parallelism) { batch =>
      partitionInt32Within(batch, keyOrdinal, parentWidth, parts, carryNullKeys)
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
    scatterThenPublish(selected, numPartitions, parallelism) { one =>
      partitionSelected(one, keyOrdinal, numPartitions)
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
    scatterThenPublish(selected, numPartitions, parallelism) { one =>
      partitionSelectedUtf8(one, keyOrdinal, numPartitions)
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
      (batch, parts, carry) => partitionInt64(batch, keyOrdinal, parts, carry)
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
      (batch, parts, carry) => partitionDate(batch, keyOrdinal, parts, carry)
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
      (batch, parts, carry) => partitionTimestamp(batch, keyOrdinal, parts, carry)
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
      (batch, parts, carry) => partitionTime(batch, keyOrdinal, parts, carry)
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
      (batch, parts, carry) => partitionBinary(batch, keyOrdinal, parts, carry)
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
      (batch, parts, carry) => partitionUuid(batch, keyOrdinal, parts, carry)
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
      (batch, parts, carry) => partitionDecimal(batch, keyOrdinal, parts, carry)
    }

  /**
   * Partition on the hash of every key in `keys`, so a low-cardinality first key no longer
   * confines all rows to a few buckets. The bucket is `floorMod(combinedHash, numPartitions)`,
   * combining each key's own hash with `h = 31 * h + hash`. Null handling follows the first key,
   * as in the single-key paths: a clear first-key bit is dropped unless the first key is binary or
   * uuid, in which case it goes to partition 0.
   */
  def partitionAllKeys(
      batches: Vector[ColumnBatch],
      keys: Vector[Int],
      kinds: Vector[ColumnKind],
      numPartitions: Int,
      parallelism: Int,
  ): Vector[ColumnBatch] =
    require(batches.nonEmpty, "partitionAllKeys needs at least one batch")
    require(keys.nonEmpty, "partitionAllKeys needs at least one key")
    val carryNullKeys = kinds.headOption match
      case Some(ColumnKind.Binary | ColumnKind.Uuid) => true
      case _ => false
    scatterThenPublish(batches, numPartitions, parallelism) { batch =>
      partitionKeys(batch, keys, kinds, numPartitions, carryNullKeys)
    }

  private def partitionKeys(
      batch: ColumnBatch,
      keys: Vector[Int],
      kinds: Vector[ColumnKind],
      numPartitions: Int,
      carryNullKeys: Boolean,
  ): Vector[ColumnBatch] =
    require(numPartitions > 0, s"numPartitions must be positive, got $numPartitions")
    val firstOrdinal = keys.headOption.getOrElse(
      throw new IllegalStateException("partitionKeys needs at least one key"),
    )
    val first = ColumnKernel.columnAt(batch, firstOrdinal)
    if (shareWhole(first, numPartitions, carryNullKeys)) then Vector(batch)
    else
      val extractors = keys
        .zip(kinds)
        .map { (ordinal, kind) =>
          kind match
            case ColumnKind.Int32 =>
              val values = ColumnHash.int32At(batch, ordinal).values
              (row: Int) => values(row)
            case ColumnKind.Date =>
              val values = dateAt(batch, ordinal).values
              (row: Int) => values(row)
            case ColumnKind.Int64 =>
              val values = ColumnHash.int64At(batch, ordinal).values
              (row: Int) => java.lang.Long.hashCode(values(row))
            case ColumnKind.Timestamp =>
              val values = timestampAt(batch, ordinal).values
              (row: Int) => java.lang.Long.hashCode(values(row))
            case ColumnKind.Time =>
              val values = timeAt(batch, ordinal).values
              (row: Int) => java.lang.Long.hashCode(values(row))
            case ColumnKind.Decimal(_, _) =>
              val column = ColumnHash.decimalAt(batch, ordinal)
              (row: Int) => DecimalRules.hash(column.values(row), column.scale)
            case ColumnKind.Utf8 =>
              val column = utf8At(batch, ordinal)
              val hashes = StringHash.hashDictionary(column.dictionary)
              (row: Int) => hashes(column.codes(row))
            case ColumnKind.Binary =>
              val column = binaryAt(batch, ordinal)
              (row: Int) =>
                BinaryKey.hashBinary(column.bytes, column.offsets(row), column.offsets(row + 1))
            case ColumnKind.Uuid =>
              val column = uuidAt(batch, ordinal)
              (row: Int) => BinaryKey.hashUuid(column.msbs(row), column.lssbs(row))
            case other =>
              throw new IllegalStateException(s"wide group key $other cannot be hash-partitioned")
        }
        .toArray
      assignParts(batch, first.validity.words, numPartitions, carryNullKeys) { row =>
        var combined = 0
        var index = 0
        while index < extractors.length do
          combined = 31 * combined + extractors(index)(row)
          index += 1
        Math.floorMod(combined, numPartitions)
      }

  private def partitionAllWith(
      batches: Vector[ColumnBatch],
      label: String,
      numPartitions: Int,
      parallelism: Int,
      carryNullKeys: Boolean,
  )(partition: (ColumnBatch, Int, Boolean) => Vector[ColumnBatch]): Vector[ColumnBatch] =
    require(batches.nonEmpty, s"$label needs at least one batch")
    scatterThenPublish(batches, numPartitions, parallelism) { batch =>
      partition(batch, numPartitions, carryNullKeys)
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
    scatterThenPublish(batches, parts, parallelism) { batch =>
      partitionInt64Within(batch, keyOrdinal, parentWidth, parts, carryNullKeys)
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
    scatterThenPublish(batches, numPartitions, parallelism) { batch =>
      partitionUtf8(batch, keyOrdinal, numPartitions, carryNullKeys)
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
    scatterThenPublish(batches, parts, parallelism) { batch =>
      partitionUtf8Within(batch, keyOrdinal, parentWidth, parts, carryNullKeys)
    }

  private def partitionSelected(
      selected: Selected,
      keyOrdinal: Int,
      numPartitions: Int,
  ): Vector[ColumnBatch] =
    require(numPartitions > 0, s"numPartitions must be positive, got $numPartitions")
    val keys = ColumnHash.int32At(selected.batch, keyOrdinal)
    val keyValues = keys.values
    assignSelected(selected, keys.validity.words, numPartitions)(row =>
      Math.floorMod(keyValues(row), numPartitions),
    )(scatterSelected)

  private def partitionSelectedUtf8(
      selected: Selected,
      keyOrdinal: Int,
      numPartitions: Int,
  ): Vector[ColumnBatch] =
    require(numPartitions > 0, s"numPartitions must be positive, got $numPartitions")
    val keys = utf8At(selected.batch, keyOrdinal)
    val hashes = StringHash.hashDictionary(keys.dictionary)
    val codes = keys.codes
    assignSelected(selected, keys.validity.words, numPartitions)(row =>
      Math.floorMod(hashes(codes(row)), numPartitions),
    )(scatterSelectedUtf8)

  /** [[assignSlots]] over the live slots of a selection, dropping null keys, then scatters. */
  private inline def assignSelected(
      selected: Selected,
      keyWords: Array[Long],
      parts: Int,
  )(inline partOf: Int => Int)(
      inline scatterColumn: (Column, Array[Int], Int, Array[Int], Array[Int]) => Vector[Column],
  ): Vector[ColumnBatch] =
    val rows = selected.rows
    val live = selected.count
    val dest = new Array[Int](live)
    val counts = new Array[Int](parts)
    assignSlots(live, keyWords, dest, counts, false)(rows(_), partOf)
    bucketsFromScattered(
      selected.batch,
      selected.batch.columns
        .map(column => scatterColumn(column, rows, live, dest, counts))
        .toVector,
      counts,
    )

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
    val dest = new Array[Int](batch.length)
    val counts = new Array[Int](parts)
    assignSlots(batch.length, keyWords, dest, counts, carryNullKeys)(row => row, partOf)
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

  // ownScattered returns before publishOwned. The piece vectors die with that frame, so
  // overwriting a bucket's slots drops those pieces before the next bucket is built.
  private def scatterThenPublish[A](
      inputs: Vector[A],
      parts: Int,
      parallelism: Int,
  )(scatterOne: A => Vector[ColumnBatch]): Vector[ColumnBatch] =
    require(parallelism > 0, s"parallelism must be positive, got $parallelism")
    val live = ownScattered(inputs, parallelism, scatterOne)
    publishOwned(live, parts, parallelism)

  private def ownScattered[A](
      inputs: Vector[A],
      parallelism: Int,
      scatterOne: A => Vector[ColumnBatch],
  ): Array[Array[ColumnBatch]] =
    val scattered = MorselScheduler.map(inputs, parallelism)((_, one) => scatterOne(one)).toArray
    val live = new Array[Array[ColumnBatch]](scattered.length)
    var row = 0
    while row < scattered.length do
      live(row) = scattered(row).toArray
      row += 1
    live

  private def publishOwned(
      live: Array[Array[ColumnBatch]],
      parts: Int,
      parallelism: Int,
  ): Vector[ColumnBatch] =
    require(parallelism > 0, s"parallelism must be positive, got $parallelism")
    if parts == 0 || live.length == 0 then Vector.empty
    else
      val memo = new DictionaryMemo
      val out = new Array[ColumnBatch](parts)
      var part = 0
      while part < parts do
        val published =
          val width = live.length
          val slices = new Array[ColumnBatch](width)
          var row = 0
          while row < width do
            slices(row) = live(row)(part)
            row += 1
          ColumnBatches.concat(slices.toVector, memo)
        out(part) = published
        var row = 0
        while row < live.length do
          live(row)(part) = published
          row += 1
        part += 1
      out.toVector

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

  private def scatterSelected(
      column: Column,
      rows: Array[Int],
      count: Int,
      dest: Array[Int],
      counts: Array[Int],
  ): Vector[Column] =
    column match
      case int32: Int32Column => scatterInt32Selected(int32, rows, count, dest, counts)
      case other =>
        throw new IllegalArgumentException(
          s"selection scatter expected Int32, found ${other.logicalType}",
        )

  private def scatterSelectedUtf8(
      column: Column,
      rows: Array[Int],
      count: Int,
      dest: Array[Int],
      counts: Array[Int],
  ): Vector[Column] =
    column match
      case utf8: DictUtf8Column => scatterUtf8Rows(utf8, rows, count, dest, counts)
      case int32: Int32Column => scatterInt32Selected(int32, rows, count, dest, counts)
      case other =>
        throw new IllegalArgumentException(
          s"utf8 selection scatter expected Utf8Dict or Int32, found ${other.logicalType}",
        )

  // One method per kind keeps one copy loop per JIT unit; scatterValues expands into each.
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
  private def scatterInt32Selected(
      c: Int32Column,
      rows: Array[Int],
      count: Int,
      dest: Array[Int],
      counts: Array[Int],
  ): Vector[Column] =
    scatterValues(c.values, c.validity, dest, counts, count, s => rows(s))(Int32Column.of)

  /**
   * Same builders as [[scatterUtf8]]. Each read is `codes(rows(slot))`. The dictionary is shared.
   */
  private def scatterUtf8Rows(
      c: DictUtf8Column,
      rows: Array[Int],
      count: Int,
      dest: Array[Int],
      counts: Array[Int],
  ): Vector[Column] =
    scatterValues(c.codes, c.validity, dest, counts, count, s => rows(s))(
      DictUtf8Column.of(c.dictionary, _, _, _),
    )

  /**
   * Copies slot `s`'s value and validity bit, read at row `rowOf(s)`, to the next free index of
   * part `dest(s)`; a negative part drops the slot. Inline, so each caller gets its own loop over
   * its own primitive array type.
   */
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
