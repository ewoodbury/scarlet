package com.ewoodbury.scarlet.columnar.internal

/**
 * Spill for one post-exchange `countByKey` bucket over its budget, per key kind.
 *
 * Int: estimate [[HashCount.inputRowBytes]], which charges each row as its own key on purpose;
 * split [[HashExchange.partitionAll]]. Long: [[LongHashCount.inputRowBytes]] (8-byte keys) and
 * [[HashExchange.partitionAllInt64]]. String: [[StringHashCount.inputRowBytes]] (code plus UTF-8
 * bytes, not the source column; an empty bucket is zero, dictionary included) and
 * [[HashExchange.partitionAllUtf8]]. [[ColumnBatches.concat]] remaps unlike dictionaries before
 * [[StringHashCount.addCounts]] compares codes. Shared spill, null-key, and refusal policy:
 * `docs/SPILL-AND-NULLS.md`.
 */
private[scarlet] val HashCountSpill: HashCountSpillCore = HashCountSpillCore(
  bucket => HashCount.inputRowBytes(bucket.length.toLong),
  HashCount.addCounts,
  (bucket, parts, parallelism) =>
    HashExchange.partitionAll(
      Vector(bucket),
      keyOrdinal = 0,
      numPartitions = parts,
      parallelism = parallelism,
    ),
)

private[scarlet] val LongHashCountSpill: HashCountSpillCore = HashCountSpillCore(
  bucket => LongHashCount.inputRowBytes(bucket.length.toLong),
  LongHashCount.addCounts,
  (bucket, parts, parallelism) =>
    HashExchange.partitionAllInt64(
      Vector(bucket),
      keyOrdinal = 0,
      numPartitions = parts,
      parallelism = parallelism,
    ),
)

private[scarlet] val StringHashCountSpill: HashCountSpillCore = HashCountSpillCore(
  bucket =>
    StringHashCount.inputRowBytes(
      bucket.length.toLong,
      StringHashCount.dictionaryEntries(bucket).toLong,
      StringHashCount.dictionaryBytes(bucket),
    ),
  StringHashCount.addCounts,
  (bucket, parts, parallelism) =>
    HashExchange.partitionAllUtf8(
      Vector(bucket),
      keyOrdinal = 0,
      numPartitions = parts,
      parallelism = parallelism,
    ),
)
