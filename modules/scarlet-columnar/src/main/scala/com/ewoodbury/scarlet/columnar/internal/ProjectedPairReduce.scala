package com.ewoodbury.scarlet.columnar.internal

/**
 * `reduceByKey` over an int-pair [[IntPairProject]].
 *
 * The project's input morsels are already filtered. Each row is handed to the same adapter the
 * interpreter uses, including a null key and a null value. A present projected key and value are
 * inserted into the [[HashReduce]] table. A null projected key is dropped. A null projected value
 * stays a null group until another value arrives. The pair batch is never published, and
 * [[HashReduce.byKey]] does not see it. The function is not inspected.
 *
 * Partials are one reduce per morsel, merged per input batch, then exchanged like [[HashReduce]].
 * Spill stays on the post-exchange bucket.
 */
private[scarlet] object ProjectedPairReduce:

  def reduce(
      batches: Vector[ColumnBatch],
      mapper: IntPairProject.IntPairMap,
      numPartitions: Int,
      parallelism: Int,
      batchSize: Int,
      op: HashReduce.IntBinOp,
  ): Vector[ColumnBatch] =
    ProjectedReduceSupport.reduce(
      batches,
      batchSize,
      parallelism,
      numPartitions,
      ColumnBatches.emptyIntPairs,
      morsel => partial(morsel, mapper, op),
      batch => HashReduce.int32(batch, keyOrdinal = 0, valueOrdinal = 1, op),
      (combined, parts, parallel, size) =>
        HashReduce.reduceExchanged(combined, parts, parallel, size, op),
    )

  private def partial(
      morsel: Morsel,
      mapper: IntPairProject.IntPairMap,
      op: HashReduce.IntBinOp,
  ): ColumnBatch =
    HashReduce.partialPairs(morsel.length, op) { sink =>
      IntPairProject.visitPairs(morsel.batch, morsel.start, morsel.length, mapper, sink)
      ColumnMetrics.fused()
    }
