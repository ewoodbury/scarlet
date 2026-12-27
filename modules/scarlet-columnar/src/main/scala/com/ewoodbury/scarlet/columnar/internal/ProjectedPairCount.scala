package com.ewoodbury.scarlet.columnar.internal
import com.ewoodbury.scarlet.core.internal.EngineConfig

/**
 * `countByKey` over an int-pair [[IntPairProject]].
 *
 * The project's input morsels are already filtered. Each row is handed to the same adapter the
 * interpreter uses, including a null key and a null value. Only a present projected key is
 * inserted. The value cell is checked and dropped, so the pair batch is never published and
 * [[HashCount.byKey]] does not see it. The function is not inspected.
 *
 * Partials are one count per morsel, merged per input batch, then exchanged like [[HashCount]].
 * Spill stays on the post-exchange bucket. A morsel whose row estimate does not fit throws
 * [[ClosedKernelRefusal]] before its table exists. With spill off, the whole input is charged the
 * same way [[HashCount.byKey]] charges it.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object ProjectedPairCount:

  def count(
      batches: Vector[ColumnBatch],
      mapper: IntPairProject.IntPairMap,
      numPartitions: Int,
      parallelism: Int,
      batchSize: Int,
  ): Vector[ColumnBatch] =
    ProjectedReduceSupport.requirePositive(numPartitions, parallelism, batchSize)
    try
      if (batches.isEmpty) then Vector.fill(numPartitions)(ColumnBatches.emptyIntPairs)
      else
        batches.foreach(HashCount.requireKey)
        val rows = batches.iterator.map(_.length.toLong).sum
        if (HashCount.refuseBeforeCombine) then HashCount.refuse(rows)
        val groups = batches.map(batch => Morsels.of(batch, batchSize))
        val partials = MorselScheduler.map(groups.flatten, parallelism) { (_, morsel) =>
          partial(morsel, mapper)
        }
        val sizes = groups.map(_.length)
        val combined =
          if (ProjectedReduceSupport.shortEnough(partials)) then
            PartialCombine.mergeOnCaller(sizes, partials, HashCount.addCounts)
          else PartialCombine.mergeMorsels(sizes, partials, parallelism, HashCount.addCounts)
        finish(combined, numPartitions, parallelism, batchSize)
    finally HashCount.releaseWorkers()

  private def partial(morsel: Morsel, mapper: IntPairProject.IntPairMap): ColumnBatch =
    HashCount.partialKeys(morsel.length) { add =>
      IntPairProject.visitKeys(morsel.batch, morsel.start, morsel.length, mapper, add)
      ColumnMetrics.fused()
    }

  private def finish(
      combined: Vector[ColumnBatch],
      numPartitions: Int,
      parallelism: Int,
      batchSize: Int,
  ): Vector[ColumnBatch] =
    if (combined.isEmpty) then Vector.fill(numPartitions)(ColumnBatches.emptyIntPairs)
    else
      val onCaller = ProjectedReduceSupport.shortEnough(combined)
      val buckets =
        if (onCaller) then
          ProjectedReduceSupport.partitionHere(combined, numPartitions)((batch, parts) =>
            HashExchange.partitionInt32(batch, keyOrdinal = 0, parts),
          )
        else HashExchange.partitionAll(combined, keyOrdinal = 0, numPartitions, parallelism)
      val conf = EngineConfig.get
      if (buckets.exists(bucket => HashCountSpill.exceeds(bucket, conf))) then
        buckets.map(bucket => HashCountSpill.finish(bucket, parallelism, batchSize, conf))
      else if (onCaller) then ProjectedReduceSupport.combineHere(buckets)(HashCount.addCounts)
      else MorselScheduler.map(buckets, parallelism)((_, bucket) => HashCount.addCounts(bucket))
