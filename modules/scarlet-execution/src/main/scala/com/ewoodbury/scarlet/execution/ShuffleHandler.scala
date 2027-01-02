package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.internal.{Partition, ShuffleId, StageId}
import com.ewoodbury.scarlet.runtime.api.{Partitioner, ShuffleService}
import com.ewoodbury.scarlet.runtime.{ScarletLogger, ScarletRuntime}

/**
 * Handler for managing shuffle operations.
 */
private[scarlet] final class ShuffleHandler(query: QueryContext):

  private val logger = ScarletLogger.named("com.ewoodbury.scarlet.execution.ShuffleHandler")

  def this(shuffle: ShuffleService, partitioner: Partitioner) =
    this(QueryContext.fromComponents(shuffle, ScarletRuntime.get.scheduler, partitioner))

  private val shuffle = query.shuffle
  private val partitioner = query.partitioner

  /** Bytes accounted for one copied shuffle record: a two-slot `(key, value)` tuple plus slack. */
  private val shuffleRecordBytes: Long = 32L

  /** Estimate for `copies` live copies of `records` shuffle records. */
  private def copyBytes(records: Int, copies: Int): Long =
    records.toLong * shuffleRecordBytes * copies.toLong

  private def recordCount(results: Seq[Partition[?]]): Int =
    results.foldLeft(0)(_ + _.data.size)

  /**
   * Handles shuffle output with improved type safety. The cast is necessary as the results from
   * `executeStage` are untyped, but we centralize it here with clear documentation.
   */
  @SuppressWarnings(
    Array("org.wartremover.warts.MutableDataStructures", "org.wartremover.warts.AsInstanceOf"),
  )
  def handleShuffleOutput(
      stageInfo: StageBuilder.StageInfo,
      results: Seq[Partition[?]],
  ): ShuffleId =
    handleKeyedOutput(stageInfo, results, query.conf.defaultPartitions)

  /**
   * Writes key-value results to the shuffle service, hash-partitioned by key into `numPartitions`
   * partitions. Used when downstream stages assume key partitioning.
   */
  @SuppressWarnings(
    Array("org.wartremover.warts.MutableDataStructures", "org.wartremover.warts.AsInstanceOf"),
  )
  def handleKeyedOutput(
      stageInfo: StageBuilder.StageInfo,
      results: Seq[Partition[?]],
      numPartitions: Int,
  ): ShuffleId =
    writeKeyed(stageInfo, results.asInstanceOf[Seq[Partition[(Any, Any)]]], numPartitions)

  /**
   * Map-side combine for reduceByKey: locally reduce each mapper partition, then hash-partition
   * the partials. Does not mutate `results` (a diamond parent may still be read as StageOutput).
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.MutableDataStructures",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Any",
    ),
  )
  def handleCombinedKeyedOutput(
      stageInfo: StageBuilder.StageInfo,
      results: Seq[Partition[?]],
      numPartitions: Int,
      reduceFunc: (Any, Any) => Any,
  ): ShuffleId = {
    val keyed = results.asInstanceOf[Seq[Partition[(Any, Any)]]]
    val combined =
      keyed.map(partition => Stage.reduceByKeyLocal[Any, Any](reduceFunc).execute(partition))
    writeKeyed(stageInfo, combined, numPartitions)
  }

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.MutableDataStructures",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Any",
    ),
  )
  private def writeKeyed(
      stageInfo: StageBuilder.StageInfo,
      keyedResults: Seq[Partition[(Any, Any)]],
      numPartitions: Int,
  ): ShuffleId = {
    val shuffleData = shuffle.partitionByKey[Any, Any](
      data = keyedResults,
      numPartitions = numPartitions,
      partitioner = partitioner,
    )
    val actualShuffleId = shuffle.write[Any, Any](shuffleData)
    logger.debug(
      s"Stored shuffle data for stage ${stageInfo.id.toInt} with shuffle ID ${actualShuffleId.toInt}",
    )
    actualShuffleId
  }

  /**
   * Handles shuffle output for sortBy operations by mapping each data element of type T to a
   * key-value pair of type (T, Unit).
   */
  @SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
  def handleSortByRangePartitionedOutput(
      stageInfo: StageBuilder.StageInfo,
      results: Seq[Partition[?]],
      stageGraph: StageBuilder.StageGraph,
      dependentSortByStageId: StageId,
  ): ShuffleId =
    stageGraph.stages(dependentSortByStageId).wideOp match {
      case Some(op @ SortByWideOp(meta)) =>
        handleSortByRangePartitionedOutputTyped(
          stageInfo,
          results,
          meta.numPartitions,
          op,
        )
      case _ =>
        throw new IllegalStateException(
          s"Stage ${dependentSortByStageId.toInt} is not a sortBy stage",
        )
    }

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.SeqApply",
      "org.wartremover.warts.MutableDataStructures",
    ),
  )
  // Named erasure boundary: results travel as Partition[_]; the sortBy wide op describes their
  // record type (A) and sort key type (S), so the casts below recover exactly those types.
  private def handleSortByRangePartitionedOutputTyped[A, S](
      stageInfo: StageBuilder.StageInfo,
      results: Seq[Partition[?]],
      numPartitions: Int,
      sortBy: SortByWideOp[A, S],
  ): ShuffleId = {
    val ordering: Ordering[S] = sortBy.meta.ordering
    val expectedN = numPartitions
    given Ordering[S] = ordering

    // The copies below (elements, keys, and the per-partition key/value pairs) are held
    // until the write finishes, so the reservation covers the whole tail.
    query.memory.withReservation(copyBytes(recordCount(results), 3)) {
      val elements: Seq[A] = results.flatMap(partition => partition.data.asInstanceOf[Iterable[A]])
      val keys: Seq[S] = elements.map(sortBy.meta.keyFunc)

      val sample = takeKeySample(keys)
      val cutPoints = computeCutPoints(sample, expectedN)

      // Range partitioner using binary search over cut points
      val rangePartitioner = new Partitioner {
        def partition(key: Any, numPartitions: Int): Int = {
          if (numPartitions <= 1 || cutPoints.isEmpty) return 0

          // The key should be of type S, but Any is required by Partitioner interface
          val k = key.asInstanceOf[S]

          @annotation.tailrec
          def binarySearch(lo: Int, hi: Int, ans: Int): Int = {
            if (lo > hi) ans
            else {
              val mid = (lo + hi) >>> 1
              val cmp = ordering.compare(k, cutPoints(mid))
              if (cmp <= 0) binarySearch(lo, mid - 1, mid)
              else binarySearch(mid + 1, hi, ans)
            }
          }

          val result = binarySearch(0, cutPoints.length - 1, cutPoints.length)
          math.min(result, numPartitions - 1)
        }
      }

      // Form (key, value) pairs per input partition
      val kvPartitions: Seq[Partition[(S, A)]] =
        results.asInstanceOf[Seq[Partition[A]]].map { partition =>
          val it = partition.data.iterator
          val buf = scala.collection.mutable.ArrayBuffer.empty[(S, A)]
          while (it.hasNext) {
            val a = it.next()
            buf += ((sortBy.meta.keyFunc(a), a))
          }
          Partition(buf.toSeq)
        }

      val shuffleData: ShuffleService.ShuffleData[S, A] =
        shuffle.partitionByKey[S, A](kvPartitions, expectedN, rangePartitioner)

      val actualShuffleId = shuffle.write[S, A](shuffleData)
      logger.debug(
        s"Stored range-partitioned sortBy shuffle data for stage ${stageInfo.id.toInt} with shuffle ID ${actualShuffleId.toInt} across ${expectedN} partitions",
      )
      actualShuffleId
    }
  }

  // --- Sampling utilities for sortBy ---
  private def takeKeySample[S](keys: Seq[S]): Seq[S] = {
    val perPart = query.conf.sortSamplePerPartition
    val maxSample = query.conf.sortMaxSample
    if (keys.isEmpty) Seq.empty
    else {
      val step = math.max(1, keys.size / math.max(1, query.conf.defaultPartitions))
      val raw = keys.grouped(step).flatMap(_.take(perPart)).toSeq
      if (raw.size <= maxSample) raw else raw.take(maxSample)
    }
  }

  @SuppressWarnings(Array("org.wartremover.warts.SeqApply"))
  private def computeCutPoints[S](sample: Seq[S], numPartitions: Int)(using
      ord: Ordering[S],
  ): Vector[S] = {
    if (numPartitions <= 1 || sample.isEmpty) Vector.empty[S]
    else {
      val sorted = sample.sorted
      val P = numPartitions
      val cutCount = math.max(0, P - 1)
      val step = sorted.size.toDouble / P
      (1 to cutCount).map { i =>
        val idx = math.min(sorted.size - 1, math.max(0, math.ceil(i * step).toInt - 1))
        sorted(idx) // idx is clamped to the sample bounds
      }.toVector
    }
  }

  /**
   * Repartition and coalesce. The element is the partition key and `()` is the value, so rows
   * spread by `element.hashCode`, not by a constant and not round-robin.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.MutableDataStructures",
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
    ),
  )
  def handleRepartitionOrCoalesceOutput(
      stageInfo: StageBuilder.StageInfo,
      results: Seq[Partition[?]],
      targetNumPartitions: Int,
  ): ShuffleId =
    // `allData` and the `(element, ())` pairs are both held until the write finishes.
    query.memory.withReservation(copyBytes(recordCount(results), 2)) {
      val allData: Seq[Any] = results.flatMap(_.data)
      val keyedData: Seq[(Any, Unit)] = allData.map(element => (element, ()))
      val shuffleData = shuffle.partitionByKey[Any, Unit](
        data = Seq(Partition(keyedData)),
        numPartitions = targetNumPartitions,
        partitioner = partitioner,
      )
      val actualShuffleId = shuffle.write[Any, Unit](shuffleData)
      logger.debug(
        s"Stored repartition/coalesce shuffle data for stage ${stageInfo.id.toInt} with shuffle ID ${actualShuffleId.toInt}",
      )
      actualShuffleId
    }

  /**
   * Distinct. Each mapper partition is deduped locally, then the survivors are hash-partitioned by
   * the element. The original partitions are not mutated. A null element is a key and hashes to
   * partition 0.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.MutableDataStructures",
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  def handleDistinctOutput(
      stageInfo: StageBuilder.StageInfo,
      results: Seq[Partition[?]],
      numPartitions: Int,
  ): ShuffleId =
    // The per-partition pair lists are held until the write finishes. The input count
    // bounds the deduped pair count from above, so the estimate covers both copies.
    query.memory.withReservation(copyBytes(recordCount(results), 2)) {
      val keyed = results.map { partition =>
        val unique = Stage.distinct[Any].execute(partition.asInstanceOf[Partition[Any]])
        val pairs = unique.data.iterator.map(element => (element, ())).toList
        Partition(pairs)
      }
      val distinctPartitioner = new Partitioner {
        def partition(key: Any, numPartitions: Int): Int =
          partitioner.partition(Stage.distinctKey(key), numPartitions)
      }
      val shuffleData = shuffle.partitionByKey[Any, Unit](
        data = keyed,
        numPartitions = numPartitions,
        partitioner = distinctPartitioner,
      )
      val actualShuffleId = shuffle.write[Any, Unit](shuffleData)
      logger.debug(
        s"Stored distinct shuffle data for stage ${stageInfo.id.toInt} with shuffle ID ${actualShuffleId.toInt}",
      )
      actualShuffleId
    }
