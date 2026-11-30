package com.ewoodbury.scarlet.execution

import com.typesafe.scalalogging.StrictLogging

import com.ewoodbury.scarlet.core.{Partition, ShuffleId, StageId}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.runtime.api.{Partitioner, ShuffleService}

/**
 * Handler for managing shuffle operations.
 */
final class ShuffleHandler(query: QueryContext) extends StrictLogging:

  def this(shuffle: ShuffleService, partitioner: Partitioner) =
    this(QueryContext.fromComponents(shuffle, ScarletRuntime.get.scheduler, partitioner))

  private val shuffle = query.shuffle
  private val partitioner = query.partitioner

  /**
   * Handles shuffle output with improved type safety. The cast is necessary as the results from
   * `executeStage` are untyped, but we centralize it here with clear documentation.
   */
  @SuppressWarnings(
    Array("org.wartremover.warts.MutableDataStructures", "org.wartremover.warts.AsInstanceOf"),
  )
  def handleShuffleOutput(
      stageInfo: StageBuilder.StageInfo,
      results: Seq[Partition[_]],
  ): ShuffleId =
    handleKeyedOutput(stageInfo, results, query.conf.defaultShufflePartitions)

  /**
   * Writes key-value results to the shuffle service, hash-partitioned by key into `numPartitions`
   * partitions. Used when downstream stages assume key partitioning.
   */
  @SuppressWarnings(
    Array("org.wartremover.warts.MutableDataStructures", "org.wartremover.warts.AsInstanceOf"),
  )
  def handleKeyedOutput(
      stageInfo: StageBuilder.StageInfo,
      results: Seq[Partition[_]],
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
      results: Seq[Partition[_]],
      numPartitions: Int,
      reduceFunc: (Any, Any) => Any,
  ): ShuffleId = {
    val keyed = results.asInstanceOf[Seq[Partition[(Any, Any)]]]
    val combined =
      keyed.map(partition => Stage.reduceByKeyLocal[Any, Any](reduceFunc).execute(partition))
    writeKeyed(stageInfo, combined, numPartitions)
  }

  /**
   * Writes column batches hash-partitioned by the group key columns, dropping a null key. Uses the
   * job-scoped [[ShuffleService]] already owned by this query.
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  def handleWideGroupOutput(
      stageInfo: StageBuilder.StageInfo,
      results: Seq[Partition[_]],
      op: WideColumnGroupOp,
  ): ShuffleId =
    WideColumnExchange.write(
      shuffle,
      results,
      op.keys,
      op.fields,
      op.meta.numPartitions,
    )

  /**
   * Writes column batches hash-partitioned by this side's join key, dropping a null key. Uses the
   * job-scoped [[ShuffleService]] already owned by this query.
   */
  def handleWideJoinOutput(
      stageInfo: StageBuilder.StageInfo,
      results: Seq[Partition[_]],
      op: WideColumnJoinOp,
      stageGraph: StageBuilder.StageGraph,
  ): ShuffleId =
    val (key, fields) = joinSide(stageInfo, op, stageGraph)
    WideColumnExchange.write(
      shuffle,
      results,
      Vector(key),
      fields,
      op.meta.numPartitions,
    )

  private def joinSide(
      writer: StageBuilder.StageInfo,
      op: WideColumnJoinOp,
      stageGraph: StageBuilder.StageGraph,
  ): (Int, Vector[com.ewoodbury.scarlet.core.ColumnField]) =
    val side = stageGraph.stages.values.iterator
      .flatMap(_.inputSources)
      .collectFirst {
        case StageBuilder.ShuffleInput(stageId, Some(tagged), _) if stageId == writer.id =>
          tagged
      }
    side match
      case Some(StageBuilder.Side.Left) => (op.leftKey, op.leftFields)
      case Some(StageBuilder.Side.Right) => (op.rightKey, op.rightFields)
      case other =>
        throw new IllegalStateException(
          s"wide join write for stage ${writer.id.toInt} has no left/right side (found: $other)",
        )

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
      results: Seq[Partition[_]],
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
      results: Seq[Partition[_]],
      numPartitions: Int,
      sortBy: SortByWideOp[A, S],
  ): ShuffleId = {
    val ordering: Ordering[S] = sortBy.meta.ordering
    val expectedN = numPartitions
    given Ordering[S] = ordering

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

  // --- Sampling utilities for sortBy ---
  private def takeKeySample[S](keys: Seq[S]): Seq[S] = {
    val perPart = query.conf.sortSamplePerPartition
    val maxSample = query.conf.sortMaxSample
    if (keys.isEmpty) Seq.empty
    else {
      val step = math.max(1, keys.size / math.max(1, query.conf.defaultShufflePartitions))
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
      results: Seq[Partition[_]],
      targetNumPartitions: Int,
  ): ShuffleId = {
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
      results: Seq[Partition[_]],
      numPartitions: Int,
  ): ShuffleId = {
    val keyed = results.map { partition =>
      val unique = Stage.distinct[Any].execute(partition.asInstanceOf[Partition[Any]])
      val pairs = unique.data.iterator.map(element => (element, ())).toList
      Partition(pairs)
    }
    val shuffleData = shuffle.partitionByKey[Any, Unit](
      data = keyed,
      numPartitions = numPartitions,
      partitioner = partitioner,
    )
    val actualShuffleId = shuffle.write[Any, Unit](shuffleData)
    logger.debug(
      s"Stored distinct shuffle data for stage ${stageInfo.id.toInt} with shuffle ID ${actualShuffleId.toInt}",
    )
    actualShuffleId
  }
