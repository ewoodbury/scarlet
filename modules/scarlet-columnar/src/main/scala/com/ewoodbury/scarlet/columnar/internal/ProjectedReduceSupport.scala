package com.ewoodbury.scarlet.columnar.internal

/**
 * The skeleton shared by the `Projected*` / `Mapped*` reduce kernels: validate the shape, return
 * empty partitions for empty input, take one partial per morsel, merge the partials per input
 * batch, then exchange. The caller supplies the per-morsel partial, the per-batch merge, the
 * exchange, and (for the long kernels) the oversized-buffer release that runs on every exit.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object ProjectedReduceSupport:

  def requirePositive(numPartitions: Int, parallelism: Int, batchSize: Int): Unit =
    require(numPartitions > 0, s"numPartitions must be positive, got $numPartitions")
    require(parallelism > 0, s"parallelism must be positive, got $parallelism")
    require(batchSize > 0, s"batch size must be positive, got $batchSize")

  def reduce(
      batches: Vector[ColumnBatch],
      batchSize: Int,
      parallelism: Int,
      numPartitions: Int,
      empty: ColumnBatch,
      partial: Morsel => ColumnBatch,
      combine: ColumnBatch => ColumnBatch,
      exchange: (Vector[ColumnBatch], Int, Int, Int) => Vector[ColumnBatch],
      release: () => Unit = () => (),
  ): Vector[ColumnBatch] =
    requirePositive(numPartitions, parallelism, batchSize)
    if batches.isEmpty then Vector.fill(numPartitions)(empty)
    else
      try
        val groups = batches.map(batch => Morsels.of(batch, batchSize))
        val partials = MorselScheduler.map(groups.flatten, parallelism) { (_, morsel) =>
          partial(morsel)
        }
        val combined =
          PartialCombine.mergeMorsels(groups.map(_.length), partials, parallelism, combine)
        exchange(combined, numPartitions, parallelism, batchSize)
      finally release()

  /** The caller-row budget below which a combine runs on the calling thread. */
  val CallerRows = 8192

  def shortEnough(batches: Vector[ColumnBatch]): Boolean =
    var total = 0
    val rows = batches.iterator
    var fits = true
    while (fits && rows.hasNext) {
      total += rows.next().length
      if (total > CallerRows) then fits = false
    }
    fits

  /** Partition each batch on the caller, then gather the pieces per partition in order. */
  def partitionHere(
      batches: Vector[ColumnBatch],
      numPartitions: Int,
  )(partition: (ColumnBatch, Int) => Vector[ColumnBatch]): Vector[ColumnBatch] =
    val scattered = batches.map { batch =>
      ColumnMetrics.visit()
      partition(batch, numPartitions)
    }
    Vector.tabulate(numPartitions) { part =>
      val pieces = scattered.map { one =>
        one.lift(part).getOrElse {
          throw new IllegalArgumentException(s"missing partition $part")
        }
      }
      ColumnBatches.concat(pieces)
    }

  /** Combine each bucket on the caller. */
  def combineHere(buckets: Vector[ColumnBatch])(
      combine: ColumnBatch => ColumnBatch,
  ): Vector[ColumnBatch] =
    buckets.map { bucket =>
      ColumnMetrics.visit()
      combine(bucket)
    }
