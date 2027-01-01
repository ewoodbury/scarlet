package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{Partition, SortKey, WindowCall, WindowFn, WindowFrame}

/**
 * Ranking window of already-encoded column batches, then one partition.
 *
 * With partition keys and enough rows, rows are hash-partitioned on the partition keys (equal
 * keys, including nulls, stay together) and each bucket is ranked on a worker. A final stable sort
 * by the partition keys and window keys restores the driver order: ties on every sort key can only
 * occur inside one bucket, where the bucket ranking already kept input order. Without partition
 * keys, on small input, or on a key kind with no hash partition, the whole input ranks on the
 * driver. Rows that do not fit in memory go through [[WindowSpill]] when spilling is on.
 */
private[execution] object ColumnWindow:

  /** Below this many rows the exchange costs more than the parallel ranking saves. */
  private val minParallelRows = 1024

  def rank(
      parts: Seq[Partition[?]],
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      frame: WindowFrame,
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val fields = ColumnSlices.fields(parts, "wide window has no schema")
    val batches = ColumnSlices.batchesOrEmpty(parts, fields)
    val total = batches.map(_.length).sum
    val outWidth = fields.size + calls.size
    // Bucket copies, ranked outputs, and the final sort are live together; reserve the
    // working set once, before any of them is built.
    val estimate = 2L * WideOrderSpill.retainedBytes(total, outWidth)
    val out = fields ++ calls.map(call => WindowFn.fieldOf(call, fields))
    SpilledRows.orSpill(estimate, query) {
      val batch = partitioned(batches, partitions, keys, calls, frame).getOrElse(
        WideWindow.rank(batches, partitions, keys, calls, frame),
      )
      ColumnSlices.one(out, batch)
    } {
      val rows = WindowSpill.rank(batches.toVector, partitions, keys, calls, frame, query)
      Seq(Partition(rows.map(WideColumnExchange.ColumnSlice(out, _))))
    }

  /**
   * [[rank]] over the rows of a scan that did not fit, which come in order. The steps of `after`
   * run on each batch of the result, so that rows they drop are never held.
   */
  def overSorted(
      rows: StreamedSort.Sorted,
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      frame: WindowFrame,
      after: Vector[Executor.Piece],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val out = rows.fields ++ calls.map(call => WindowFn.fieldOf(call, rows.fields))
    val fields = ExecutorBounded.emptyOf(out, after).fields
    val made =
      WindowSpill.overSorted(rows.schema, rows.each, partitions, keys, calls, frame, query) {
        batch => ExecutorBounded.applied(WideColumnExchange.ColumnSlice(out, batch), after).batch
      }
    Seq(Partition(made.map(WideColumnExchange.ColumnSlice(fields, _))))

  /** Rank hash-partitioned buckets in parallel, then restore driver order. `None` keeps driver. */
  private def partitioned(
      batches: Seq[ColumnBatch],
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      frame: WindowFrame,
  ): Option[ColumnBatch] =
    val workers = PhysicalPlanner.parallelism
    if (
        partitions.isEmpty || workers <= 1 ||
        batches.foldLeft(0)(_ + _.length) < minParallelRows
      )
    then None
    else
      buckets(batches.toVector, partitions, workers).flatMap { live =>
        val ranked = MorselScheduler.map(live, workers) { (_, bucket) =>
          WideWindow.rank(bucket, partitions, keys, calls, frame)
        }
        Some(
          WideOrder.sort(ranked, partitions.map(SortKey(_, descending = false)) ++ keys, workers),
        )
      }

  /**
   * Split `batches` on each partition key in turn, equal keys staying together, until the bucket
   * count reaches `workers * 4` or the keys run out. Buckets with no rows are dropped.
   */
  private def buckets(
      batches: Vector[ColumnBatch],
      partitions: Vector[Int],
      workers: Int,
  ): Option[Vector[Vector[ColumnBatch]]] =
    def splitAll(
        current: Vector[Vector[ColumnBatch]],
        remaining: Vector[Int],
    ): Option[Vector[Vector[ColumnBatch]]] =
      if (remaining.isEmpty || current.size >= workers * 4) then Some(current)
      else
        val next = current.flatMap(bucket => split(bucket, remaining.headOption.get, workers))
        if (next.isEmpty) then None else splitAll(next, remaining.drop(1))
    splitAll(Vector(batches), partitions).map(_.filter(_.exists(_.length > 0))).filter(_.nonEmpty)

  /** One hash split of one bucket; `None` when the key kind has no hash partition. */
  private def split(
      bucket: Vector[ColumnBatch],
      ordinal: Int,
      workers: Int,
  ): Option[Vector[ColumnBatch]] =
    bucket.headOption.flatMap { head =>
      head.columns.lift(ordinal).map(_.logicalType) match
        case Some(LogicalType.Int32) =>
          Some(HashExchange.partitionAll(bucket, ordinal, workers, workers, carryNullKeys = true))
        case Some(LogicalType.Int64) =>
          Some(
            HashExchange.partitionAllInt64(bucket, ordinal, workers, workers, carryNullKeys = true),
          )
        case Some(LogicalType.Date) =>
          Some(
            HashExchange.partitionAllDate(bucket, ordinal, workers, workers, carryNullKeys = true),
          )
        case Some(LogicalType.Timestamp) =>
          Some(
            HashExchange.partitionAllTimestamp(
              bucket,
              ordinal,
              workers,
              workers,
              carryNullKeys = true,
            ),
          )
        case Some(LogicalType.Time) =>
          Some(
            HashExchange.partitionAllTime(bucket, ordinal, workers, workers, carryNullKeys = true),
          )
        case Some(LogicalType.Binary) =>
          Some(
            HashExchange.partitionAllBinary(
              bucket,
              ordinal,
              workers,
              workers,
              carryNullKeys = true,
            ),
          )
        case Some(LogicalType.Uuid) =>
          Some(
            HashExchange.partitionAllUuid(bucket, ordinal, workers, workers, carryNullKeys = true),
          )
        case Some(LogicalType.Decimal(_, _)) =>
          Some(
            HashExchange.partitionAllDecimal(
              bucket,
              ordinal,
              workers,
              workers,
              carryNullKeys = true,
            ),
          )
        case Some(LogicalType.Utf8Dict) =>
          Some(
            HashExchange.partitionAllUtf8(bucket, ordinal, workers, workers, carryNullKeys = true),
          )
        case _ => None
    }
