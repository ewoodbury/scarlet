package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{Measure, Partition}

/**
 * Folds staged column batches with the existing [[WideGroup]] / [[WideGroupList]] kernels and
 * [[ColumnSpill]]. A keyed group splits in memory with the [[HashExchange]] bucket rule and emits
 * one partition per [[com.ewoodbury.scarlet.core.internal.EngineConfig.defaultPartitions]] bucket.
 * A global group stays one partition. Neither path writes through the job-scoped shuffle: on a
 * single node the batches are already local, and a prior hash-exchange would be extra work.
 */
private[execution] object ColumnGroup:

  def classic(
      parts: Seq[Partition[?]],
      key: Int,
      measure: Int,
      key2: Option[Int],
      distinct: Option[Int],
      textMin: Option[Int],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val keys = Vector(key) ++ key2.toVector
    def measuresOf(fields: Vector[ColumnField]) =
      ColumnSpill.classicMeasures(fields, measure, distinct, textMin)
    run(parts, keys, measuresOf, query) { (batches, fields) =>
      ColumnSpill.group(batches, fields, keys, measuresOf(fields), query) {
        WideGroup.aggregate(batches, fields, key, measure, key2, distinct, textMin)
      }
    }

  def list(
      parts: Seq[Partition[?]],
      keys: Vector[Int],
      measures: Vector[Measure],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    run(parts, keys, _ => measures, query) { (batches, fields) =>
      ColumnSpill.group(batches, fields, keys, measures, query) {
        val ungrouped =
          if keys.isEmpty then WideUngrouped.aggregate(batches, fields, measures) else None
        ungrouped
          .orElse(WideGroup.listed(batches, fields, keys, measures))
          .getOrElse(WideGroupList.aggregate(batches, fields, keys, measures))
      }
    }

  private[execution] def finishPartials(
      partials: Vector[ColumnBatch],
      outFields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val width = math.max(query.conf.defaultPartitions, 1)
    val par = math.max(query.conf.threadPoolSize, 1)
    val merge = LocalGroup.mergeOf(keys.size, measures)
    val built = LocalGroup.Partials(partials, outFields, merge)
    val split = splitByKeys(partials, outFields, merge.keys, width, par)
    query.mapMorsels((0 until width).toVector, par) { (_, index) =>
      val bucket = split.lift(index).getOrElse(ColumnSlices.empty(outFields))
      val (doneFields, batch) =
        ColumnSpill.group(Seq(bucket), outFields, merge.keys, merge.measures, query) {
          built.finish(Seq(bucket))
        }
      Partition(Seq(WideColumnExchange.ColumnSlice(doneFields, batch)))
    }

  private[execution] def exchangeDirect(
      batches: Vector[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      query: QueryContext,
  )(
      fold: (Seq[ColumnBatch], Vector[ColumnField]) => (Vector[ColumnField], ColumnBatch),
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val width = math.max(query.conf.defaultPartitions, 1)
    val par = math.max(query.conf.threadPoolSize, 1)
    val split = splitByKeys(batches, fields, keys, width, par)
    query.mapMorsels((0 until width).toVector, par) { (_, index) =>
      val bucket = split.lift(index).getOrElse(ColumnSlices.empty(fields))
      val (outFields, batch) = fold(Seq(bucket), fields)
      Partition(Seq(WideColumnExchange.ColumnSlice(outFields, batch)))
    }

  private def run(
      parts: Seq[Partition[?]],
      keys: Vector[Int],
      measures: Vector[ColumnField] => Vector[Measure],
      query: QueryContext,
  )(
      fold: (Seq[ColumnBatch], Vector[ColumnField]) => (Vector[ColumnField], ColumnBatch),
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val slices = parts.iterator.flatMap(WideColumnExchange.slicesOf).toVector
    val fields = slices.headOption
      .map(_.fields)
      .filter(_.nonEmpty)
      .getOrElse(
        throw new IllegalStateException("wide group child has no schema"),
      )
    val batches = slices.map(_.batch)
    if keys.isEmpty then
      val (outFields, batch) = fold(batches, fields)
      Seq(Partition(Seq(WideColumnExchange.ColumnSlice(outFields, batch))))
    else
      val width = math.max(query.conf.defaultPartitions, 1)
      val par = math.max(query.conf.threadPoolSize, 1)
      def exchange(input: Vector[ColumnBatch], inFields: Vector[ColumnField], by: Vector[Int])(
          finish: Seq[ColumnBatch] => (Vector[ColumnField], ColumnBatch),
      ) =
        val split = splitByKeys(input, inFields, by, width, par)
        query.mapMorsels((0 until width).toVector, par) { (_, index) =>
          val bucket = split.lift(index).getOrElse(ColumnSlices.empty(inFields))
          val (outFields, batch) = finish(Seq(bucket))
          Partition(Seq(WideColumnExchange.ColumnSlice(outFields, batch)))
        }
      if batches.exists(_.length > 0) then
        ClusteredGroup.rows(batches, keys, query)(fold(_, fields)).getOrElse {
          LocalGroup.partials(batches, fields, keys, measures(fields), query)(fold) match
            case Some(partials) =>
              val merge = partials.merge
              exchange(partials.batches, partials.fields, merge.keys) { bucket =>
                ColumnSpill.group(bucket, partials.fields, merge.keys, merge.measures, query) {
                  partials.finish(bucket)
                }
              }
            case None => exchange(batches, fields, keys)(fold(_, fields))
        }
      else
        val (outFields, empty) = fold(batches, fields)
        Vector.fill(width)(Partition(Seq(WideColumnExchange.ColumnSlice(outFields, empty))))

  /**
   * Rows split on the first key with its typed kernel. Several keys whose first one is too skewed
   * to fill the buckets split on a hash of all of them instead.
   */
  private def splitByKeys(
      batches: Vector[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      width: Int,
      par: Int,
  ): Vector[ColumnBatch] =
    val kinds = keys.flatMap(at => fields.lift(at).map(_.kind))
    val first = keys.headOption.getOrElse(
      throw new IllegalStateException("a keyed group has no key"),
    )
    val hashable = kinds.size == keys.size && kinds.forall(KeyHash.supports)
    if keys.size > 1 && hashable && !LocalGroup.spreads(batches, first, width) then
      // A GROUP BY split carries null first-key rows to partition 0 so the null group
      // reaches a fold; the groupByKey-family callers keep the dropping default.
      HashExchange.partitionAllKeys(batches, keys, width, par, carryNullKeys = true)
    else splitByKey(batches, fields, first, width, par, carryNullKeys = true)

  /** One slot per bucket, filling a missing split with `empty`. */
  private[execution] def padded(
      split: Vector[ColumnBatch],
      width: Int,
      empty: ColumnBatch,
  ): Vector[ColumnBatch] =
    (0 until width).map(index => split.lift(index).getOrElse(empty)).toVector

  private[execution] def splitByKey(
      batches: Vector[ColumnBatch],
      fields: Vector[ColumnField],
      key: Int,
      width: Int,
      par: Int,
      carryNullKeys: Boolean = false,
  ): Vector[ColumnBatch] =
    // With `carryNullKeys`, null first-key rows land in partition 0 for every key kind, so the
    // null group reaches a fold instead of being dropped by the split.
    fields
      .lift(key)
      .map(_.kind)
      .getOrElse(
        throw new IllegalStateException(s"wide group key $key is outside the row"),
      ) match
      case ColumnKind.Int32 =>
        HashExchange.partitionAll(batches, key, width, par, carryNullKeys = carryNullKeys)
      case ColumnKind.Int64 =>
        HashExchange.partitionAllInt64(batches, key, width, par, carryNullKeys = carryNullKeys)
      case ColumnKind.Utf8 =>
        HashExchange.partitionAllUtf8(batches, key, width, par, carryNullKeys = carryNullKeys)
      case ColumnKind.Decimal(_, _) =>
        HashExchange.partitionAllDecimal(batches, key, width, par, carryNullKeys = carryNullKeys)
      case ColumnKind.Date =>
        HashExchange.partitionAllDate(batches, key, width, par, carryNullKeys = carryNullKeys)
      case ColumnKind.Timestamp =>
        HashExchange.partitionAllTimestamp(batches, key, width, par, carryNullKeys = carryNullKeys)
      case ColumnKind.Time =>
        HashExchange.partitionAllTime(batches, key, width, par, carryNullKeys = carryNullKeys)
      case ColumnKind.Binary =>
        HashExchange.partitionAllBinary(batches, key, width, par, carryNullKeys = carryNullKeys)
      case ColumnKind.Uuid =>
        HashExchange.partitionAllUuid(batches, key, width, par, carryNullKeys = carryNullKeys)
      case other =>
        throw new IllegalStateException(s"wide group key $other cannot be hash-partitioned")
