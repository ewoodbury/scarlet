package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.{
  ColumnBatch,
  HashExchange,
  WideGroup,
  WideGroupList,
  WideUngrouped,
}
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
    run(parts, Vector(key), query) { (batches, fields) =>
      val measures = ColumnSpill.classicMeasures(fields, measure, distinct, textMin)
      ColumnSpill.group(batches, fields, Vector(key) ++ key2.toVector, measures, query) {
        WideGroup.aggregate(batches, fields, key, measure, key2, distinct, textMin)
      }
    }

  def list(
      parts: Seq[Partition[?]],
      keys: Vector[Int],
      measures: Vector[Measure],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    run(parts, keys, query) { (batches, fields) =>
      ColumnSpill.group(batches, fields, keys, measures, query) {
        val ungrouped =
          if keys.isEmpty then WideUngrouped.aggregate(batches, fields, measures) else None
        ungrouped
          .orElse(WideGroup.listed(batches, fields, keys, measures))
          .getOrElse(WideGroupList.aggregate(batches, fields, keys, measures))
      }
    }

  private def run(
      parts: Seq[Partition[?]],
      keys: Vector[Int],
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
    keys.headOption match
      case None =>
        val (outFields, batch) = fold(batches, fields)
        Seq(Partition(Seq(WideColumnExchange.ColumnSlice(outFields, batch))))
      case Some(ordinal) =>
        val width = math.max(query.conf.defaultPartitions, 1)
        val par = math.max(query.conf.threadPoolSize, 1)
        if batches.exists(_.length > 0) then
          // A GROUP BY split carries null first-key rows to partition 0 so the null group
          // reaches a fold; the groupByKey-family callers keep the dropping default.
          val split = splitByKey(batches, fields, ordinal, width, par, carryNullKeys = true)
          query.mapMorsels((0 until width).toVector, par) { (_, index) =>
            val bucket = split.lift(index).getOrElse(ColumnSlices.empty(fields))
            val (outFields, batch) = fold(Seq(bucket), fields)
            Partition(Seq(WideColumnExchange.ColumnSlice(outFields, batch)))
          }
        else
          val (outFields, empty) = fold(batches, fields)
          Vector.fill(width)(Partition(Seq(WideColumnExchange.ColumnSlice(outFields, empty))))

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
