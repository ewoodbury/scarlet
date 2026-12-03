package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{
  ColumnBatch,
  HashExchange,
  WideBatch,
  WideGroup,
  WideGroupList,
}
import com.ewoodbury.scarlet.core.*

/**
 * Folds staged column batches with the existing [[WideGroup]] / [[WideGroupList]] kernels and
 * [[WideRunSpill]], matching [[WideRun]]. A keyed group splits in memory with the same
 * [[HashExchange]] bucket rule as [[WideRun]] and emits one partition per
 * [[ScarletConf.defaultShufflePartitions]] bucket. A global group stays one partition. Neither
 * path writes through the job-scoped shuffle: on a single node the batches are already local, and
 * a prior hash-exchange was extra work [[WideRun]] does not do.
 */
private[execution] object ColumnGroup:

  def classic(
      parts: Seq[Partition[_]],
      key: Int,
      measure: Int,
      key2: Option[Int],
      distinct: Option[Int],
      textMin: Option[Int],
      sum2: Option[Int],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    run(parts, Vector(key), query) { (batches, fields) =>
      val measures = WideRunSpill.classicMeasures(fields, measure, distinct, textMin, sum2)
      WideRunSpill.group(batches, fields, Vector(key) ++ key2.toVector, measures, query) {
        WideGroup.aggregate(batches, fields, key, measure, key2, distinct, textMin, sum2)
      }
    }

  def list(
      parts: Seq[Partition[_]],
      keys: Vector[Int],
      measures: Vector[Measure],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    run(parts, keys, query) { (batches, fields) =>
      WideRunSpill.group(batches, fields, keys, measures, query) {
        WideGroupList.aggregate(batches, fields, keys, measures)
      }
    }

  private def run(
      parts: Seq[Partition[_]],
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
        val width = math.max(query.conf.defaultShufflePartitions, 1)
        val par = math.max(query.conf.threadPoolSize, 1)
        if batches.exists(_.length > 0) then
          val split = splitByKey(batches, fields, ordinal, width, par)
          query.mapMorsels((0 until width).toVector, par) { (_, index) =>
            val bucket = split.lift(index).getOrElse(emptyBatch(fields))
            val (outFields, batch) = fold(Seq(bucket), fields)
            Partition(Seq(WideColumnExchange.ColumnSlice(outFields, batch)))
          }
        else
          val (outFields, empty) = fold(batches, fields)
          Vector.fill(width)(Partition(Seq(WideColumnExchange.ColumnSlice(outFields, empty))))

  private def splitByKey(
      batches: Vector[ColumnBatch],
      fields: Vector[ColumnField],
      key: Int,
      width: Int,
      par: Int,
  ): Vector[ColumnBatch] =
    fields
      .lift(key)
      .map(_.kind)
      .getOrElse(
        throw new IllegalStateException(s"wide group key $key is outside the row"),
      ) match
      case ColumnKind.Int32 => HashExchange.partitionAll(batches, key, width, par)
      case ColumnKind.Int64 => HashExchange.partitionAllInt64(batches, key, width, par)
      case ColumnKind.Utf8 => HashExchange.partitionAllUtf8(batches, key, width, par)
      case ColumnKind.Decimal(_, _) => HashExchange.partitionAllDecimal(batches, key, width, par)
      case other =>
        throw new IllegalStateException(s"wide group key $other cannot be hash-partitioned")

  private def emptyBatch(fields: Vector[ColumnField]): ColumnBatch =
    WideBatch.encode(WidePack.toColumns(Vector.empty, fields))
