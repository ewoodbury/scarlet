package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{ColumnBatch, WideBatch, WideGroup, WideGroupList}
import com.ewoodbury.scarlet.core.*

/**
 * Hash-exchanges column batches through the job-scoped shuffle, then folds each bucket with the
 * existing [[WideGroup]] / [[WideGroupList]] kernels and [[WideRunSpill]]. A keyed group emits one
 * partition per [[ScarletConf.defaultShufflePartitions]] bucket, matching [[WideRun]]. A global
 * group stays one partition.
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
    val width =
      if keys.isEmpty then 1 else math.max(query.conf.defaultShufflePartitions, 1)
    val par = math.max(query.conf.threadPoolSize, 1)
    val id =
      WideColumnExchange.writeHashed(query.shuffle, parts, keys.headOption, fields, width, par)
    val buckets = WideColumnExchange.readHashed(query.shuffle, id, width)
    if slices.exists(_.batch.length > 0) then
      query.mapMorsels((0 until width).toVector, par) { (_, index) =>
        val bucket = buckets.lift(index).getOrElse(Seq.empty[WideColumnExchange.ColumnSlice])
        val batches =
          if bucket.isEmpty then Seq(emptyBatch(fields))
          else bucket.map(_.batch)
        val (outFields, batch) = fold(batches, fields)
        Partition(Seq(WideColumnExchange.ColumnSlice(outFields, batch)))
      }
    else
      val (outFields, empty) = fold(slices.map(_.batch), fields)
      Vector.fill(width)(Partition(Seq(WideColumnExchange.ColumnSlice(outFields, empty))))

  private def emptyBatch(fields: Vector[ColumnField]): ColumnBatch =
    WideBatch.encode(WidePack.toColumns(Vector.empty, fields))
