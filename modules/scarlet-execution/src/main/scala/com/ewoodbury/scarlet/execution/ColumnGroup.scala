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
    // Single numeric key and measure, spill off: fold each batch into a local key table and
    // merge once, skipping the hash-exchange copy. Distinct, second keys, and text mins stay
    // on the partition path.
    val slices = parts.iterator.flatMap(WideColumnExchange.slicesOf).toVector
    val local =
      if (!query.conf.spillEnabled && key2.isEmpty && distinct.isEmpty && textMin.isEmpty) then
        slices.headOption
          .map(_.fields)
          .filter(_.nonEmpty)
          .flatMap { fields =>
            val rows = slices.iterator.map(_.batch.length).foldLeft(0)(_ + _)
            val estimate = WideGroupSpill.retainedBytes(rows, fields.size)
            if (query.memory.shouldSpill(estimate)) then None
            else
              query.memory.withReservation(estimate) {
                // One reusable key table per worker group, folded in parallel, merged once.
                // Probe one group first: when its distinct count makes the merge re-probe
                // cost comparable to the hash-partition scatter it would skip, the partition
                // path wins and the probe fold is discarded.
                val par = math.max(query.conf.threadPoolSize, 1)
                val groups =
                  (0 until par).toVector.map(group =>
                    slices.zipWithIndex.collect {
                      case (slice, index) if index % par == group => slice.batch
                    },
                  )
                val probe = WideGroup.localClassicTable(
                  groups.headOption.getOrElse(Vector.empty[ColumnBatch]),
                  fields,
                  key,
                  measure,
                )
                val probeRows = groups.headOption.map(_.map(_.length).sum).getOrElse(0)
                // The merge re-probes every group's distinct keys, so its cost is about
                // `par * distinct` against the partition path's one scatter pass over `rows`.
                // Decline when the probe group's distinct count makes that merge cost
                // comparable to the scatter it would skip.
                val probeDeclines = probe.exists(table =>
                  probeRows >= 1024 && table.distinct.toLong * par * 4L > rows.toLong,
                )
                if (probe.isEmpty || probeDeclines) then None
                else
                  val rest = query.mapMorsels((1 until par).toVector, par) { (_, group) =>
                    WideGroup.localClassicTable(
                      groups.lift(group).getOrElse(Vector.empty[ColumnBatch]),
                      fields,
                      key,
                      measure,
                    )
                  }
                  val tables: Vector[Option[WideGroup.Keys]] = probe +: rest
                  if (tables.exists(_.isEmpty)) then None
                  else WideGroup.mergeLocalTables(tables.flatten, fields, key, measure)
              }
          }
      else None
    local match
      case Some((outFields, batch)) =>
        // Keep the partition-path contract: one partition per default partition, empty included.
        val width = math.max(query.conf.defaultPartitions, 1)
        val empty = WideBatch.encode(WidePack.columns(Vector.empty, outFields))
        Seq(Partition(Seq(WideColumnExchange.ColumnSlice(outFields, batch)))) ++
          Vector.fill(width - 1)(
            Partition(Seq(WideColumnExchange.ColumnSlice(outFields, empty))),
          )
      case None =>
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
          val split = splitByKey(batches, fields, ordinal, width, par)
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
      case ColumnKind.Date => HashExchange.partitionAllDate(batches, key, width, par)
      case ColumnKind.Timestamp => HashExchange.partitionAllTimestamp(batches, key, width, par)
      case ColumnKind.Time => HashExchange.partitionAllTime(batches, key, width, par)
      case ColumnKind.Binary =>
        HashExchange.partitionAllBinary(batches, key, width, par, carryNullKeys = true)
      case ColumnKind.Uuid =>
        HashExchange.partitionAllUuid(batches, key, width, par, carryNullKeys = true)
      case other =>
        throw new IllegalStateException(s"wide group key $other cannot be hash-partitioned")
