package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.WideGroup
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{Partition, WideAggregate}

/**
 * Thread-local grouping for the classic single-key, single-measure fold: each chunk of input
 * batches fills its own [[WideGroup.Keys]] table on the query pool, the tables merge once, and the
 * merged groups are split by key only over the distinct groups. The input rows are never copied
 * into hash-exchange buckets on this path.
 *
 * Only numeric keys with int or long measures merge exactly through [[WideGroup.Keys.merge]]. A
 * single batch, a chunk holding more than [[MaxLocalGroups]] groups, a chunk whose distinct groups
 * exceed a quarter of its rows (every chunk then holds most keys, so merging re-probes nearly
 * every group once per chunk and loses to the hash-partitioned path), an empty result, or a spill
 * decision declines here and [[ColumnGroup]] keeps the partitioned path.
 */
private[execution] object LocalWideGroup:

  private val MaxLocalGroups = 1 << 18

  def fold(
      parts: Seq[Partition[?]],
      key: Int,
      measure: Int,
      query: QueryContext,
  ): Option[Seq[Partition[WideColumnExchange.ColumnSlice]]] =
    val slices = parts.iterator.flatMap(WideColumnExchange.slicesOf).toVector
    val fields = slices.headOption
      .map(_.fields)
      .filter(_.nonEmpty)
      .getOrElse(
        throw new IllegalStateException("wide group child has no schema"),
      )
    val batches = slices.map(_.batch)
    val rows = batches.iterator.map(_.length).foldLeft(0)(_ + _)
    val keyKind = fields.lift(key).map(_.kind)
    val measureKind = fields.lift(measure).map(_.kind)
    val numericKey = keyKind.exists {
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp |
          ColumnKind.Time =>
        true
      case _ => false
    }
    val mergeableMeasure = measureKind.exists {
      case ColumnKind.Int32 | ColumnKind.Int64 => true
      case _ => false
    }
    if rows <= 0 || batches.length < 2 || !numericKey || !mergeableMeasure then None
    else
      val estimate = WideGroupSpill.retainedBytes(rows, fields.size)
      if query.memory.shouldSpill(estimate) then None
      else
        query.memory.withReservation(estimate) {
          val width = math.max(query.conf.defaultPartitions, 1)
          val par = math.max(query.conf.threadPoolSize, 1)
          val perChunk = math.max(1, (batches.length + par - 1) / par)
          val tables = query.mapMorsels(batches.grouped(perChunk).toVector, par) { (_, chunk) =>
            val table = new WideGroup.Keys(
              keyKind.contains(ColumnKind.Int32) || keyKind.contains(ColumnKind.Date),
              Vector(measureKind.getOrElse(ColumnKind.Int32)),
              false,
              temporalKey(keyKind),
            )
            table.absorb(chunk, key, Vector(measure))
            (table, chunk.iterator.map(_.length).foldLeft(0)(_ + _))
          }
          val dense = tables.exists { (table, chunkRows) =>
            table.groupCount > MaxLocalGroups || table.groupCount * 4 > chunkRows
          }
          if dense then None
          else
            val merged = tables
              .map(_._1)
              .reduceOption((acc, table) => acc.merge(table))
              .getOrElse(new WideGroup.Keys(true, ColumnKind.Int32))
            val batch = merged.emit()
            if batch.length == 0 then None
            else
              WideAggregate.output(fields, key, measure).map { outFields =>
                val split = ColumnGroup.splitByKey(Vector(batch), outFields, 0, width, par)
                (0 until width).map { index =>
                  val bucket = split.lift(index).getOrElse(ColumnSlices.empty(outFields))
                  Partition(Seq(WideColumnExchange.ColumnSlice(outFields, bucket)))
                }
              }
        }

  private def temporalKey(kind: Option[ColumnKind]): Option[ColumnKind] = kind match
    case Some(ColumnKind.Date) => Some(ColumnKind.Date)
    case Some(ColumnKind.Timestamp) => Some(ColumnKind.Timestamp)
    case Some(ColumnKind.Time) => Some(ColumnKind.Time)
    case _ => None
