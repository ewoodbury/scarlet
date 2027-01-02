package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{Partition, PartitionId, Schema, ShuffleId, WideColumns}
import com.ewoodbury.scarlet.runtime.api.ShuffleService
import com.ewoodbury.scarlet.runtime.local.HashPartitioner

/**
 * Column-batch hash exchange through the job-scoped [[ShuffleService]]. A first-seen index column
 * travels with each batch so reduce tasks can restore encounter order. Null keys are dropped,
 * matching [[HashExchange]] and the previous row-keyed write. Multi-key hashes use the same
 * [[HashPartitioner]] rule as that write (`hashCode` of the key cells).
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.SeqApply",
    "org.wartremover.warts.Var",
  ),
)
private[execution] object WideColumnExchange:

  /** One exchanged batch plus the schema resolved at write time. */
  final case class ColumnSlice(fields: Vector[ColumnField], batch: ColumnBatch)

  val SeenField: ColumnField = ColumnField("$__seen", ColumnKind.Int64)

  def write(
      shuffle: ShuffleService,
      inputs: Seq[Partition[?]],
      keys: Vector[Int],
      fields: Vector[ColumnField],
      numPartitions: Int,
  ): ShuffleId =
    val n = math.max(numPartitions, 1)
    resolveFields(inputs, fields) match
      case None =>
        // No rows and no planning-time schema: store n empty partitions, like the old
        // row-keyed write of an empty child.
        val empty = (0 until n).map(index => PartitionId(index) -> Vector.empty[ColumnSlice]).toMap
        shuffle.writePartitioned(empty)
      case Some(schema) =>
        val buckets = Array.fill(n)(Vector.newBuilder[ColumnSlice])
        var start = 0L
        inputs.foreach { part =>
          val (batch, next) = encodePartition(part, schema, start)
          start = next
          partitionOne(batch, keys, schema, n).foreach { (index, bucket) =>
            val _ = buckets(index) += ColumnSlice(schema, bucket)
          }
        }
        val data = (0 until n).map { index =>
          PartitionId(index) -> buckets(index).result()
        }.toMap
        shuffle.writePartitioned(data)

  /** Column slices as-is; runs of plain rows packed into one slice, in encounter order. */
  def slicesOf(part: Partition[?]): Seq[ColumnSlice] =
    part.data match
      case columns: WideColumns =>
        Seq(ColumnSlice(columns.fields, WideBatch.encode(columns)))
      case other =>
        val out = Vector.newBuilder[ColumnSlice]
        var rows = Vector.empty[Row]
        def flush(): Unit =
          if rows.nonEmpty then
            val fields = rows.headOption.map(_.fields).getOrElse(Vector.empty[ColumnField])
            out += ColumnSlice(fields, WideBatch.encode(WidePack.columns(rows, fields)))
            rows = Vector.empty
        other.iterator.foreach {
          case slice: ColumnSlice => flush(); out += slice
          case row: Row => rows = rows :+ row
          case _ => ()
        }
        flush()
        val result = out.result()
        if result.isEmpty then
          Seq(ColumnSlice(Vector.empty, new ColumnBatch(Vector.empty, Vector.empty, 0)))
        else result

  /** Writes already-bucketed slices, one shuffle partition per bucket, including empties. */
  def writeBuckets(
      shuffle: ShuffleService,
      buckets: Array[Seq[ColumnSlice]],
  ): ShuffleId =
    val data = buckets.iterator.zipWithIndex.map { (slices, index) =>
      PartitionId(index) -> slices.toVector
    }.toMap
    shuffle.writePartitioned(data)

  def partitionByKey(
      batches: Vector[ColumnBatch],
      fields: Vector[ColumnField],
      key: Int,
      width: Int,
      par: Int,
  ): Vector[ColumnBatch] =
    fields.lift(key).map(_.kind) match
      case Some(ColumnKind.Int32) => HashExchange.partitionAll(batches, key, width, par)
      case Some(ColumnKind.Int64) => HashExchange.partitionAllInt64(batches, key, width, par)
      case Some(ColumnKind.Utf8) => HashExchange.partitionAllUtf8(batches, key, width, par)
      case Some(ColumnKind.Decimal(_, _)) =>
        HashExchange.partitionAllDecimal(batches, key, width, par)
      case Some(ColumnKind.Date) => HashExchange.partitionAllDate(batches, key, width, par)
      case Some(ColumnKind.Timestamp) =>
        HashExchange.partitionAllTimestamp(batches, key, width, par)
      case Some(ColumnKind.Time) => HashExchange.partitionAllTime(batches, key, width, par)
      case Some(ColumnKind.Binary) => HashExchange.partitionAllBinary(batches, key, width, par)
      case Some(ColumnKind.Uuid) => HashExchange.partitionAllUuid(batches, key, width, par)
      case Some(ColumnKind.Float64) | Some(ColumnKind.Float32) =>
        HashExchange.partitionAllKeys(batches, Vector(key), width, par, carryNullKeys = false)
      case other =>
        throw new IllegalStateException(s"wide group key $other cannot be hash-partitioned")

  def fieldsOf(parts: Seq[Partition[?]]): Option[Vector[ColumnField]] =
    parts.iterator
      .flatMap(part => part.data.iterator)
      .collectFirst {
        case (_, slice: ColumnSlice) if slice.fields.nonEmpty => slice.fields
        case slice: ColumnSlice if slice.fields.nonEmpty => slice.fields
      }

  def decodeNumbered(
      batch: ColumnBatch,
      fields: Vector[ColumnField],
  ): Iterator[(Long, Row)] =
    if batch.length == 0 then Iterator.empty
    else
      WideBatch.decode(batch, fields :+ SeenField).iterator.map { row =>
        val at = row.cells.lift(fields.size) match
          case Some(Cell.Int64(value)) => value
          case other =>
            throw new IllegalStateException(s"expected seen index, found $other")
        (at, Row(fields, row.cells.take(fields.size)))
      }

  private def encodePartition(
      part: Partition[?],
      fields: Vector[ColumnField],
      start: Long,
  ): (ColumnBatch, Long) =
    val packed = part.data match
      case columns: WideColumns if usable(columns, fields) => columns
      case columns: WideColumns =>
        projectColumns(columns, fields)
          .getOrElse(WidePack.columns(WidePack.rowsOf(columns).toVector, fields))
      case other => WidePack.columns(WidePack.rowsOf(other).toVector, fields)
    val batch = appendIndex(WideBatch.encode(packed), start, packed.length)
    (batch, start + packed.length.toLong)

  private def usable(columns: WideColumns, fields: Vector[ColumnField]): Boolean =
    WidePack.unique(fields) && Schema.same(columns.fields, fields)

  /** Rename or trim a columnar input to the planned schema without building rows. */
  private def projectColumns(
      columns: WideColumns,
      fields: Vector[ColumnField],
  ): Option[WideColumns] =
    if fields.isEmpty || fields.size > columns.fields.size then None
    else if fields.indices.forall(index =>
        Schema.sameKind(columns.fields(index).kind, fields(index).kind),
      )
    then
      val names =
        if WidePack.unique(fields) then fields.map(_.name)
        else fields.indices.map(index => s"c$index").toVector
      Some(columns.project(fields.indices.map(index => (index, names(index))).toVector))
    else None

  private def appendIndex(batch: ColumnBatch, start: Long, length: Int): ColumnBatch =
    val values = Array.tabulate(length)(row => start + row.toLong)
    val index = Int64Column.of(values, Validity.allValid(length), length)
    new ColumnBatch(batch.schema :+ LogicalType.Int64, batch.columns :+ index, length)

  private def partitionOne(
      batch: ColumnBatch,
      keys: Vector[Int],
      fields: Vector[ColumnField],
      numPartitions: Int,
  ): Vector[(Int, ColumnBatch)] =
    keys match
      case Vector() =>
        // A global group is one key; every row lands in bucket 0, same as hashCode of ().
        Vector((0, batch))
      case Vector(ordinal) if scatterable(batch) =>
        val parts = fields.lift(ordinal).map(_.kind) match
          case Some(ColumnKind.Int32) =>
            HashExchange.partitionInt32(batch, ordinal, numPartitions)
          case Some(ColumnKind.Int64) =>
            HashExchange.partitionInt64(batch, ordinal, numPartitions)
          case Some(ColumnKind.Utf8) =>
            HashExchange.partitionUtf8(batch, ordinal, numPartitions)
          case Some(ColumnKind.Date) =>
            HashExchange.partitionDate(batch, ordinal, numPartitions)
          case Some(ColumnKind.Timestamp) =>
            HashExchange.partitionTimestamp(batch, ordinal, numPartitions)
          case Some(ColumnKind.Time) =>
            HashExchange.partitionTime(batch, ordinal, numPartitions)
          case Some(ColumnKind.Binary) =>
            HashExchange.partitionBinary(batch, ordinal, numPartitions)
          case Some(ColumnKind.Uuid) =>
            HashExchange.partitionUuid(batch, ordinal, numPartitions)
          case Some(ColumnKind.Float64) | Some(ColumnKind.Float32) =>
            HashExchange.partitionAllKeys(
              Vector(batch),
              Vector(ordinal),
              numPartitions,
              1,
              carryNullKeys = false,
            )
          case _ => Vector.empty[ColumnBatch]
        if parts.isEmpty then keyedParts(batch, keys, fields, numPartitions)
        else present(parts)
      case _ => keyedParts(batch, keys, fields, numPartitions)

  private def present(parts: Vector[ColumnBatch]): Vector[(Int, ColumnBatch)] =
    parts.zipWithIndex.collect { case (bucket, index) if bucket.length > 0 => (index, bucket) }

  /** [[HashExchange]] can scatter these types; a decimal measure falls back to a row hash. */
  private def scatterable(batch: ColumnBatch): Boolean =
    batch.columns.forall {
      case _: Int32Column | _: Int64Column | _: Float64Column | _: Float32Column | _: BoolColumn |
          _: DictUtf8Column | _: DateColumn | _: TimestampColumn | _: TimeColumn |
          _: BinaryColumn | _: UuidColumn =>
        true
      case _ => false
    }

  private def keyedParts(
      batch: ColumnBatch,
      keys: Vector[Int],
      fields: Vector[ColumnField],
      numPartitions: Int,
  ): Vector[(Int, ColumnBatch)] =
    val partitioner = new HashPartitioner
    val grouped = Array.fill(numPartitions)(Vector.newBuilder[Row])
    decodeNumbered(batch, fields).foreach { (at, row) =>
      WideKeys.keyOf(row, keys).foreach { hashed =>
        val dest = partitioner.partition(hashed, numPartitions)
        val _ = grouped(dest) += Row(fields :+ SeenField, row.cells :+ Cell.Int64(at))
      }
    }
    (0 until numPartitions).flatMap { index =>
      val rows = grouped(index).result()
      if rows.isEmpty then None
      else Some((index, WideBatch.encode(WidePack.columns(rows, fields :+ SeenField))))
    }.toVector

  private def resolveFields(
      inputs: Seq[Partition[?]],
      known: Vector[ColumnField],
  ): Option[Vector[ColumnField]] =
    if known.nonEmpty then Some(known)
    else
      val fromColumns = inputs.iterator
        .map(_.data)
        .collectFirst {
          case columns: WideColumns if columns.fields.nonEmpty => columns.fields
        }
      val fromRows = inputs.iterator
        .flatMap(part => WidePack.rowsOf(part.data))
        .map(_.fields)
        .find(_.nonEmpty)
      fromColumns.orElse(fromRows)
