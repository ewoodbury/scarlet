package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.*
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
      inputs: Seq[Partition[_]],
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

  /**
   * Writes already-encoded batches through the shuffle as one gathered partition. A
   * [[ColumnSlice]] is stored as-is. A [[WideColumns]] partition is encoded once. This is a stage
   * boundary: it does not decode to [[WideRow]].
   */
  def writeAll(shuffle: ShuffleService, parts: Seq[Partition[_]]): ShuffleId =
    val slices = parts.iterator.flatMap(slicesOf).toVector
    shuffle.writePartitioned(Map(PartitionId(0) -> slices))

  /** Batches previously written by [[writeAll]], in write order. */
  def readAll(shuffle: ShuffleService, id: ShuffleId): Seq[ColumnSlice] =
    shuffle.readValues[ColumnSlice](id, PartitionId(0))

  def slicesOf(part: Partition[_]): Seq[ColumnSlice] =
    part.data match
      case columns: WideColumns =>
        Seq(ColumnSlice(columns.fields, WideBatch.encode(columns)))
      case rows =>
        val slices = rows.iterator.collect { case slice: ColumnSlice => slice }.toVector
        if slices.nonEmpty then slices
        else
          val packed = WidePack.rowsOf(rows).toVector
          val fields = packed.headOption.map(_.fields).getOrElse(Vector.empty[ColumnField])
          Seq(ColumnSlice(fields, WideBatch.encode(WidePack.columns(packed, fields))))

  /**
   * Hash-partitions already-encoded batches on the first key, or gathers them when there is no
   * key, and writes one record per bucket through the shuffle. Empty buckets are stored. This does
   * not append a seen-index column and does not decode to [[WideRow]].
   */
  /** Writes already-bucketed slices, one shuffle partition per bucket, including empties. */
  def writeBuckets(
      shuffle: ShuffleService,
      buckets: Array[Seq[ColumnSlice]],
  ): ShuffleId =
    val data = buckets.iterator.zipWithIndex.map { (slices, index) =>
      PartitionId(index) -> slices.toVector
    }.toMap
    shuffle.writePartitioned(data)

  def writeHashed(
      shuffle: ShuffleService,
      parts: Seq[Partition[_]],
      key: Option[Int],
      fields: Vector[ColumnField],
      numPartitions: Int,
      parallelism: Int,
  ): ShuffleId =
    val n = math.max(numPartitions, 1)
    val slices = parts.iterator.flatMap(slicesOf).toVector
    val schema = slices.headOption.map(_.fields).filter(_.nonEmpty).getOrElse(fields)
    val buckets: Vector[Seq[ColumnSlice]] = key match
      case None =>
        Vector(slices)
      case Some(ordinal) if slices.exists(_.batch.length > 0) =>
        val batches = slices.map(_.batch)
        partitionByKey(batches, schema, ordinal, n, parallelism).map { batch =>
          if batch.length == 0 && schema.isEmpty then Vector.empty[ColumnSlice]
          else Vector(ColumnSlice(schema, batch))
        }
      case Some(_) =>
        Vector.fill(n)(Vector.empty[ColumnSlice])
    val width = key match
      case None => 1
      case Some(_) => n
    val data = (0 until width).map { index =>
      PartitionId(index) -> buckets.lift(index).getOrElse(Vector.empty[ColumnSlice]).toVector
    }.toMap
    shuffle.writePartitioned(data)

  /** One list of slices per hash bucket, including empty buckets, in partition order. */
  def readHashed(
      shuffle: ShuffleService,
      id: ShuffleId,
      numPartitions: Int,
  ): Vector[Seq[ColumnSlice]] =
    val n = math.max(numPartitions, 1)
    (0 until n).toVector.map(index => shuffle.readValues[ColumnSlice](id, PartitionId(index)))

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
      case other =>
        throw new IllegalStateException(s"wide group key $other cannot be hash-partitioned")

  def numberedRows(
      part: Partition[_],
      fields: Vector[ColumnField],
  ): Iterator[(Long, WideRow)] =
    part.data.iterator.flatMap {
      case (_, slice: ColumnSlice) => decodeNumbered(slice.batch, prefer(fields, slice.fields))
      case slice: ColumnSlice => decodeNumbered(slice.batch, prefer(fields, slice.fields))
      case other =>
        throw new IllegalStateException(
          s"expected a column-batch shuffle record, found ${other.getClass.getName}",
        )
    }

  /** Planning-time fields when they are known, otherwise the schema carried with the batch. */
  def prefer(
      known: Vector[ColumnField],
      carried: Vector[ColumnField],
  ): Vector[ColumnField] =
    if known.nonEmpty then known else carried

  def fieldsOf(parts: Seq[Partition[_]]): Option[Vector[ColumnField]] =
    parts.iterator
      .flatMap(part => part.data.iterator)
      .collectFirst {
        case (_, slice: ColumnSlice) if slice.fields.nonEmpty => slice.fields
        case slice: ColumnSlice if slice.fields.nonEmpty => slice.fields
      }

  def decodeNumbered(
      batch: ColumnBatch,
      fields: Vector[ColumnField],
  ): Iterator[(Long, WideRow)] =
    if batch.length == 0 then Iterator.empty
    else
      WideBatch.decode(batch, fields :+ SeenField).iterator.map { row =>
        val at = row.cells.lift(fields.size) match
          case Some(Cell.Int64(value)) => value
          case other =>
            throw new IllegalStateException(s"expected seen index, found $other")
        (at, WideRow(fields, row.cells.take(fields.size)))
      }

  private def encodePartition(
      part: Partition[_],
      fields: Vector[ColumnField],
      start: Long,
  ): (ColumnBatch, Long) =
    val packed = part.data match
      case columns: WideColumns if usable(columns, fields) => columns
      case other => WidePack.columns(WidePack.rowsOf(other).toVector, fields)
    val batch = appendIndex(WideBatch.encode(packed), start, packed.length)
    (batch, start + packed.length.toLong)

  private def usable(columns: WideColumns, fields: Vector[ColumnField]): Boolean =
    WidePack.unique(fields) && Schema.same(columns.fields, fields)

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
          _: DictUtf8Column =>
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
    val grouped = Array.fill(numPartitions)(Vector.newBuilder[WideRow])
    decodeNumbered(batch, fields).foreach { (at, row) =>
      keyOf(row, keys).foreach { hashed =>
        val dest = partitioner.partition(hashed, numPartitions)
        val _ = grouped(dest) += WideRow(fields :+ SeenField, row.cells :+ Cell.Int64(at))
      }
    }
    (0 until numPartitions).flatMap { index =>
      val rows = grouped(index).result()
      if rows.isEmpty then None
      else Some((index, WideBatch.encode(WidePack.columns(rows, fields :+ SeenField))))
    }.toVector

  private def keyOf(row: WideRow, keys: Vector[Int]): Option[Any] =
    if keys.isEmpty then Some(())
    else
      val cells = keys.map { ordinal =>
        row.cells.lift(ordinal) match
          case Some(Cell.Null) | None => None
          case Some(cell) => Some(cellValue(cell))
      }
      if cells.exists(_.isEmpty) then None
      else
        val values = cells.collect { case Some(value) => value }
        values match
          case Vector(single) => Some(single)
          case many => Some(many)

  private def cellValue(cell: Cell): Any = cell match
    case Cell.Int32(value) => value
    case Cell.Int64(value) => value
    case Cell.Utf8(value) => value
    case other => other

  private def resolveFields(
      inputs: Seq[Partition[_]],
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
