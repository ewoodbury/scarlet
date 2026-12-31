package com.ewoodbury.scarlet.execution

import scala.collection.mutable

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{
  EngineConfig,
  Partition,
  UnsupportedColumn,
  WideColumns,
}

/**
 * Spills a gathered wide sort whose input does not fit in the query budget.
 *
 * Spill off, or an estimate at or under the budget, leaves the in-memory gather sort in place and
 * writes nothing. Over the budget, each child partition is sorted as one or more runs (sliced when
 * a partition itself exceeds the budget), written through [[SpillStore]], and merged with a
 * [[com.ewoodbury.scarlet.core.internal.EngineConfig.spillFanIn]] fan-in. The final merge streams
 * into a column builder. Ties break by the gather index so the order matches concatenating the
 * child partitions and then sorting stably. Stores are opened with [[SpillStore.withSpill]] and
 * job-tagged by [[SpillJobs]].
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.SeqApply",
    "org.wartremover.warts.Var",
  ),
)
private[execution] object WideOrderSpill:

  val GatherField: ColumnField = ColumnField("$__gather", ColumnKind.Int64)

  def retainedBytes(rows: Int, width: Int): Long =
    if rows <= 0 then 0L
    else
      val columns = math.max(width, 0)
      rows.toLong * (columns.toLong * 8L + 1L)

  def exceeds(rows: Int, width: Int, conf: EngineConfig): Boolean =
    conf.spillEnabled && retainedBytes(rows, width) > conf.spillBudgetBytes

  def sort(
      op: WideColumnSortOp,
      inputs: Seq[Partition[?]],
      schema: Vector[ColumnField],
      conf: EngineConfig,
      metrics: MetricsSink,
      queryId: String,
  ): Option[Seq[Partition[Row]]] =
    val fields = WidePack.fieldsFromParts(inputs).getOrElse(schema)
    val rows = inputs.iterator.map(rowCount).foldLeft(0)(_ + _)
    if !exceeds(rows, fields.size, conf) then None
    else if rows == 0 then Some(WideOrderSupport.packed(Iterator.empty[Row], fields))
    else Some(spill(op, inputs, fields, conf, metrics, queryId))

  private def spill(
      op: WideColumnSortOp,
      inputs: Seq[Partition[?]],
      fields: Vector[ColumnField],
      conf: EngineConfig,
      metrics: MetricsSink,
      queryId: String,
  ): Seq[Partition[Row]] =
    val directory = SpillStore.directory(conf)
    val chunk = math.max(chunkRows(fields.size, conf), 1)
    SpillPublish.using("sort") {
      SpillStore.withSpill(directory, conf.spillMaxFiles, conf.spillMaxBytes) { store =>
        var next = 0L
        val runs = Vector.newBuilder[SpillFile]
        inputs.foreach { part =>
          chunksOf(part, chunk).foreach { slice =>
            if slice.nonEmpty then
              val indexed = slice.zipWithIndex.map { (row, offset) =>
                val at = next + offset.toLong
                numbered(row, fields, at)
              }
              next += slice.size.toLong
              val sorted = WideOrderSupport.sortRows(indexed, op.keys, fields)
              val _ = runs += writeRun(store, sorted, fields, conf, metrics, queryId)
          }
        }
        emit(store, runs.result(), op, fields, conf, metrics, queryId)
      }
    }

  private def emit(
      store: SpillStore,
      start: Vector[SpillFile],
      op: WideColumnSortOp,
      fields: Vector[ColumnField],
      conf: EngineConfig,
      metrics: MetricsSink,
      queryId: String,
  ): Seq[Partition[Row]] =
    val runs = reduce(store, start, op, fields, conf, metrics, queryId)
    if runs.isEmpty then WideOrderSupport.packed(Iterator.empty[Row], fields)
    else if runs.size == 1 then
      runs.headOption match
        case None => WideOrderSupport.packed(Iterator.empty[Row], fields)
        case Some(file) => streamFile(file, fields)
    else streamMerge(runs, op, fields)

  private def reduce(
      store: SpillStore,
      start: Vector[SpillFile],
      op: WideColumnSortOp,
      fields: Vector[ColumnField],
      conf: EngineConfig,
      metrics: MetricsSink,
      queryId: String,
  ): Vector[SpillFile] =
    var runs = start
    val fan = conf.spillFanIn
    while runs.size > fan do
      val next = Vector.newBuilder[SpillFile]
      runs.grouped(fan).foreach { group =>
        if group.size == 1 then group.headOption.foreach(file => next += file)
        else
          val merged = mergeFiles(store, group, op, fields, conf, metrics, queryId)
          group.foreach(_.delete())
          next += merged
      }
      runs = next.result()
    runs

  private def streamFile(file: SpillFile, fields: Vector[ColumnField]): Seq[Partition[Row]] =
    val batches = file.batches()
    try
      WideOrderSupport.packed(
        batches.flatMap(batch => decode(batch, fields).iterator.map(_._2)),
        fields,
      )
    finally
      batches.close()
      file.delete()

  private def streamMerge(
      group: Vector[SpillFile],
      op: WideColumnSortOp,
      fields: Vector[ColumnField],
  ): Seq[Partition[Row]] =
    val cursors = group.flatMap(file => openCursor(file, fields))
    try
      val rows = mergeIterator(cursors, op, fields)
      val packed = WideOrderSupport.packed(rows, fields)
      group.foreach(_.delete())
      packed
    finally cursors.foreach(_.close())

  private def mergeIterator(
      cursors: Vector[Cursor],
      op: WideColumnSortOp,
      fields: Vector[ColumnField],
  ): Iterator[Row] =
    val heap = new mutable.PriorityQueue[Cursor]()(using cursorOrder(op, fields).reverse)
    cursors.foreach(cursor => heap.enqueue(cursor))
    new Iterator[Row]:
      def hasNext: Boolean = heap.nonEmpty
      def next(): Row =
        val cursor = heap.dequeue()
        val row = cursor.row._2
        cursor.advance() match
          case Some(nextCursor) => heap.enqueue(nextCursor)
          case None => ()
        row

  private def mergeFiles(
      store: SpillStore,
      group: Vector[SpillFile],
      op: WideColumnSortOp,
      fields: Vector[ColumnField],
      conf: EngineConfig,
      metrics: MetricsSink,
      @scala.annotation.unused queryId: String,
  ): SpillFile =
    val batchSize = math.max(conf.columnarBatchSize, 1)
    val cursors = group.flatMap(file => openCursor(file, fields))
    val writer = store.openWriter(schemaOf(fields :+ GatherField))
    try
      val heap = new mutable.PriorityQueue[Cursor]()(using cursorOrder(op, fields).reverse)
      cursors.foreach(cursor => heap.enqueue(cursor))
      val buffer = Vector.newBuilder[Row]
      var filled = 0
      while heap.nonEmpty do
        val cursor = heap.dequeue()
        buffer += numbered(cursor.row._2, fields, cursor.row._1)
        filled += 1
        if filled == batchSize then
          writer.write(encode(buffer.result(), fields))
          buffer.clear()
          filled = 0
        cursor.advance() match
          case Some(next) => heap.enqueue(next)
          case None => ()
      val leftover = buffer.result()
      if leftover.nonEmpty then writer.write(encode(leftover, fields))
    finally cursors.foreach(_.close())
    writer
      .finish()
      .map { file =>
        val bytes = fileSize(file)
        metrics.spillPublished(bytes)
        file
      }
      .getOrElse {
        throw new IllegalStateException("sort spill merge wrote no batches")
      }

  private def writeRun(
      store: SpillStore,
      rows: Vector[Row],
      fields: Vector[ColumnField],
      conf: EngineConfig,
      metrics: MetricsSink,
      @scala.annotation.unused queryId: String,
  ): SpillFile =
    val batchSize = math.max(conf.columnarBatchSize, 1)
    val writer = store.openWriter(schemaOf(fields :+ GatherField))
    rows.grouped(batchSize).foreach { chunk =>
      if chunk.nonEmpty then writer.write(encode(chunk, fields))
    }
    writer
      .finish()
      .map { file =>
        val bytes = fileSize(file)
        metrics.spillPublished(bytes)
        file
      }
      .getOrElse {
        throw new IllegalStateException("sort spill run wrote no batches")
      }

  private def openCursor(file: SpillFile, fields: Vector[ColumnField]): Option[Cursor] =
    val batches = file.batches()
    val rows = batches.flatMap(batch => decode(batch, fields).iterator)
    if !rows.hasNext then
      batches.close()
      None
    else Some(new Cursor(rows, batches, rows.next()))

  private def cursorOrder(
      op: WideColumnSortOp,
      fields: Vector[ColumnField],
  ): Ordering[Cursor] =
    Ordering.fromLessThan { (left, right) =>
      val compared = WideOrderSupport.compareRows(left.row._2, right.row._2, op.keys, fields)
      if compared != 0 then compared < 0
      else left.row._1 < right.row._1
    }

  private final class Cursor(
      rows: Iterator[(Long, Row)],
      source: AutoCloseable,
      var row: (Long, Row),
  ) extends AutoCloseable:
    def advance(): Option[Cursor] =
      if rows.hasNext then
        row = rows.next()
        Some(this)
      else
        close()
        None

    def close(): Unit = source.close()

  private def numbered(row: Row, fields: Vector[ColumnField], at: Long): Row =
    Row(fields :+ GatherField, row.cells :+ Cell.Int64(at))

  private def encode(rows: Vector[Row], fields: Vector[ColumnField]): ColumnBatch =
    val schema = fields :+ GatherField
    val packed = rows.map { row =>
      if row.fields.size == schema.size then row
      else numbered(row, fields, gatherOf(row, fields))
    }
    WideBatch.encode(WidePack.columns(packed, schema))

  private def decode(batch: ColumnBatch, fields: Vector[ColumnField]): Vector[(Long, Row)] =
    if batch.length == 0 then Vector.empty[(Long, Row)]
    else
      WideBatch
        .decode(batch, fields :+ GatherField)
        .iterator
        .map { row =>
          val at = gatherOf(row, fields)
          (at, Row(fields, row.cells.take(fields.size)))
        }
        .toVector

  private def gatherOf(row: Row, fields: Vector[ColumnField]): Long =
    row.cells.lift(fields.size) match
      case Some(Cell.Int64(value)) => value
      case other =>
        throw new IllegalStateException(s"expected gather index, found $other")

  private def rowCount(part: Partition[?]): Int = part.data match
    case columns: WideColumns => columns.length
    case other => other.size

  private def chunksOf(part: Partition[?], chunk: Int): Iterator[Vector[Row]] =
    part.data match
      case columns: WideColumns =>
        val n = columns.length
        if n == 0 then Iterator.empty[Vector[Row]]
        else
          Iterator.range(0, n, chunk).map { from =>
            val until = math.min(from + chunk, n)
            columns.slice(from, until).iterator.toVector
          }
      case other =>
        other.iterator
          .flatMap {
            case row: Row => Some(row)
            case _ => None
          }
          .grouped(chunk)
          .map(_.toVector)

  private def chunkRows(width: Int, conf: EngineConfig): Int =
    val perRow = math.max(retainedBytes(1, width), 1L)
    val n = (math.max(conf.spillBudgetBytes, 1L) / perRow).toInt
    math.max(n, 1)

  private def schemaOf(fields: Vector[ColumnField]): Vector[LogicalType] =
    fields.map {
      case ColumnField(_, ColumnKind.Unsupported(reason)) =>
        UnsupportedColumn.refuse(reason)
      case ColumnField(_, kind: ColumnKind.Nested) => LogicalType.Nested(kind)
      case ColumnField(_, ColumnKind.Int32) => LogicalType.Int32
      case ColumnField(_, ColumnKind.Int64) => LogicalType.Int64
      case ColumnField(_, ColumnKind.Float64) => LogicalType.Float64
      case ColumnField(_, ColumnKind.Float32) => LogicalType.Float32
      case ColumnField(_, ColumnKind.Bool) => LogicalType.Bool
      case ColumnField(_, ColumnKind.Utf8) => LogicalType.Utf8Dict
      case ColumnField(_, ColumnKind.Decimal(precision, scale)) =>
        LogicalType.Decimal(precision, scale)
      case ColumnField(_, ColumnKind.Date) => LogicalType.Date
      case ColumnField(_, ColumnKind.Timestamp) => LogicalType.Timestamp
      case ColumnField(_, ColumnKind.Time) => LogicalType.Time
      case ColumnField(_, ColumnKind.Binary) => LogicalType.Binary
      case ColumnField(_, ColumnKind.Uuid) => LogicalType.Uuid
    }

  private def fileSize(file: SpillFile): Long =
    val path = file.location
    if java.nio.file.Files.exists(path) then java.nio.file.Files.size(path) else 0L
