package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.{AtomicLong, AtomicReference}

import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.runtime.local.HashPartitioner

/**
 * Spills one post-exchange wide-group bucket that does not fit in the query budget.
 *
 * Spill off, or a bucket at or under the budget, uses the in-memory fold and writes nothing. Over
 * the budget, a keyed bucket is hash-split so each key stays in one piece; each piece is written
 * through [[SpillStore]], read back, and folded with the same first-seen rule as the in-memory
 * path. A global group is sliced in first-seen order and its partial rows are merged. Stores are
 * opened with [[SpillStore.withSpill]] and job-tagged by [[SpillJobs]].
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.SeqApply",
    "org.wartremover.warts.Var",
  ),
)
private[execution] object WideGroupSpill:

  private val filesWritten = new AtomicLong
  private val bytesWritten = new AtomicLong
  private val lastDirectory = new AtomicReference("")

  def retainedBytes(rows: Int, width: Int): Long =
    if rows <= 0 then 0L
    else
      val columns = math.max(width, 0) + 1
      rows.toLong * (columns.toLong * 8L + 1L)

  def exceeds(rows: Int, width: Int, conf: ScarletConf): Boolean =
    conf.spillEnabled && retainedBytes(rows, width) > conf.spillBudgetBytes

  def fold(
      op: WideColumnGroupOp,
      numbered: Array[(Long, WideRow)],
      fields: Vector[ColumnField],
      conf: ScarletConf,
  ): Vector[(Long, WideRow)] =
    if !exceeds(numbered.length, fields.size, conf) then
      WideGroupStages.foldNumbered(op, numbered, fields)
    else if op.keys.isEmpty then spillGlobal(op, numbered, fields, conf)
    else spillKeyed(op, numbered, fields, conf)

  def filesWrittenForTest: Long = filesWritten.get

  def bytesWrittenForTest: Long = bytesWritten.get

  def lastDirectoryForTest: String = lastDirectory.get

  def resetForTest(): Unit =
    filesWritten.set(0L)
    bytesWritten.set(0L)
    lastDirectory.set("")

  private def spillKeyed(
      op: WideColumnGroupOp,
      numbered: Array[(Long, WideRow)],
      fields: Vector[ColumnField],
      conf: ScarletConf,
  ): Vector[(Long, WideRow)] =
    val estimated = retainedBytes(numbered.length, fields.size)
    val parts = SpillStore.splitCount(numbered.length, estimated, conf)
    val directory = SpillStore.directory(conf)
    lastDirectory.set(directory.toString)
    val pieces = split(numbered, fields, op.keys, parts)
    SpillStore.withSpill(directory, conf.spillMaxFiles, conf.spillMaxBytes) { store =>
      val batchSize = math.max(conf.columnarBatchSize, 1)
      pieces.iterator
        .filter(_.nonEmpty)
        .flatMap { piece =>
          ColumnBatches.slice(encode(piece, fields), batchSize).iterator.map { morsel =>
            foldFile(store, morsel, op, fields)
          }
        }
        .flatten
        .toVector
    }

  private def spillGlobal(
      op: WideColumnGroupOp,
      numbered: Array[(Long, WideRow)],
      fields: Vector[ColumnField],
      conf: ScarletConf,
  ): Vector[(Long, WideRow)] =
    if !mergable(op.measures) then WideGroupStages.foldNumbered(op, numbered, fields)
    else
      val directory = SpillStore.directory(conf)
      lastDirectory.set(directory.toString)
      val batchSize = math.max(chunkRows(fields.size, conf), 1)
      SpillStore.withSpill(directory, conf.spillMaxFiles, conf.spillMaxBytes) { store =>
        val partials = numbered
          .grouped(batchSize)
          .filter(_.nonEmpty)
          .map { chunk =>
            foldFile(store, encode(chunk, fields), op, fields)
          }
          .flatten
          .toVector
        mergeGlobal(partials, op, fields)
      }

  private def foldFile(
      store: SpillStore,
      morsel: ColumnBatch,
      op: WideColumnGroupOp,
      fields: Vector[ColumnField],
  ): Vector[(Long, WideRow)] =
    if morsel.length == 0 then Vector.empty[(Long, WideRow)]
    else
      val file = publish(store, morsel)
      try
        val rows = file.read().iterator.flatMap(batch => decode(batch, fields)).toArray
        rows.sortInPlaceBy(_._1)
        WideGroupStages.foldNumbered(op, rows, fields)
      finally file.delete()

  private def publish(store: SpillStore, morsel: ColumnBatch): SpillFile =
    val file = store.write(Vector(morsel))
    val _ = filesWritten.incrementAndGet()
    val _ = bytesWritten.addAndGet(Filesize(file))
    file

  private def Filesize(file: SpillFile): Long =
    val path = file.location
    if java.nio.file.Files.exists(path) then java.nio.file.Files.size(path) else 0L

  private def split(
      numbered: Array[(Long, WideRow)],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      parts: Int,
  ): Vector[Array[(Long, WideRow)]] =
    val batch = encode(numbered, fields)
    val n = math.max(parts, 1)
    keys match
      case Vector(ordinal) if scatterable(batch) =>
        val buckets = fields.lift(ordinal).map(_.kind) match
          case Some(ColumnKind.Int32) =>
            HashExchange.partitionAll(Vector(batch), ordinal, n, 1)
          case Some(ColumnKind.Int64) =>
            HashExchange.partitionAllInt64(Vector(batch), ordinal, n, 1)
          case Some(ColumnKind.Utf8) =>
            HashExchange.partitionAllUtf8(Vector(batch), ordinal, n, 1)
          case _ => Vector.empty[ColumnBatch]
        if buckets.isEmpty then keyedParts(numbered, keys, n)
        else buckets.map(piece => decode(piece, fields).toArray)
      case _ => keyedParts(numbered, keys, n)

  private def keyedParts(
      numbered: Array[(Long, WideRow)],
      keys: Vector[Int],
      parts: Int,
  ): Vector[Array[(Long, WideRow)]] =
    val partitioner = new HashPartitioner
    val grouped = Array.fill(parts)(Vector.newBuilder[(Long, WideRow)])
    numbered.foreach { case (at, row) =>
      keyValue(row, keys).foreach { hashed =>
        val dest = partitioner.partition(hashed, parts)
        val _ = grouped(dest) += ((at, row))
      }
    }
    grouped.iterator.map(_.result().toArray).toVector

  private def keyValue(row: WideRow, keys: Vector[Int]): Option[Any] =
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

  private def scatterable(batch: ColumnBatch): Boolean =
    batch.columns.forall {
      case _: Int32Column | _: Int64Column | _: Float64Column | _: Float32Column | _: BoolColumn |
          _: DictUtf8Column =>
        true
      case _ => false
    }

  private def encode(
      numbered: Array[(Long, WideRow)],
      fields: Vector[ColumnField],
  ): ColumnBatch =
    val rows = numbered.iterator.map { case (at, row) =>
      WideRow(fields :+ WideColumnExchange.SeenField, row.cells :+ Cell.Int64(at))
    }.toVector
    WideBatch.encode(WidePack.columns(rows, fields :+ WideColumnExchange.SeenField))

  private def decode(batch: ColumnBatch, fields: Vector[ColumnField]): Vector[(Long, WideRow)] =
    if batch.length == 0 then Vector.empty[(Long, WideRow)]
    else
      WideBatch
        .decode(batch, fields :+ WideColumnExchange.SeenField)
        .iterator
        .map { row =>
          val at = row.cells.lift(fields.size) match
            case Some(Cell.Int64(value)) => value
            case other =>
              throw new IllegalStateException(s"expected seen index, found $other")
          (at, WideRow(fields, row.cells.take(fields.size)))
        }
        .toVector

  private def chunkRows(width: Int, conf: ScarletConf): Int =
    val perRow = math.max(retainedBytes(1, width), 1L)
    val n = (math.max(conf.spillBudgetBytes, 1L) / perRow).toInt
    math.max(n, 1)

  private def mergable(measures: Vector[Measure]): Boolean =
    measures.forall {
      case Measure.Sum(_) | Measure.Min(_) | Measure.Max(_) | Measure.Present(_) => true
      case Measure.Distinct(_) => false
    }

  private def mergeGlobal(
      partials: Vector[(Long, WideRow)],
      op: WideColumnGroupOp,
      fields: Vector[ColumnField],
  ): Vector[(Long, WideRow)] =
    partials.headOption match
      case None => WideGroupStages.foldNumbered(op, Array.empty[(Long, WideRow)], fields)
      case Some(first) =>
        val out = GroupShape.output(fields, op.keys, op.measures).getOrElse {
          throw new IllegalStateException("global group spill has no output schema")
        }
        val merged = partials.drop(1).foldLeft(first) { case ((at, left), (other, right)) =>
          (math.min(at, other), combine(left, right, out))
        }
        Vector(merged)

  private def stem(name: String): String =
    val letters = name.takeWhile(ch => ch >= 'a' && ch <= 'z')
    if letters.nonEmpty then letters else name

  private def combine(
      left: WideRow,
      right: WideRow,
      out: Vector[ColumnField],
  ): WideRow =
    val cells = out.zipWithIndex.map { (field, ordinal) =>
      val a = left.cells.lift(ordinal).getOrElse(Cell.Null)
      val b = right.cells.lift(ordinal).getOrElse(Cell.Null)
      stem(field.name) match
        case "count" | "sum" | "present" | "distinct" => add(a, b)
        case "min" => least(a, b)
        case "max" => most(a, b)
        case other =>
          throw new IllegalStateException(s"cannot merge global column $other")
    }
    WideRow(out, cells)

  private def add(left: Cell, right: Cell): Cell = (left, right) match
    case (Cell.Null, other) => other
    case (other, Cell.Null) => other
    case (Cell.Int64(a), Cell.Int64(b)) => Cell.Int64(a + b)
    case (Cell.Float64(a), Cell.Float64(b)) => Cell.Float64(a + b)
    case (Cell.Decimal(p, s, a), Cell.Decimal(_, _, b)) => Cell.Decimal(p, s, a + b)
    case other =>
      throw new IllegalStateException(s"cannot add $other")

  private def least(left: Cell, right: Cell): Cell = (left, right) match
    case (Cell.Null, other) => other
    case (other, Cell.Null) => other
    case (Cell.Int32(a), Cell.Int32(b)) => Cell.Int32(math.min(a, b))
    case (Cell.Int64(a), Cell.Int64(b)) => Cell.Int64(math.min(a, b))
    case (Cell.Float64(a), Cell.Float64(b)) =>
      Cell.Float64(if java.lang.Double.compare(a, b) <= 0 then a else b)
    case (Cell.Float32(a), Cell.Float32(b)) =>
      Cell.Float32(if java.lang.Float.compare(a, b) <= 0 then a else b)
    case (Cell.Utf8(a), Cell.Utf8(b)) =>
      if TextRule.compare(a, b) <= 0 then left else right
    case other =>
      throw new IllegalStateException(s"cannot take min of $other")

  private def most(left: Cell, right: Cell): Cell = (left, right) match
    case (Cell.Null, other) => other
    case (other, Cell.Null) => other
    case (Cell.Int32(a), Cell.Int32(b)) => Cell.Int32(math.max(a, b))
    case (Cell.Int64(a), Cell.Int64(b)) => Cell.Int64(math.max(a, b))
    case (Cell.Float64(a), Cell.Float64(b)) =>
      Cell.Float64(if java.lang.Double.compare(a, b) >= 0 then a else b)
    case (Cell.Float32(a), Cell.Float32(b)) =>
      Cell.Float32(if java.lang.Float.compare(a, b) >= 0 then a else b)
    case (Cell.Utf8(a), Cell.Utf8(b)) =>
      if TextRule.compare(a, b) >= 0 then left else right
    case other =>
      throw new IllegalStateException(s"cannot take max of $other")
