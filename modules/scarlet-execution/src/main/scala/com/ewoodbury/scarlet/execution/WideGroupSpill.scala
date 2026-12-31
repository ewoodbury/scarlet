package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.runtime.ScarletLogger

/**
 * Spills one post-exchange wide-group bucket that does not fit in the query budget.
 *
 * Spill off, or a bucket at or under the budget, uses the in-memory fold and writes nothing. Over
 * the budget, a keyed bucket is streamed per morsel through [[HashExchange]] into one spill file
 * per hash piece (multiple batches). The input `numbered` reference is dropped before any
 * read-back. Each piece is folded as one unit, or re-split with `partition*Within` when it is
 * still over budget. A single hot key that cannot split is stream-folded when the measures are
 * mergable, otherwise refused with [[SpillHotKeyException]]. A global group is written as one
 * multi-batch file and its partial rows are merged. Stores are opened with
 * [[SpillStore.withSpill]] and job-tagged by [[SpillJobs]].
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

  private val logger = ScarletLogger.named("com.ewoodbury.scarlet.execution.WideGroupSpill")

  private val MaxSplitDepth: Int = 8

  private final case class Piece(file: SpillFile, rows: Int)

  def retainedBytes(rows: Int, width: Int): Long =
    if rows <= 0 then 0L
    else
      val columns = math.max(width, 0) + 1
      rows.toLong * (columns.toLong * 8L + 1L)

  def exceeds(rows: Int, width: Int, conf: EngineConfig): Boolean =
    conf.spillEnabled && retainedBytes(rows, width) > conf.spillBudgetBytes

  def fold(
      op: WideColumnGroupOp,
      numbered: Array[(Long, Row)],
      fields: Vector[ColumnField],
      conf: EngineConfig,
      metrics: MetricsSink,
      queryId: String,
      release: () => Unit = () => (),
  ): Vector[(Long, Row)] =
    if !exceeds(numbered.length, fields.size, conf) then
      WideGroupFold.foldNumbered(op, numbered, fields)
    else if op.keys.isEmpty then spillGlobal(op, numbered, fields, conf, metrics, queryId, release)
    else spillKeyed(op, numbered, fields, conf, metrics, queryId, release)

  private def spillKeyed(
      op: WideColumnGroupOp,
      numbered: Array[(Long, Row)],
      fields: Vector[ColumnField],
      conf: EngineConfig,
      metrics: MetricsSink,
      queryId: String,
      release: () => Unit,
  ): Vector[(Long, Row)] =
    val estimated = retainedBytes(numbered.length, fields.size)
    val parts = splitCount(numbered.length, estimated, conf)
    val directory = SpillStore.directory(conf)
    SpillPublish.using("group") {
      SpillStore.withSpill(directory, conf.spillMaxFiles, conf.spillMaxBytes) { store =>
        val pieces =
          writeSplit(
            store,
            numbered,
            fields,
            op.keys,
            parts,
            parentWidth = 0,
            conf,
            metrics,
            queryId,
          )
        release()
        foldPieces(store, pieces, op, fields, parts, depth = 1, conf, metrics, queryId)
      }
    }

  private def spillGlobal(
      op: WideColumnGroupOp,
      numbered: Array[(Long, Row)],
      fields: Vector[ColumnField],
      conf: EngineConfig,
      metrics: MetricsSink,
      queryId: String,
      release: () => Unit,
  ): Vector[(Long, Row)] =
    if !mergable(op.measures) then
      val result = WideGroupFold.foldNumbered(op, numbered, fields)
      release()
      result
    else
      val directory = SpillStore.directory(conf)
      SpillPublish.using("group") {
        SpillStore.withSpill(directory, conf.spillMaxFiles, conf.spillMaxBytes) { store =>
          val piece = writeGlobal(store, numbered, fields, conf, metrics, queryId)
          release()
          piece match
            case None => WideGroupFold.foldNumbered(op, Array.empty[(Long, Row)], fields)
            case Some(written) => streamFold(written, op, fields)
        }
      }

  private def writeGlobal(
      store: SpillStore,
      numbered: Array[(Long, Row)],
      fields: Vector[ColumnField],
      conf: EngineConfig,
      metrics: MetricsSink,
      queryId: String,
  ): Option[Piece] =
    val batchSize = math.max(chunkRows(fields.size, conf), 1)
    var writer = Option.empty[SpillWriter]
    var i = 0
    while i < numbered.length do
      val end = math.min(i + batchSize, numbered.length)
      val batch = encode(numbered, i, end, fields)
      val current = writer.getOrElse {
        val opened = store.openWriter(batch.schema)
        writer = Some(opened)
        opened
      }
      current.write(batch)
      i = end
    finishWriter(writer, metrics, queryId)

  private def writeSplit(
      store: SpillStore,
      numbered: Array[(Long, Row)],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      parts: Int,
      parentWidth: Int,
      conf: EngineConfig,
      metrics: MetricsSink,
      queryId: String,
  ): Vector[Piece] =
    val writers = Array.fill(parts)(Option.empty[SpillWriter])
    val batchSize = math.max(conf.columnarBatchSize, 1)
    var i = 0
    while i < numbered.length do
      val end = math.min(i + batchSize, numbered.length)
      val morsel = encode(numbered, i, end, fields)
      val buckets =
        if parentWidth > 0 then partitionWithin(morsel, fields, keys, parentWidth, parts)
        else partitionMorsel(morsel, fields, keys, parts)
      writeBuckets(store, writers, buckets)
      i = end
    finishWriters(writers, metrics, queryId)

  private def writeWithin(
      store: SpillStore,
      piece: Piece,
      fields: Vector[ColumnField],
      keys: Vector[Int],
      parentWidth: Int,
      parts: Int,
      metrics: MetricsSink,
      queryId: String,
  ): Vector[Piece] =
    val writers = Array.fill(parts)(Option.empty[SpillWriter])
    val batches = piece.file.batches()
    try
      batches.foreach { batch =>
        if batch.length > 0 then
          val buckets = partitionWithin(batch, fields, keys, parentWidth, parts)
          writeBuckets(store, writers, buckets)
      }
    finally batches.close()
    finishWriters(writers, metrics, queryId)

  private def writeBuckets(
      store: SpillStore,
      writers: Array[Option[SpillWriter]],
      buckets: Vector[ColumnBatch],
  ): Unit =
    var p = 0
    while p < buckets.size do
      val bucket = buckets(p)
      if bucket.length > 0 then
        val writer = writers(p) match
          case Some(open) => open
          case None =>
            val opened = store.openWriter(bucket.schema)
            writers(p) = Some(opened)
            opened
        writer.write(bucket)
      p += 1

  private def finishWriters(
      writers: Array[Option[SpillWriter]],
      metrics: MetricsSink,
      queryId: String,
  ): Vector[Piece] =
    writers.iterator.flatMap(writer => finishWriter(writer, metrics, queryId)).toVector

  private def finishWriter(
      writer: Option[SpillWriter],
      metrics: MetricsSink,
      @scala.annotation.unused queryId: String,
  ): Option[Piece] =
    writer.flatMap { open =>
      val rows = open.rowCount
      open.finish().map { file =>
        val bytes = fileSize(file)
        metrics.spillPublished(bytes)
        Piece(file, rows)
      }
    }

  private def foldPieces(
      store: SpillStore,
      pieces: Vector[Piece],
      op: WideColumnGroupOp,
      fields: Vector[ColumnField],
      parentWidth: Int,
      depth: Int,
      conf: EngineConfig,
      metrics: MetricsSink,
      queryId: String,
  ): Vector[(Long, Row)] =
    pieces.iterator.flatMap { piece =>
      if !exceeds(piece.rows, fields.size, conf) then foldFile(piece, op, fields)
      else resplit(store, piece, op, fields, parentWidth, depth, conf, metrics, queryId)
    }.toVector

  private def resplit(
      store: SpillStore,
      piece: Piece,
      op: WideColumnGroupOp,
      fields: Vector[ColumnField],
      parentWidth: Int,
      depth: Int,
      conf: EngineConfig,
      metrics: MetricsSink,
      queryId: String,
  ): Vector[(Long, Row)] =
    val estimated = retainedBytes(piece.rows, fields.size)
    val parts = splitCount(piece.rows, estimated, conf)
    if depth >= MaxSplitDepth || parts <= 1 then streamOrRefuse(piece, op, fields)
    else
      val children =
        writeWithin(store, piece, fields, op.keys, parentWidth, parts, metrics, queryId)
      val parentRows = piece.rows
      piece.file.delete()
      val shrunk = children.exists(child => child.rows < parentRows) && children.size > 1
      if !shrunk then
        children.drop(1).foreach(_.file.delete())
        children.headOption match
          case None => Vector.empty[(Long, Row)]
          case Some(hot) => streamOrRefuse(hot, op, fields)
      else
        foldPieces(
          store,
          children,
          op,
          fields,
          parentWidth * parts,
          depth + 1,
          conf,
          metrics,
          queryId,
        )

  private def streamOrRefuse(
      piece: Piece,
      op: WideColumnGroupOp,
      fields: Vector[ColumnField],
  ): Vector[(Long, Row)] =
    if mergable(op.measures) then streamFold(piece, op, fields)
    else
      piece.file.delete()
      throw new SpillHotKeyException("spill cannot split hot key")

  private def foldFile(
      piece: Piece,
      op: WideColumnGroupOp,
      fields: Vector[ColumnField],
  ): Vector[(Long, Row)] =
    val batches = piece.file.batches()
    try
      val rows = batches.flatMap(batch => decode(batch, fields).iterator).toArray
      WideGroupFold.foldNumbered(op, rows, fields)
    finally
      batches.close()
      piece.file.delete()

  private def streamFold(
      piece: Piece,
      op: WideColumnGroupOp,
      fields: Vector[ColumnField],
  ): Vector[(Long, Row)] =
    val batches = piece.file.batches()
    try
      var acc = Vector.empty[(Long, Row)]
      batches.foreach { batch =>
        if batch.length > 0 then
          val folded = WideGroupFold.foldNumbered(op, decode(batch, fields).toArray, fields)
          acc = mergePartials(acc, folded, op, fields)
      }
      acc
    finally
      batches.close()
      piece.file.delete()

  private def partitionMorsel(
      batch: ColumnBatch,
      fields: Vector[ColumnField],
      keys: Vector[Int],
      parts: Int,
  ): Vector[ColumnBatch] =
    val n = math.max(parts, 1)
    keys match
      case Vector(ordinal) if scatterable(batch) =>
        fields.lift(ordinal).map(_.kind) match
          case Some(ColumnKind.Int32) =>
            HashExchange.partitionAll(Vector(batch), ordinal, n, 1, carryNullKeys = true)
          case Some(ColumnKind.Int64) =>
            HashExchange.partitionAllInt64(Vector(batch), ordinal, n, 1, carryNullKeys = true)
          case Some(ColumnKind.Utf8) =>
            HashExchange.partitionAllUtf8(Vector(batch), ordinal, n, 1, carryNullKeys = true)
          case _ => keyedBatches(batch, fields, keys, n, within = false, parentWidth = 1)
      case _ => keyedBatches(batch, fields, keys, n, within = false, parentWidth = 1)

  private def partitionWithin(
      batch: ColumnBatch,
      fields: Vector[ColumnField],
      keys: Vector[Int],
      parentWidth: Int,
      parts: Int,
  ): Vector[ColumnBatch] =
    val n = math.max(parts, 1)
    keys match
      case Vector(ordinal) if scatterable(batch) =>
        fields.lift(ordinal).map(_.kind) match
          case Some(ColumnKind.Int32) =>
            HashExchange.partitionAllWithin(
              Vector(batch),
              ordinal,
              parentWidth,
              n,
              1,
              carryNullKeys = true,
            )
          case Some(ColumnKind.Int64) =>
            HashExchange.partitionAllInt64Within(
              Vector(batch),
              ordinal,
              parentWidth,
              n,
              1,
              carryNullKeys = true,
            )
          case Some(ColumnKind.Utf8) =>
            HashExchange.partitionAllUtf8Within(
              Vector(batch),
              ordinal,
              parentWidth,
              n,
              1,
              carryNullKeys = true,
            )
          case _ => keyedBatches(batch, fields, keys, n, within = true, parentWidth)
      case _ => keyedBatches(batch, fields, keys, n, within = true, parentWidth)

  private def keyedBatches(
      batch: ColumnBatch,
      fields: Vector[ColumnField],
      keys: Vector[Int],
      parts: Int,
      within: Boolean,
      parentWidth: Int,
  ): Vector[ColumnBatch] =
    val rows = decode(batch, fields)
    val grouped = Array.fill(parts)(Vector.newBuilder[(Long, Row)])
    rows.foreach { case (at, row) =>
      val dest = destination(row, keys, parts, within, parentWidth)
      val _ = grouped(dest) += ((at, row))
    }
    grouped.iterator.map { builder =>
      val piece = builder.result()
      encode(piece.toArray, 0, piece.size, fields)
    }.toVector

  private def destination(
      row: Row,
      keys: Vector[Int],
      parts: Int,
      within: Boolean,
      parentWidth: Int,
  ): Int =
    val hashed = keyHash(row, keys)
    if within then Math.floorMod(Math.floorDiv(hashed, parentWidth), parts)
    else Math.floorMod(hashed, parts)

  private def keyHash(row: Row, keys: Vector[Int]): Int =
    if keys.isEmpty then 0
    else
      val cells = keys.map { ordinal =>
        row.cells.lift(ordinal) match
          case Some(Cell.Null) | None => None
          case Some(cell) => Some(WideKeys.cellValue(cell))
      }
      if cells.exists(_.isEmpty) then 0
      else
        val values = cells.collect { case Some(value) => value }
        values match
          case Vector(single) => single.hashCode()
          case many => many.hashCode()

  private def scatterable(batch: ColumnBatch): Boolean =
    batch.columns.forall {
      case _: Int32Column | _: Int64Column | _: Float64Column | _: Float32Column | _: BoolColumn |
          _: DictUtf8Column =>
        true
      case _ => false
    }

  private def encode(
      numbered: Array[(Long, Row)],
      from: Int,
      until: Int,
      fields: Vector[ColumnField],
  ): ColumnBatch =
    val rows = Vector.tabulate(until - from) { offset =>
      val (at, row) = numbered(from + offset)
      Row(fields :+ WideColumnExchange.SeenField, row.cells :+ Cell.Int64(at))
    }
    WideBatch.encode(WidePack.columns(rows, fields :+ WideColumnExchange.SeenField))

  private def decode(batch: ColumnBatch, fields: Vector[ColumnField]): Vector[(Long, Row)] =
    if batch.length == 0 then Vector.empty[(Long, Row)]
    else
      WideBatch
        .decode(batch, fields :+ WideColumnExchange.SeenField)
        .iterator
        .map { row =>
          val at = row.cells.lift(fields.size) match
            case Some(Cell.Int64(value)) => value
            case other =>
              throw new IllegalStateException(s"expected seen index, found $other")
          (at, Row(fields, row.cells.take(fields.size)))
        }
        .toVector

  private def chunkRows(width: Int, conf: EngineConfig): Int =
    val perRow = math.max(retainedBytes(1, width), 1L)
    val n = (math.max(conf.spillBudgetBytes, 1L) / perRow).toInt
    math.max(n, 1)

  private def splitCount(rows: Int, estimated: Long, conf: EngineConfig): Int =
    val room = math.max(1, conf.spillMaxFiles - 1)
    val cap = math.min(math.max(rows, 1), room)
    val quotient = math.max(
      0L,
      (estimated + math.max(conf.spillBudgetBytes, 1L) - 1L) / math.max(conf.spillBudgetBytes, 1L),
    )
    val splits = if quotient > Int.MaxValue.toLong then Int.MaxValue else quotient.toInt
    val wanted = if rows >= 2 then math.max(2, splits) else 1
    if wanted > cap then
      logger.warn(s"group spill splitCount capped at $cap files (wanted $wanted)")
    math.min(wanted, cap)

  private def mergable(measures: Vector[Measure]): Boolean =
    measures.forall {
      case Measure.Sum(_) | Measure.Min(_) | Measure.Max(_) | Measure.Present(_) => true
      case Measure.Distinct(_) => false
    }

  private def mergePartials(
      left: Vector[(Long, Row)],
      right: Vector[(Long, Row)],
      op: WideColumnGroupOp,
      fields: Vector[ColumnField],
  ): Vector[(Long, Row)] =
    if left.isEmpty then right
    else if right.isEmpty then left
    else
      val out = GroupShape.output(fields, op.keys, op.measures).getOrElse {
        throw new IllegalStateException("group spill has no output schema")
      }
      val acc = scala.collection.mutable.LinkedHashMap.empty[Vector[Cell], (Long, Row)]
      def put(at: Long, row: Row): Unit =
        val key = row.cells.take(op.keys.length)
        acc.get(key) match
          case None => acc.update(key, (at, row))
          case Some((seen, existing)) =>
            acc.update(key, (math.min(seen, at), combine(existing, row, out, op)))
      left.foreach { case (at, row) => put(at, row) }
      right.foreach { case (at, row) => put(at, row) }
      acc.values.toVector.sortBy(_._1)

  private def combine(
      left: Row,
      right: Row,
      out: Vector[ColumnField],
      op: WideColumnGroupOp,
  ): Row =
    val cells = out.zipWithIndex.map { (_, ordinal) =>
      val a = left.cells.lift(ordinal).getOrElse(Cell.Null)
      val b = right.cells.lift(ordinal).getOrElse(Cell.Null)
      if ordinal < op.keys.length then a
      else
        val slot = ordinal - op.keys.length
        if slot == 0 then add(a, b)
        else
          val index = slot - 1
          if index < 0 || index >= op.measures.length then
            throw new IllegalStateException(s"measure ordinal $ordinal is not in the group output")
          op.measures(index) match
            case Measure.Sum(_) | Measure.Present(_) => add(a, b)
            case Measure.Min(_) => least(a, b)
            case Measure.Max(_) => most(a, b)
            case Measure.Distinct(_) =>
              throw new IllegalStateException("cannot merge Distinct partials")
    }
    Row(out, cells)

  private def add(left: Cell, right: Cell): Cell = (left, right) match
    case (Cell.Null, other) => other
    case (other, Cell.Null) => other
    case (Cell.Int64(a), Cell.Int64(b)) => Cell.Int64(Math.addExact(a, b))
    case (Cell.Float64(a), Cell.Float64(b)) => Cell.Float64(a + b)
    case (Cell.Decimal(p, s, a), Cell.Decimal(_, _, b)) =>
      val total =
        try Math.addExact(a, b)
        catch case _: ArithmeticException => refuseDecimal()
      if !DecimalRules.fits(total, DecimalRules.MaxPrecision) then refuseDecimal()
      Cell.Decimal(p, s, total)
    case other =>
      throw new IllegalStateException(s"cannot add $other")

  private def refuseDecimal(): Nothing =
    throw new IllegalArgumentException(
      s"decimal value does not fit precision ${DecimalRules.MaxPrecision}",
    )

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
    case (Cell.Decimal(_, s1, a), Cell.Decimal(_, s2, b)) =>
      if DecimalRules.compare(a, s1, b, s2) <= 0 then left else right
    case (Cell.Date(a), Cell.Date(b)) => if a <= b then left else right
    case (Cell.Timestamp(a), Cell.Timestamp(b)) => if a <= b then left else right
    case (Cell.Time(a), Cell.Time(b)) => if a <= b then left else right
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
    case (Cell.Decimal(_, s1, a), Cell.Decimal(_, s2, b)) =>
      if DecimalRules.compare(a, s1, b, s2) >= 0 then left else right
    case (Cell.Date(a), Cell.Date(b)) => if a >= b then left else right
    case (Cell.Timestamp(a), Cell.Timestamp(b)) => if a >= b then left else right
    case (Cell.Time(a), Cell.Time(b)) => if a >= b then left else right
    case other =>
      throw new IllegalStateException(s"cannot take max of $other")

  private def fileSize(file: SpillFile): Long =
    val path = file.location
    if java.nio.file.Files.exists(path) then java.nio.file.Files.size(path) else 0L
