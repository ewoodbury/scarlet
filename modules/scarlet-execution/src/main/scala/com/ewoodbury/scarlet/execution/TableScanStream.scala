package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong, AtomicReference}

import com.ewoodbury.scarlet.columnar.internal.RuntimeFilter.JoinFilter
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * The lazy streamed cursor behind a bound [[Plan.TableScan]], and batch alignment into wide
 * columns.
 */
private[execution] object TableScanStream:

  private[execution] final class ScanPartitions(
      val schema: Vector[ColumnField],
      private val source: TableSource,
      val projection: Option[Vector[String]],
      private val limit: Option[Long],
      private val basePredicate: Option[TablePredicate],
      private val compares: Vector[ScanColumnCompare],
      input: TableScanRun.InputRows,
      val tests: Vector[ScanTest] = Vector.empty,
  ) extends StreamedPartitions:
    private val closed = new AtomicBoolean(false)
    private val claimed = new AtomicBoolean(false)
    private val finished = new AtomicBoolean(false)
    private val rows = new AtomicLong(0L)
    private val pending = new AtomicReference[Option[Partition[Row]]](None)
    private val cursor = new AtomicReference[Option[ColumnarCursor]](None)
    private val runtime = new AtomicReference[Vector[TableScanRun.ScanRuntimeFilter]](Vector.empty)
    private val replay = new AtomicReference[Option[(Vector[WideColumns], Int)]](None)
    private val populating = new AtomicReference[Boolean](false)
    private val fallback = new AtomicReference[Boolean](false)
    private val skip = new AtomicLong(0L)
    private val alignment = new TableScanStream.Alignment(schema, projection)
    def footerRows: Option[Long] = TableScanFooter.footerRows(source)
    def footerRange(column: Int): Option[(Double, Double)] =
      schema.lift(column).flatMap { field =>
        TableScanFooter.footerRange(source, source.schema.indexWhere(_.name == field.name))
      }
    def footerSpread(column: Int): Option[Double] =
      schema.lift(column).flatMap { field =>
        TableScanFooter.footerSpread(source, source.schema.indexWhere(_.name == field.name))
      }

    def canFoldChunks: Boolean =
      limit.isEmpty &&
        !closed.get() &&
        !finished.get() &&
        cursor.get().isEmpty &&
        QueryOptions.current.maxInputRows.isEmpty &&
        source.isInstanceOf[ChunkedTableSource]

    /** Whether the footer says that no row of `column` is null. */
    def neverNull(column: Int): Boolean =
      schema.lift(column).exists { field =>
        val at = source.schema.indexWhere(_.name == field.name)
        footerRows.exists(rows => TableScanFooter.footerPresent(source, at).contains(rows))
      }

    /** Reads only the columns `names`, which are some of [[projection]]. */
    def foldChunks[S](
        names: Vector[String],
        workers: Int,
        newState: () => S,
        consume: (S, Vector[WideInput], ChunkSpan) => Boolean,
    ): Option[Vector[S]] =
      source match
        case chunked: ChunkedTableSource
            if limit.isEmpty && !closed.get() && !finished.get() &&
              cursor.get().isEmpty && QueryOptions.current.maxInputRows.isEmpty =>
          if !claimed.compareAndSet(false, true) then
            throw new IllegalStateException("a table scan can be read only once")
          val totalRows = new AtomicLong(0L)
          val activeBlooms = blooms
          try
            val states = chunked.foldChunks(
              Some(names),
              combinedPredicate(),
              activeBlooms.map(_._1),
              activeBlooms.map(_._2),
              compares,
              workers,
              newState,
              (state, cols, span) => {
                val _ = totalRows.addAndGet(span.rows.toLong)
                consume(state, cols, span)
              },
            )
            val seen = totalRows.get()
            rows.addAndGet(seen)
            input.add(seen)
            finished.set(true)
            close()
            Some(states)
          catch
            case error =>
              finished.set(true)
              try close()
              catch case closing => error.addSuppressed(closing)
              throw error
        case _ => None

    /**
     * Lets the chunks be read once more, when what [[foldChunks]] made of all of them is thrown
     * away. The rows count once.
     */
    def readAgain(): Unit =
      input.add(-rows.getAndSet(0L))
      finished.set(false)
      closed.set(false)
      claimed.set(false)

    /** Whether `other` gives the same rows. Neither may have been read or given a filter. */
    def sameRows(other: ScanPartitions): Boolean =
      (source eq other.source) && schema == other.schema && projection == other.projection &&
        limit == other.limit && basePredicate == other.basePredicate &&
        compares == other.compares && tests == other.tests && runtime.get().isEmpty &&
        other.runtime.get().isEmpty

    def install(filter: JoinFilter, columnName: String): Boolean =
      if closed.get() || finished.get() || cursor.get().isDefined then false
      else
        // The join next to the scan comes last. It is the one the plan put first.
        val _ = runtime.updateAndGet(TableScanRun.ScanRuntimeFilter(filter, columnName) +: _)
        true

    /** The bloom of the first runtime filter, carrying those of the others, and its column. */
    private def blooms: Option[(ScanBloom, String)] =
      val found = runtime.get().map(entry => (entry.columnName, entry.filter.scanBloom))
      found.headOption.map((name, first) => (first.and(found.drop(1)), name))

    override def close(): Unit =
      if closed.compareAndSet(false, true) then cursor.getAndSet(None).foreach(_.close())

    private def ensureCursor(): Option[ColumnarCursor] =
      cursor.get() match
        case Some(opened) => Some(opened)
        case None =>
          if closed.get() then None
          else
            val opened = blooms match
              case Some((bloom, column)) =>
                source match
                  case bloomSource: BloomTableSource =>
                    bloomSource.scanFiltered(
                      projection,
                      limit,
                      combinedPredicate(),
                      Some(bloom),
                      Some(column),
                      compares,
                    )
                  case _ => openWithCompares()
              case None => openWithCompares()
            cursor.set(Some(opened))
            if closed.get() then
              cursor.getAndSet(None).foreach(_.close())
              None
            else Some(opened)

    private def openWithCompares(): ColumnarCursor = source match
      case compareSource: ColumnCompareSource if compares.nonEmpty =>
        compareSource.scanWithCompares(projection, limit, combinedPredicate(), compares)
      case _ => source.scan(projection, limit, combinedPredicate())

    private def combinedPredicate(): Option[TablePredicate] =
      val runtimePredicate = runtime
        .get()
        .flatMap(entry => entry.filter.tablePredicate(entry.columnName))
        .reduceOption(TablePredicate.And(_, _))
      (basePredicate, runtimePredicate) match
        case (Some(left), Some(right)) => Some(TablePredicate.And(left, right))
        case (Some(one), None) => Some(one)
        case (None, Some(one)) => Some(one)
        case (None, None) => None

    override def knownSize: Int = -1

    override def length: Int = iterator.toVector.length

    override def apply(index: Int): Partition[Row] = iterator.drop(index).next()

    override def iterator: Iterator[Partition[Row]] =
      if !claimed.compareAndSet(false, true) then
        throw new IllegalStateException("a table scan can be read only once")
      new Iterator[Partition[Row]]:
        def hasNext: Boolean =
          pending.get() match
            case Some(_) => true
            case None =>
              pull() match
                case Some(part) =>
                  pending.set(Some(part))
                  true
                case None => false

        def next(): Partition[Row] =
          if !hasNext then throw new NoSuchElementException("table scan has no more batches")
          else
            pending.getAndSet(None) match
              case Some(part) => part
              case None => throw new NoSuchElementException("table scan has no more batches")

    private def cacheable: Boolean =
      limit.isEmpty && runtime.get().isEmpty && input.shared(source, decodeKey)

    private lazy val decodeKey: TableScanRun.DecodeKey =
      TableScanRun.DecodeKey(schema, projection, basePredicate, compares)

    /** Whether this gives the batches of `other` for `key`. */
    private[execution] def reads(other: TableSource, key: TableScanRun.DecodeKey): Boolean =
      (source eq other) && limit.isEmpty && decodeKey == key

    private def pull(): Option[Partition[Row]] =
      if finished.get() || closed.get() then None
      else if limit.exists(rows.get() >= _) then
        close()
        None
      // Replay only from the first batch. A scan that already decoded from its own
      // cursor must not attach: those rows would be returned again, and a finished
      // cache would then hide the rest of the file.
      else if !fallback.get() && !populating.get() && (replay.get().isDefined ||
          (cacheable && cursor.get().isEmpty && input.decodeReplay(source, decodeKey).isDefined))
      then
        replay.get() match
          case Some((batches, at)) =>
            if at >= batches.length then
              input.decodeReplay(source, decodeKey) match
                case Some((refreshed, _)) if refreshed.length > at =>
                  replay.set(Some((refreshed, at)))
                  pull()
                case Some((_, true)) =>
                  val _ = finished.set(true)
                  close()
                  None
                case _ =>
                  // The populating scan is still running: replay what it stored, then decode
                  // only the remainder from this scan's own cursor.
                  fallback.set(true)
                  replay.set(None)
                  skip.set(at.toLong)
                  pull()
            else
              val batch = batches
                .lift(at)
                .getOrElse(throw new NoSuchElementException("cached batch missing"))
              val kept = batch.slice(0, batch.length)
              input.add(kept.length.toLong)
              val _ = rows.addAndGet(kept.length.toLong)
              replay.set(Some((batches, at + 1)))
              Some(Partition(kept))
          case None =>
            input.decodeReplay(source, decodeKey) match
              case Some((batches, _)) =>
                replay.set(Some((batches, 0)))
                pull()
              case None =>
                // The cache was dropped since the check above, so this scan reads all itself.
                fallback.set(true)
                pull()
      else
        try
          CancellationToken.checkCurrent()
          if cacheable && !populating.get() then
            populating.set(input.beginDecode(source, decodeKey))
          ensureCursor() match
            case None =>
              if populating.get() then input.completeDecode(source, decodeKey)
              val _ = finished.set(true)
              close()
              None
            case Some(active) =>
              if !active.hasNext then
                if populating.get() then input.completeDecode(source, decodeKey)
                val _ = finished.set(true)
                close()
                None
              else if skip.get() > 0L then
                // Discard the batches this scan already replayed from the cache, so the
                // remainder decoded here starts after them instead of repeating them.
                val _ = active.next()
                val _ = skip.addAndGet(-1L)
                pull()
              else
                val aligned = alignment.align(active.next())
                if populating.get() && !input.storeDecoded(source, decodeKey, aligned) then
                  populating.set(false)
                input.add(aligned.length.toLong)
                val room = limit match
                  case Some(cap) =>
                    val left = cap - rows.get()
                    if left <= 0L then 0
                    else if left >= aligned.length.toLong then aligned.length
                    else left.toInt
                  case None => aligned.length
                if room <= 0 then
                  val _ = finished.set(true)
                  close()
                  None
                else
                  val kept =
                    if room < aligned.length then aligned.slice(0, room) else aligned
                  val total = rows.addAndGet(kept.length.toLong)
                  if limit.exists(total >= _) then
                    val _ = finished.set(true)
                    close()
                  Some(Partition(kept))
        catch
          case error =>
            if populating.get() then input.abortDecode(source, decodeKey)
            try close()
            catch case closing => error.addSuppressed(closing)
            throw error

  /** The column matching of one scan, resolved once for every batch the scan yields. */
  private[execution] final class Alignment(
      schema: Vector[ColumnField],
      projection: Option[Vector[String]],
  ):
    private val names: Vector[String] = projection.getOrElse(schema.map(_.name))
    private val byName: Map[String, Int] = names.zipWithIndex.toMap
    private val slots: Array[Int] = schema.map(field => byName.getOrElse(field.name, -1)).toArray
    private val fields: Vector[ColumnField] = schema

    @SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.SeqApply"))
    def align(batch: ColumnarBatch): WideColumns =
      val found = batch.fields
      if found.length != names.length then fail(found)
      var ordinal = 0
      while ordinal < names.length do
        if found(ordinal).name != names(ordinal) then fail(found)
        ordinal += 1
      val inputs = new Array[Option[WideInput]](fields.length)
      ordinal = 0
      while ordinal < fields.length do
        val column = slots(ordinal)
        if column < 0 then inputs(ordinal) = None
        else
          val field = fields(ordinal)
          val actual = found(column)
          if actual.kind != field.kind then
            throw ScarletFailure.user(
              s"column ${field.name} is ${actual.kind}, expected ${field.kind}",
            )
          inputs(ordinal) = Some(
            ScanInputs
              .owned(field, batch, column)
              .orElse(WideInput.fromBatch(field, batch, column))
              .getOrElse(WideInput.ofCells(field, cellsOf(batch, column))),
          )
        ordinal += 1
      WideColumns.ofRead(fields, batch.length, inputs.toVector)

    private def fail(found: Vector[ColumnField]): Nothing =
      throw ScarletFailure.user(
        s"scan returned columns ${found.map(_.name).mkString(", ")}, expected ${names.mkString(", ")}",
      )

  private[execution] def align(
      schema: Vector[ColumnField],
      projection: Option[Vector[String]],
      batch: ColumnarBatch,
  ): WideColumns =
    new Alignment(schema, projection).align(batch)

  private[execution] def columnField(fields: Vector[ColumnField], ordinal: Int): ColumnField =
    fields.lift(ordinal) match
      case Some(field) => field
      case None =>
        throw ScarletFailure.user(s"column $ordinal is not in the batch")

  private[execution] def cellsOf(batch: ColumnarBatch, ordinal: Int): Vector[Cell] =
    def cells[A](values: Array[A], present: Array[Boolean])(build: A => Cell): Vector[Cell] =
      Vector.tabulate(batch.length) { row =>
        if row >= present.length || !present(row) then Cell.Null else build(values(row))
      }
    BatchAccess.column(batch, ordinal) match
      case found: WideInt32 => cells(found.values, found.present)(Cell.Int32.apply)
      case found: WideInt64 =>
        val precision = batch.fields.lift(ordinal).map(_.kind) match
          case Some(ColumnKind.Decimal(p, s)) => (p, s)
          case _ => (0, 0)
        if precision._1 == 0 then cells(found.values, found.present)(Cell.Int64.apply)
        else
          val (p, s) = precision
          cells(found.values, found.present)(value => Cell.Decimal(p, s, value))
      case found: WideInt128 => Vector.tabulate(batch.length)(found.cell)
      case found: WideFloat64 => cells(found.values, found.present)(Cell.Float64.apply)
      case found: WideFloat32 => cells(found.values, found.present)(Cell.Float32.apply)
      case found: WideBool => cells(found.values, found.present)(Cell.Bool.apply)
      case found: WideUtf8 => cells(found.values, found.present)(Cell.Utf8.apply)
      case found: WideDate => cells(found.values, found.present)(Cell.Date.apply)
      case found: WideTimestamp => cells(found.values, found.present)(Cell.Timestamp.apply)
      case found: WideTime => cells(found.values, found.present)(Cell.Time.apply)
      case found: WideBinary => cells(found.values, found.present)(Cell.Binary.apply)
      case found: WideNested => Vector.tabulate(batch.length)(found.cell)
      case found: WideUuid =>
        val msbs = found.msbs
        val lssbs = found.lssbs
        val present = found.present
        Vector.tabulate(batch.length) { row =>
          if row >= present.length || !present(row) then Cell.Null
          else Cell.Uuid(msbs(row), lssbs(row))
        }
