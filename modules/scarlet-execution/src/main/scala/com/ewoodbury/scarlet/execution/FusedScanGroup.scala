package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters.*

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Fuses a chunked Parquet scan with narrow filter/compute/project steps and partial aggregation
 * directly inside the parallel Parquet decode workers (Audit 3 item 2).
 *
 * Each decode worker receives 4096-row surviving chunks and runs [[NarrowPipeline.run]] in L1/L2
 * cache without materializing whole row-group batches. For ungrouped or low-cardinality keyed
 * groups (decided via [[LocalGroup.shrinks]] on the first sample), workers fold chunks into
 * bounded per-worker partial tables and merge them with [[WideUngrouped]] /
 * [[ColumnGroup.finishPartials]]. For high-cardinality keyed groups where local pre-aggregation
 * would build dozens of nearly full hash tables only to re-hash them in the final exchange (e.g.
 * TPC-H Q18, Q20, ClickBench Q39), workers skip local pre-aggregation and pass coalesced
 * post-pipeline batches straight to [[ColumnGroup.exchangeDirect]]. When such a key follows the
 * order of the file, as `l_orderkey` does, each worker folds its own row groups whole and
 * [[ClusteredGroup]] merges only the keys that two of them share.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.SeqApply",
  ),
)
private[execution] object FusedScanGroup:

  /** Rows accumulated per worker before folding into a partial group table or coalescing. */
  private val FlushRows = 65536

  /** Rows that a worker hands over at once when groups of the query do not wait for its end. */
  private val ShedRows = 131072

  /** A worker keeps one open table while it has at most this many groups. */
  private val OpenGroups = 4096

  /** Rows accumulated on the first worker before sampling key shrinkage for keyed groups. */
  private val SampleRows = 16384

  /** Up to this many rows, a fold per worker is worth it when keys repeat a few times. */
  private val MergedRows = 32768

  /**
   * Collapse accumulated partials on a worker once this many low-cardinality partials build up.
   */
  private val CollapseCount = 16

  /** Maximum total partial rows on a worker to trigger an intermediate collapse. */
  private val MaxCollapseRows = 16384

  /** The mean chunk an exchange reads as it is. */
  private val WholeChunkRows = 1024

  /** Rows of the file in one chunk a worker is handed, before any filter. */
  private val ChunkRows = 4096

  private val ModeUndecided = 0
  private val ModeLocal = 1
  private val ModeDirect = 2
  private val ModeClustered = 3

  private val fusedRuns = new AtomicInteger(0)
  private val directExchangeRuns = new AtomicInteger(0)
  private val clusteredRuns = new AtomicInteger(0)
  private val cutRuns = new AtomicInteger(0)
  private val repeatedRuns = new AtomicInteger(0)

  private[execution] def fusedRunsForTest: Int = fusedRuns.get()

  private[execution] def directExchangeRunsForTest: Int = directExchangeRuns.get()

  private[execution] def clusteredRunsForTest: Int = clusteredRuns.get()

  /** Runs that dropped groups as they read, and those of them that had to start again. */
  private[execution] def cutRunsForTest: (Int, Int) = (cutRuns.get(), repeatedRuns.get())

  private[execution] def resetFusedRunsForTest(): Unit =
    cutRuns.set(0)
    repeatedRuns.set(0)
    clusteredRuns.set(0)
    fusedRuns.set(0)
    directExchangeRuns.set(0)

  /** Groups the scan's rows. Groups that the filters in `after` drop may be left out. */
  def foldGroupList(
      scan: PhysicalOp.Scan,
      steps: Vector[Executor.Step],
      keys: Vector[Int],
      measures: Vector[Measure],
      after: Vector[Executor.Piece],
      query: QueryContext,
  ): Option[(Int, Seq[Partition[WideColumnExchange.ColumnSlice]])] =
    countingKeys(scan, steps, keys, measures) match
      case Some((counted, fields)) =>
        foldCut(scan, steps, keys, counted, after, query).map {
          case (used, groups: SplitGroups) => (used, groups.named(fields))
          case (used, parts) =>
            (
              used,
              parts.map { part =>
                Partition(WideColumnExchange.slicesOf(part).map(_.copy(fields = fields)))
              },
            )
        }
      case None => foldCut(scan, steps, keys, measures, after, query)

  /**
   * The measures with each count of a column that is never null turned into a count of a key that
   * is never null, and the fields the group gives. The two counts are equal, and the column does
   * not have to be read or moved. None when there is nothing to turn.
   */
  private def countingKeys(
      scan: PhysicalOp.Scan,
      steps: Vector[Executor.Step],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Option[(Vector[Measure], Vector[ColumnField])] =
    scan.partitions match
      case sp: TableScanStream.ScanPartitions =>
        def full(at: Int): Boolean =
          ScanCut.source(steps, sp.schema.size, at).exists(sp.neverNull)
        val counts = measures.exists {
          case Measure.Present(at) => !keys.contains(at)
          case _ => false
        }
        for
          key <- if counts then keys.find(full) else None
          counted = measures.map {
            case Measure.Present(at) if !keys.contains(at) && full(at) => Measure.Present(key)
            case other => other
          }
          if counted != measures
          fields = ChunkPipe.of(sp.schema).narrow(steps).fields
          before <- GroupShape.output(fields, keys, measures)
          after <- GroupShape.output(fields, keys, counted)
          if before.map(_.kind) == after.map(_.kind)
        yield (counted, before)
      case _ => None

  private def foldCut(
      scan: PhysicalOp.Scan,
      steps: Vector[Executor.Step],
      keys: Vector[Int],
      measures: Vector[Measure],
      after: Vector[Executor.Piece],
      query: QueryContext,
  ): Option[(Int, Seq[Partition[WideColumnExchange.ColumnSlice]])] =
    cutFor(scan, steps, keys ++ measures.map(_.source)) match
      case Some(ScanCut(fields, moved, at)) =>
        foldGroupList(scan, fields, moved, keys.map(at), measures.map(_.moved(at)), after, query)
      case None =>
        schemaOf(scan).flatMap(foldGroupList(scan, _, steps, keys, measures, after, query))

  private def schemaOf(scan: PhysicalOp.Scan): Option[Vector[ColumnField]] =
    scan.partitions match
      case sp: TableScanStream.ScanPartitions => Some(sp.schema)
      case _ => None

  /** The scan's read columns and `steps` over them, when the output columns `used` are there. */
  private def cutFor(
      scan: PhysicalOp.Scan,
      steps: Vector[Executor.Step],
      used: Vector[Int],
  ): Option[ScanCut] =
    scan.partitions match
      case sp: TableScanStream.ScanPartitions =>
        ScanCut.of(sp.schema, sp.projection, steps, used)
      case _ => None

  private def foldGroupList(
      scan: PhysicalOp.Scan,
      schema: Vector[ColumnField],
      steps: Vector[Executor.Step],
      keys: Vector[Int],
      measures: Vector[Measure],
      after: Vector[Executor.Piece],
      query: QueryContext,
  ): Option[(Int, Seq[Partition[WideColumnExchange.ColumnSlice]])] =
    foldPiped(scan, ChunkPipe.of(schema).narrow(steps), keys, measures, after, query)

  /** Groups what `pipe` makes of the scan's rows. */
  def foldPiped(
      scan: PhysicalOp.Scan,
      pipe: ChunkPipe,
      keys: Vector[Int],
      measures: Vector[Measure],
      after: Vector[Executor.Piece],
      query: QueryContext,
  ): Option[(Int, Seq[Partition[WideColumnExchange.ColumnSlice]])] =
    runFused(scan, pipe, keys, _ => measures, after, query) { (batches, fields) =>
      val ungrouped =
        if keys.isEmpty then WideUngrouped.aggregate(batches, fields, measures) else None
      ungrouped
        .orElse(WideGroup.listed(batches, fields, keys, measures))
        .getOrElse(WideGroupList.aggregate(batches, fields, keys, measures))
    }

  def foldClassicGroup(
      scan: PhysicalOp.Scan,
      steps: Vector[Executor.Step],
      key: Int,
      measure: Int,
      key2: Option[Int],
      textMin: Option[Int],
      after: Vector[Executor.Piece],
      query: QueryContext,
  ): Option[(Int, Seq[Partition[WideColumnExchange.ColumnSlice]])] =
    val cut = cutFor(scan, steps, Vector(key, measure) ++ key2 ++ textMin)
    cut match
      case Some(ScanCut(fields, moved, at)) =>
        foldClassicGroup(
          scan,
          fields,
          moved,
          at(key),
          at(measure),
          key2.map(at),
          textMin.map(at),
          after,
          query,
        )
      case None =>
        schemaOf(scan).flatMap(
          foldClassicGroup(scan, _, steps, key, measure, key2, textMin, after, query),
        )

  private def foldClassicGroup(
      scan: PhysicalOp.Scan,
      schema: Vector[ColumnField],
      steps: Vector[Executor.Step],
      key: Int,
      measure: Int,
      key2: Option[Int],
      textMin: Option[Int],
      after: Vector[Executor.Piece],
      query: QueryContext,
  ): Option[(Int, Seq[Partition[WideColumnExchange.ColumnSlice]])] =
    foldPipedClassic(
      scan,
      ChunkPipe.of(schema).narrow(steps),
      key,
      measure,
      key2,
      textMin,
      after,
      query,
    )

  /** [[foldPiped]] for the one-measure group. */
  def foldPipedClassic(
      scan: PhysicalOp.Scan,
      pipe: ChunkPipe,
      key: Int,
      measure: Int,
      key2: Option[Int],
      textMin: Option[Int],
      after: Vector[Executor.Piece],
      query: QueryContext,
  ): Option[(Int, Seq[Partition[WideColumnExchange.ColumnSlice]])] =
    val keys = Vector(key) ++ key2.toVector
    def measuresOf(fields: Vector[ColumnField]): Vector[Measure] =
      ColumnSpill.classicMeasures(fields, measure, None, textMin)
    runFused(scan, pipe, keys, measuresOf, after, query) { (batches, fields) =>
      WideGroup.aggregate(batches, fields, key, measure, key2, None, textMin)
    }

  private def runFused(
      scan: PhysicalOp.Scan,
      pipe: ChunkPipe,
      keys: Vector[Int],
      measuresOf: Vector[ColumnField] => Vector[Measure],
      after: Vector[Executor.Piece],
      query: QueryContext,
      cuts: Boolean = true,
  )(
      fold: (Seq[ColumnBatch], Vector[ColumnField]) => (Vector[ColumnField], ColumnBatch),
  ): Option[(Int, Seq[Partition[WideColumnExchange.ColumnSlice]])] =
    scan.partitions match
      case sp: TableScanStream.ScanPartitions if sp.canFoldChunks =>
        val (schema, postFields) = (pipe.from, pipe.fields)
        val measures = measuresOf(postFields)
        val having = Executor.leadingFilters(after)
        if !eligible(postFields, keys, measures) then None
        else
          val aligned = new ScanAlign(schema, sp)
          // Float addition is not associative, so an ordered float sum folds its surviving
          // chunks in file order. Decode and narrow steps still run on the normal number of
          // workers; each ordered batch is tagged with its (row group, chunk) position and the
          // single fold at the end replays them in position order. Keyed float sums stay on
          // the unfused path.
          val ordered = keys.isEmpty && measures.exists(floatSum(postFields, _))
          val par = math.max(query.conf.threadPoolSize, 1)
          val merge = LocalGroup.mergeOf(keys.size, measures)
          val mode = new AtomicInteger(if keys.isEmpty then ModeLocal else ModeUndecided)
          val modeLock = new Object
          // The place among the keys of the one that rows are in order of, once the groups that
          // `having` drops are dropped as each partial table is made. It is set before the mode.
          val cutKey = new AtomicInteger(-1)

          // Rows can follow a key for a while and then start over, as users do within each day of
          // a log. The footer tells that apart from a key the whole file is ordered by.
          def followsFile(sampleBatches: Vector[ColumnBatch], positions: Vector[Long]): Boolean =
            // The filters may have dropped most rows of these chunks, and whole chunks between.
            val read = positions
              .groupMap(_ >>> 32)(_ & 0xffffffffL)
              .valuesIterator
              .map { chunks =>
                val first = chunks.foldLeft(Long.MaxValue)(math.min(_, _))
                (chunks.foldLeft(first)(math.max(_, _)) - first + 1L) * ChunkRows.toLong
              }
              .sum
            ClusteredGroup.key(sampleBatches, keys).exists { at =>
              val whole = for
                field <- postFields.lift(at)
                column = sp.schema.indexWhere(_.name == field.name)
                spread <- sp.footerSpread(column)
                if spread <= ClusteredGroup.MaxSpread
                (low, high) <- sp.footerRange(column)
                rows <- sp.footerRows
              yield (high - low + 1.0, rows)
              whole.exists((span, rows) =>
                ClusteredGroup.follows(sampleBatches, at, read, span, rows),
              )
            }

          val spills = query.memory.enabled && keys.nonEmpty

          def decideMode(
              sampleBatches: Vector[ColumnBatch],
              sampleRows: Int,
              positions: Vector[Long],
          ): Int =
            val current = mode.get()
            if current != ModeUndecided then current
            else
              modeLock.synchronized {
                val again = mode.get()
                if again != ModeUndecided then again
                else
                  val chosen =
                    if LocalGroup.shrinks(sampleBatches, keys, sampleRows, par) then ModeLocal
                    else if followsFile(sampleBatches, positions) then
                      if cuts && having.nonEmpty && !spills then
                        ClusteredGroup
                          .key(sampleBatches, keys)
                          .filter(ClusteredGroup.inOrder(sampleBatches, _))
                          .foreach(at => cutKey.set(keys.indexOf(at)))
                      ModeClustered
                    else if LocalGroup.repeatsNearby(sampleBatches, keys) then ModeClustered
                    else ModeDirect
                  mode.set(chosen)
                  chosen
              }

          // What the workers cannot keep in memory when spilling is on.
          lazy val partialFields = fold(Seq(ColumnSlices.empty(postFields)), postFields)._1
          lazy val follow = GroupSpill.plan(partialFields, after, keys.size)
          def foldRaw(rows: Vector[ColumnBatch]): ColumnBatch = fold(rows, postFields)._2
          val spill =
            new GroupSpill(
              keys.size,
              mergePartialBatches(_, partialFields, merge),
              groups => GroupSpill.runPlan(follow, groups),
              query,
            )
          val trackedAccs = new java.util.concurrent.ConcurrentLinkedQueue[WorkerAcc]()

          final class WorkerAcc:
            private val align = aligned.open()
            val pending = new ArrayBuffer[ColumnBatch](16)
            // The first and the last chunk of the file in each pending batch.
            val pendingPositions = new ArrayBuffer[Long](16)
            private val pendingEnds = new ArrayBuffer[Long](16)
            // The table each batch goes into at once, while the CPU cache still holds the batch.
            private var open = if keys.isEmpty && !ordered then openTable() else None
            private var openRows = 0L
            private var opened = keys.isEmpty
            var pendingRows: Int = 0
            var pendingGroup: Int = -1
            private val pipeline = pipe.open()
            val partials = new ArrayBuffer[ColumnBatch](8)
            var partialRows: Int = 0
            val rawBatches = new ArrayBuffer[ColumnBatch](8)
            var rawRows: Int = 0
            var outFields: Vector[ColumnField] = Vector.empty
            // The keys that each partial table had before it was cut.
            val ranges = new ArrayBuffer[KeyRanges.Range](8)
            private val reserved = new SpillReservation(query.memory)
            private val pendingHeld = new HeldBytes(pipe.held)
            private val rawHeld = new HeldBytes(pipe.held)
            private val partialHeld = new HeldBytes(pipe.held)

            private var shedding = false

            private def updateReservation(): Unit =
              if !shedding then
                // Once one worker had to hand over its rows, all do so early: groups that are
                // merged as they come take less room than rows that wait.
                if spills && mode.get() != ModeUndecided && (
                    !reserved.fits(held) && held > query.memory.leastSpill ||
                      rawRows >= ShedRows && spill.used
                  )
                then shed()
                reserved.set(held)

            private def held: Long =
              pendingHeld.total + rawHeld.total + partialHeld.total + open.fold(0L)(_.bytes)

            /** Hands over all rows and groups this worker holds, which may go to disk. */
            private def shed(): Unit =
              shedding = true
              if mode.get() == ModeDirect then
                coalescePending()
                spill.addRaw(rawBatches, keys)(foldRaw)
                rawBatches.clear()
                rawHeld.clear()
                rawRows = 0
              else
                flushPending()
                if open.isDefined then
                  closeTable()
                  open = openTable()
                spill.add(partials)
                partials.clear()
                partialHeld.clear()
                partialRows = 0
              shedding = false

            def releaseAll(): Unit = reserved.close()

            /** True when no array of `inputs` is read again. */
            def addChunk(inputs: Vector[WideInput], span: ChunkSpan): Boolean =
              val count = span.rows
              if count == 0 then false
              else
                val batch = align(inputs, count)
                @SuppressWarnings(Array("org.wartremover.warts.Var"))
                var free = addRows(pipeline.run(batch), span)
                while pipeline.more do free = addRows(pipeline.next(), span) && free
                free

            private def addRows(post: ColumnBatch, span: ChunkSpan): Boolean =
              val group = span.group
              if post.length == 0 then true
              else
                // A worker's next row group is far from its last. Folding them apart keeps the
                // key range of each partial table narrow.
                if group != pendingGroup then
                  if mode.get() == ModeClustered then flushPending()
                  pendingGroup = group
                pending += post
                pendingRows += post.length
                pendingPositions += (group.toLong << 32) | (span.first.toLong & 0xffffffffL)
                pendingEnds += (group.toLong << 32) | (span.last.toLong & 0xffffffffL)
                open match
                  case Some(table) if pending.sizeIs == 1 =>
                    // The table takes what it keeps out of the rows, so their arrays are free.
                    clearPending()
                    feed(table, post)
                    pipeline.reuse()
                    true
                  case _ =>
                    val free = pipeline.keep()
                    pendingHeld.add(post)
                    hold()
                    free

            private def openTable(): Option[OpenGroup] = OpenGroup.of(postFields, keys, measures)

            private def feed(table: OpenGroup, batch: ColumnBatch): Unit =
              table.add(batch)
              openRows += batch.length
              updateReservation()
              if table.groups > OpenGroups then
                closeTable()
                open = None

            /** Makes the open table's groups one more partial. */
            private def closeTable(): Unit =
              open.filter(_ => openRows > 0L).foreach { table =>
                openRows = 0L
                val (fields, partial) = table.result
                addPartial(fields, partial)
              }

            /** Opens the table with the rows held for the sample. */
            private def openHeld(): Unit =
              opened = true
              open = openTable()
              if open.isDefined then
                val held = pending.toVector
                clearPending()
                held.foreach(batch =>
                  open.fold(foldHeld(Vector(batch)))(table => feed(table, batch)),
                )

            private def hold(): Unit =
              updateReservation()
              if keys.isEmpty then
                if !ordered && pendingRows >= FlushRows then flushPending()
              else
                var currentMode = mode.get()
                if currentMode == ModeUndecided && pendingRows >= SampleRows then
                  currentMode = decideMode(
                    pending.toVector,
                    pendingRows,
                    (pendingPositions ++ pendingEnds).toVector,
                  )
                if currentMode == ModeLocal && !opened then openHeld()
                if (currentMode == ModeLocal || currentMode == ModeClustered) &&
                  pendingRows >= FlushRows
                then flushPending()
                else if currentMode == ModeDirect && pendingRows >= FlushRows then
                  coalescePending()

            def coalescePending(): Unit =
              if pending.nonEmpty then
                // The exchange copies every row once more. Joining chunks first is worth another
                // copy only when the filters left few rows in each.
                val more =
                  if pendingRows >= pending.size * WholeChunkRows then pending.toVector
                  else Vector(ColumnBatches.concat(pending.toVector))
                rawBatches ++= more
                more.foreach(rawHeld.add)
                rawRows += pendingRows
                clearPending()
                updateReservation()

            private def clearPending(): Unit =
              pending.clear()
              pendingHeld.clear()
              pendingPositions.clear()
              pendingEnds.clear()
              pendingRows = 0

            def flushPending(): Unit =
              if pending.nonEmpty then
                val held = pending.toVector
                val groups = pendingPositions.toVector.map(_ >>> 32)
                clearPending()
                // Rows held since before the mode was chosen can come from several row groups.
                if mode.get() == ModeClustered && groups.distinct.sizeIs > 1 then
                  groups.distinct.foreach(group =>
                    foldHeld(held.zip(groups).collect { case (batch, `group`) => batch }),
                  )
                else foldHeld(held)

            private def foldHeld(held: Vector[ColumnBatch]): Unit =
              val (fields, partial) = fold(held, postFields)
              addPartial(fields, partial)

            private def addPartial(fields: Vector[ColumnField], partial: ColumnBatch): Unit =
              if outFields.isEmpty then outFields = fields
              val at = cutKey.get()
              val range =
                if at < 0 then None else partial.columns.lift(at).flatMap(KeyRanges.of)
              range match
                case Some(found) =>
                  ranges += found
                  ClusteredGroup.cut(partial, fields, at, found, having).foreach { kept =>
                    partials += kept
                    partialHeld.add(kept)
                    partialRows += kept.length
                  }
                case None => keep(partial)
              updateReservation()

            private def keep(partial: ColumnBatch): Unit =
              if partial.length > 0 then
                partials += partial
                partialHeld.add(partial)
                partialRows += partial.length
                if mode.get() != ModeClustered && partials.size >= CollapseCount &&
                  (keys.isEmpty || partialRows <= MaxCollapseRows)
                then collapsePartials()

            def collapsePartials(): Unit =
              if partials.size > 1 && outFields.nonEmpty then
                val merged = mergePartialBatches(partials.toVector, outFields, merge)
                partials.clear()
                partials += merged
                partialHeld.clear()
                partialHeld.add(merged)
                partialRows = merged.length
                updateReservation()

            def finish(): (
                Vector[ColumnField],
                Vector[ColumnBatch],
                Vector[ColumnBatch],
                Vector[(Long, ColumnBatch)],
            ) =
              if ordered then
                // No flush: the caller folds the tagged pending batches in position order.
                (
                  Vector.empty[ColumnField],
                  Vector.empty[ColumnBatch],
                  Vector.empty[ColumnBatch],
                  pendingPositions.zip(pending).toVector,
                )
              else
                mode.get() match
                  case ModeLocal =>
                    flushPending()
                    closeTable()
                    if partials.size > 1 && (keys.isEmpty || partialRows <= MaxCollapseRows) then
                      collapsePartials()
                    (
                      outFields,
                      partials.toVector,
                      Vector.empty[ColumnBatch],
                      Vector.empty[(Long, ColumnBatch)],
                    )
                  case ModeClustered =>
                    flushPending()
                    (
                      outFields,
                      partials.toVector,
                      Vector.empty[ColumnBatch],
                      Vector.empty[(Long, ColumnBatch)],
                    )
                  case ModeDirect =>
                    coalescePending()
                    (
                      Vector.empty[ColumnField],
                      Vector.empty[ColumnBatch],
                      rawBatches.toVector,
                      Vector.empty[(Long, ColumnBatch)],
                    )
                  case _ =>
                    // Table was smaller than SampleRows per worker; return raw chunks so the
                    // post-fold step makes one consistent decision across all workers.
                    (
                      Vector.empty[ColumnField],
                      Vector.empty[ColumnBatch],
                      pending.toVector,
                      Vector.empty[(Long, ColumnBatch)],
                    )

          var folded = false
          val workerResult =
            try
              val states = sp
                .foldChunks(
                  aligned.names,
                  par,
                  () => {
                    val acc = new WorkerAcc
                    val _ = trackedAccs.add(acc)
                    acc
                  },
                  (acc, inputs, span) => acc.addChunk(inputs, span),
                )
                .map { workerStates =>
                  val _ = fusedRuns.incrementAndGet()
                  /* The rows a worker still holds are often most of a small file, so the workers
                   * fold */
                  // their own at the same time.
                  val folds = mode.get() == ModeLocal || mode.get() == ModeClustered
                  if !ordered && folds && workerStates.iterator
                      .map(_.pendingRows)
                      .sum >= SampleRows
                  then query.mapMorsels(workerStates, par)((_, state) => state.finish())
                  else workerStates.map(_.finish())
                }
              folded = states.nonEmpty
              states
            finally
              val it = trackedAccs.iterator()
              while it.hasNext do it.next().releaseAll()
              // A failed fold leaves groups that nobody will finish.
              if !folded then spill.close()

          val ranges =
            if cutKey.get() < 0 then Vector.empty[KeyRanges.Range]
            else trackedAccs.asScala.flatMap(_.ranges).toVector
          if ranges.nonEmpty then { val _ = cutRuns.incrementAndGet() }
          if workerResult.nonEmpty && !KeyRanges.meetAtEnds(ranges) then
            // Some key has rows in two tables, and may have been dropped from one of them.
            val _ = repeatedRuns.incrementAndGet()
            spill.close()
            sp.readAgain()
            runFused(scan, pipe, keys, measuresOf, after, query, cuts = false)(fold)
          else
            workerResult.map { finished =>
              val finalMode = mode.get()
              // The split and the tables that finish it take about as much again as the rows.
              def large = spills && {
                val left = finished.iterator.flatMap(own => own._2.iterator ++ own._3.iterator)
                !query.memory.fitsSpillable(3L * HeldBytes.of(left))
              }
              // The workers gave back what they had reserved, but their rows live until all are
              // merged.
              def rows = finished.iterator.flatMap(own =>
                own._2.iterator ++ own._3.iterator ++ own._4.iterator.map(_._2),
              )
              if spill.used || large then
                val raw = finalMode == ModeDirect || finalMode == ModeUndecided
                try
                  val _ = query.mapMorsels(finished, par) { (_, own) =>
                    if raw then spill.addRaw(own._3, keys)(foldRaw) else spill.add(own._2)
                  }
                  val (spillFields, batches) = spill.finish()
                  val parts =
                    follow.next.flatMap(_ => GroupSpill.mergeNext(follow, batches)) match
                      case Some((mergedFields, merged)) =>
                        Seq(Partition(Seq(WideColumnExchange.ColumnSlice(mergedFields, merged))))
                      case None =>
                        val keptFields =
                          if spillFields.nonEmpty then spillFields
                          else if follow.steps.nonEmpty then GroupSpill.planFields(follow)
                          else partialFields
                        ColumnGroup.spread(batches, keptFields, query)
                  (follow.extra, parts)
                finally spill.close()
              else
                (
                  0,
                  query.memory.holding(rows) {
                    if ordered then
                      // Decode ran in parallel, but the fold replays the tagged batches in file
                      // order, exactly as the old one-worker fold did.
                      val pieces =
                        finished.flatMap(_._4).sortBy(_._1).map(_._2).filter(_.length > 0)
                      val (doneFields, doneBatch) =
                        if pieces.isEmpty then
                          fold(Seq(ColumnSlices.empty(postFields)), postFields)
                        else fold(pieces, postFields)
                      Seq(Partition(Seq(WideColumnExchange.ColumnSlice(doneFields, doneBatch))))
                    else if keys.isEmpty then
                      val allPartials = finished.flatMap(_._2).filter(_.length > 0)
                      val resolvedOut = finished.collectFirst {
                        case (f, _, _, _) if f.nonEmpty => f
                      }
                      val (doneFields, doneBatch) =
                        if allPartials.isEmpty then
                          fold(Seq(ColumnSlices.empty(postFields)), postFields)
                        else
                          val f = resolvedOut.getOrElse(
                            throw new IllegalStateException(
                              "fused ungrouped scan missing output schema",
                            ),
                          )
                          val merged =
                            if allPartials.size == 1 then
                              allPartials.headOption.getOrElse(ColumnSlices.empty(f))
                            else mergePartialBatches(allPartials, f, merge)
                          (f, merged)
                      Seq(Partition(Seq(WideColumnExchange.ColumnSlice(doneFields, doneBatch))))
                    else if finalMode == ModeLocal || finalMode == ModeClustered then
                      val allPartials = finished.flatMap(_._2).filter(_.length > 0)
                      val resolvedOut = finished.collectFirst {
                        case (f, _, _, _) if f.nonEmpty => f
                      }
                      if allPartials.isEmpty then emptyKeyed(postFields, query, fold)
                      else
                        val f = resolvedOut.getOrElse(
                          throw new IllegalStateException("fused keyed scan missing output schema"),
                        )
                        val clustered =
                          if ranges.nonEmpty then
                            val at = cutKey.get()
                            Some(
                              ClusteredGroup
                                .finishCut(allPartials, f, keys.size, measures, at, ranges, query),
                            )
                          else if finalMode == ModeClustered then
                            ClusteredGroup.finish(
                              allPartials,
                              f,
                              keys.size,
                              measures,
                              having,
                              query,
                            )
                          else None
                        clustered match
                          case Some(done) =>
                            val _ = clusteredRuns.incrementAndGet()
                            done
                          case None =>
                            ColumnGroup.finishPartials(allPartials, f, keys, measures, query)
                    else
                      val allRaw = finished.flatMap(_._3).filter(_.length > 0)
                      if allRaw.isEmpty then emptyKeyed(postFields, query, fold)
                      else
                        val totalRaw = allRaw.iterator.map(_.length).sum
                        if finalMode == ModeUndecided && totalRaw <= ColumnGroup.FewRows then
                          val (f, done) = fold(allRaw, postFields)
                          ColumnGroup.splitDone(allRaw, keys, f, done, query)
                        else if finalMode == ModeUndecided &&
                          (LocalGroup.shrinks(allRaw, keys, totalRaw, par) ||
                            totalRaw <= MergedRows && LocalGroup.repeats(allRaw, keys, totalRaw))
                        then
                          val folded =
                            query.mapMorsels(LocalGroup.split(allRaw, totalRaw, par), par)(
                              (_, run) => fold(run, postFields),
                            )
                          val f = folded.headOption
                            .map(_._1)
                            .getOrElse(throw new IllegalStateException("a fused scan has no run"))
                          ColumnGroup.finishPartials(folded.map(_._2), f, keys, measures, query)
                        else
                          val _ = directExchangeRuns.incrementAndGet()
                          ColumnGroup.exchangeDirect(allRaw, postFields, keys, query)(fold)
                  },
                )
            }
      case _ => None

  private[execution] def emptyKeyed(
      postFields: Vector[ColumnField],
      query: QueryContext,
      fold: (Seq[ColumnBatch], Vector[ColumnField]) => (Vector[ColumnField], ColumnBatch),
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val (emptyFields, emptyBatch) = fold(Seq.empty, postFields)
    val width = math.max(query.conf.defaultPartitions, 1)
    Vector.fill(width)(
      Partition(Seq(WideColumnExchange.ColumnSlice(emptyFields, emptyBatch))),
    )

  private def eligible(
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Boolean =
    val keysOk =
      keys.distinct.size == keys.size && keys.forall(LocalGroup.groups(fields, _))
    val measuresOk =
      if keys.isEmpty then measures.forall(m => ungroupedMergeable(fields, m))
      else measures.forall(m => LocalGroup.mergeable(fields, m))
    keysOk && measuresOk

  private[execution] def ungroupedMergeable(
      fields: Vector[ColumnField],
      measure: Measure,
  ): Boolean =
    LocalGroup.mergeable(fields, measure) || {
      val kind = fields.lift(measure.source).map(_.kind)
      val floating = kind.exists {
        case ColumnKind.Float32 | ColumnKind.Float64 => true
        case _ => false
      }
      measure match
        case Measure.Min(_) | Measure.Max(_) | Measure.Present(_) =>
          floating || kind.exists {
            case ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time => true
            case _ => false
          }
        case Measure.Sum(_) => floating
        case _ => false
    }

  /** True when this measure is a float sum. Parallel partials would change its result. */
  private def floatSum(fields: Vector[ColumnField], measure: Measure): Boolean =
    measure match
      case Measure.Sum(at) =>
        fields.lift(at).map(_.kind).exists {
          case ColumnKind.Float32 | ColumnKind.Float64 => true
          case _ => false
        }
      case _ => false

  private[execution] def mergePartialBatches(
      batches: Vector[ColumnBatch],
      fields: Vector[ColumnField],
      merge: LocalGroup.Merge,
  ): ColumnBatch =
    val (_, merged) =
      if merge.keys.isEmpty then
        WideUngrouped
          .aggregate(batches, fields, merge.measures)
          .orElse(WideGroup.listed(batches, fields, merge.keys, merge.measures))
          .getOrElse(WideGroupList.aggregate(batches, fields, merge.keys, merge.measures))
      else
        WideGroup
          .listed(batches, fields, merge.keys, merge.measures)
          .getOrElse(WideGroupList.aggregate(batches, fields, merge.keys, merge.measures))
    val columns = merged.columns.toVector.patch(merge.keys.size, Nil, 1)
    new ColumnBatch(columns.map(_.logicalType), columns, merged.length)
