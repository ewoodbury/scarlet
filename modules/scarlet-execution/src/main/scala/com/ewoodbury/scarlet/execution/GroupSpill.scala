package com.ewoodbury.scarlet.execution

import scala.collection.mutable.ArrayBuffer

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.Measure
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * Finishes a keyed group that may not fit in memory. Workers [[add]] what they hold, which
 * [[SpillParts]] splits on the keys. Each part merges its rows as they come, and goes to a file
 * only when its groups do not fit. A file is read back and merged on its own, and one that still
 * does not fit is written once more, split on other bits of the hash.
 *
 * The rows are partial groups, or rows as they were read, of which [[addRaw]] makes partial
 * groups: before they are split when that leaves few of them, and otherwise after. `merge` makes
 * one batch of partial groups of several. `wanted` gives the rows of a batch of finished groups
 * that the query still needs.
 */
@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
)
private[execution] final class GroupSpill(
    keys: Int,
    merge: Vector[ColumnBatch] => ColumnBatch,
    wanted: ColumnBatch => (Vector[ColumnField], ColumnBatch),
    query: QueryContext,
) extends AutoCloseable:

  /** `before` folds rows before they are split. */
  private final class Rows(
      val parts: SpillParts,
      val before: Option[GroupSpill.Fold],
      after: Option[GroupSpill.Fold],
  ):
    val buffers: Vector[Buffer] = Vector.tabulate(SpillParts.Width)(new Buffer(_, parts, after))

    def add(batch: ColumnBatch): Unit =
      parts.each(batch)((at, rows) => buffers.lift(at).foreach(_.add(rows)))

  private var store = Option.empty[SpillStore]
  private var rows = Option.empty[Rows]

  /** Whether anything was added. */
  def used: Boolean = synchronized(rows.isDefined)

  /** Adds partial groups, whose first columns are the keys. */
  def add(partials: Iterable[ColumnBatch]): Unit =
    val into = opened(new Rows(_, None, None), Vector.range(0, keys))
    partials.foreach(into.add)

  /** Adds rows with the keys at `at`. One group adds all its rows with this, or none. */
  def addRaw(batches: Iterable[ColumnBatch], at: Vector[Int])(fold: GroupSpill.Fold): Unit =
    val runs = GroupSpill.runs(batches)
    runs.headOption.foreach { first =>
      val into = synchronized {
        rows.getOrElse {
          // The first rows tell for all of them, since a file holds rows of one kind.
          if fold(first).length.toLong * GroupSpill.MinShrink <= GroupSpill.rowsOf(first) then
            opened(new Rows(_, Some(fold), None), Vector.range(0, keys))
          else opened(new Rows(_, None, Some(fold)), at)
        }
      }
      into.before match
        case Some(folded) => runs.foreach(run => into.add(folded(run)))
        case None => runs.foreach(_.foreach(into.add))
    }

  private def opened(make: SpillParts => Rows, at: Vector[Int]): Rows =
    synchronized {
      rows.getOrElse {
        val files = SpillStore.open(query.conf)
        store = Some(files)
        val made = make(new SpillParts(files, at, 0))
        rows = Some(made)
        made
      }
    }

  /** The groups of all rows, a batch or more of whole groups for each part. */
  def finish(): (Vector[ColumnField], Vector[ColumnBatch]) =
    synchronized(rows.zip(store)).fold((Vector.empty[ColumnField], Vector.empty[ColumnBatch])) {
      (rows, store) =>
        val results = new Results
        try
          val workers = math.max(query.conf.threadPoolSize, 1)
          val held = query.mapMorsels(rows.buffers, workers)((_, part) => part.finish(results))
          val files = publish(rows.parts)
          (
            results.fields,
            held.flatten ++ query
              .mapMorsels(files, together(files))((_, file) => finishPart(store, file, 0, results))
              .flatten,
          )
        finally results.close()
    }

  /** How many parts to read at once: as many as fit, so that they need not be split again. */
  private def together(files: Vector[SpillFile]): Int =
    val memory = query.memory
    val room = math.min(memory.free - memory.limit / 4L, memory.budgetBytes)
    val each = GroupSpill.FileGrowth * files.iterator.map(_.size).foldLeft(1L)(math.max)
    math.max(math.min(room / each, query.conf.threadPoolSize.toLong), 1L).toInt

  private def publish(parts: SpillParts): Vector[SpillFile] =
    SpillPublish.using("group") {
      val files = parts.finish()
      files.foreach(file => query.metrics.spillPublished(file.size))
      files
    }

  private def finishPart(
      store: SpillStore,
      file: SpillFile,
      level: Int,
      results: Results,
  ): Vector[ColumnBatch] =
    val split = new Split(store, level + 1)
    val part = new Part(split.add, last = level + 1 >= SpillParts.Levels, again = true)
    try
      val batches = file.batches()
      try batches.foreach(part.add)
      finally batches.close()
      file.delete()
      part.finish() match
        case Some(groups) => results.take(part, groups)
        case None => split.finish().flatMap(finishPart(store, _, level + 1, results))
    finally part.close()

  /** The files of a part that did not fit, split on the bits of the hash that `level` reads. */
  private final class Split(store: SpillStore, level: Int):
    private lazy val parts = new SpillParts(store, Vector.range(0, keys), level)

    def add(rows: ColumnBatch): Unit = parts.add(rows)

    def finish(): Vector[SpillFile] = publish(parts)

  /** The groups of part `at` while rows come in. Threads share it. */
  private final class Buffer(at: Int, parts: SpillParts, fold: Option[GroupSpill.Fold]):
    private val raw = new ArrayBuffer[ColumnBatch]
    private val rawBytes = new HeldBytes
    private val rawRoom = new SpillReservation(query.memory)
    private var rawRows = 0
    private val part = new Part(parts.write(at, _), last = false, again = false)
    private var closed = false

    def add(rows: ColumnBatch): Unit = synchronized {
      // The query failed, and a worker that has yet to notice must not reserve anything again.
      if closed then ()
      else if fold.isEmpty then part.add(rows)
      else
        raw += rows
        rawBytes.add(rows)
        rawRows += rows.length
        if rawRows >= GroupSpill.RawRows || !rawRoom.fits(rawBytes.total) then foldRaw()
    }

    private def foldRaw(): Unit =
      if raw.nonEmpty then
        val groups = fold.map(_(raw.toVector))
        raw.clear()
        rawBytes.clear()
        rawRows = 0
        rawRoom.close()
        groups.foreach(part.add)

    /** All groups of the part, or None when it has none or they are in its file. */
    def finish(results: Results): Option[ColumnBatch] = synchronized {
      foldRaw()
      val groups =
        if part.empty then None else part.finish().flatMap(results.take(part, _).headOption)
      close()
      groups
    }

    def close(): Unit = synchronized {
      closed = true
      raw.clear()
      rawRoom.close()
      part.close()
    }

  /**
   * Groups that are merged as they come. `write` gets those that do not fit. The `last` part that
   * they can be split into goes on past the budget, and so does a small one that was split before.
   */
  private final class Part(write: ColumnBatch => Unit, last: Boolean, again: Boolean)
      extends AutoCloseable:
    private val held = new ArrayBuffer[ColumnBatch]
    private val bytes = new HeldBytes
    private val reserved = new SpillReservation(query.memory)
    private var rows = 0
    private var merged = 0
    private var wrote = false

    def empty: Boolean = held.isEmpty && !wrote

    def add(batch: ColumnBatch): Unit =
      hold(batch)
      if rows >= math.max(GroupSpill.MergeRows, 2 * merged) || !fits(bytes.total) then
        if fits(merging) then mergeHeld() else writeHeld()

    private def hold(batch: ColumnBatch): Unit =
      held += batch
      bytes.add(batch)
      rows += batch.length

    private def clear(): Unit =
      held.clear()
      bytes.clear()
      rows = 0
      merged = 0

    /** What the rows, the table that merges them and the groups it gives take together. */
    private def merging: Long =
      val columns = held.headOption.fold(0)(_.columns.size)
      if held.sizeIs <= 1 then bytes.total
      else 2L * bytes.total + GroupSpill.tableBytes(rows, columns)

    /** Call this once [[merging]] fits. */
    private def mergeHeld(): Unit =
      if held.sizeIs > 1 then
        val one = merge(held.toVector)
        clear()
        hold(one)
      merged = rows
      reserved.set(bytes.total)

    /**
     * Reserves `want`. False when it does not fit and the part can still be split. A small part is
     * not worth another file, so it fails only when a limit refuses it.
     */
    private def fits(want: Long): Boolean =
      reserved.fits(want) || {
        val whole = last || again && want <= query.memory.leastPart
        if whole then reserved.set(want)
        whole
      }

    private def writeHeld(): Unit =
      wrote = true
      held.foreach(write)
      clear()
      reserved.close()

    /** All groups of the part, or None when some were written, and then all are. */
    def finish(): Option[ColumnBatch] =
      if wrote || !fits(merging) then
        writeHeld()
        None
      else
        mergeHeld()
        held.headOption

    def close(): Unit =
      clear()
      reserved.close()

  /** Keeps finished groups reserved until all parts are done. */
  private final class Results extends AutoCloseable:
    private val bytes = new HeldBytes
    private var reserved = 0L
    var fields: Vector[ColumnField] = Vector.empty

    /** The groups of `part` that the query needs, which are reserved here from now on. */
    def take(part: Part, groups: ColumnBatch): Vector[ColumnBatch] =
      val (nextFields, kept) = wanted(groups)
      fields = nextFields
      part.close()
      keep(kept)
      Vector(kept).filter(_.length > 0)

    private def keep(groups: ColumnBatch): Unit = synchronized {
      bytes.add(groups)
      val _ = query.memory.reserve(bytes.total - reserved)
      reserved = bytes.total
    }

    def close(): Unit = synchronized {
      val _ = query.memory.release(reserved)
      reserved = 0L
    }

  def close(): Unit = synchronized {
    rows.foreach(_.buffers.foreach(_.close()))
    store.foreach(_.close())
  }

private[execution] object GroupSpill:

  /** Makes one partial group of each key that the rows have. */
  type Fold = Vector[ColumnBatch] => ColumnBatch

  /**
   * What `wanted` may run on each finished part, from the pieces that follow the group. `steps` is
   * the whole narrow piece, not only its leading filters, so columns nobody reads are gone before
   * the part is kept. `next` folds the part into one partial row of a following group without
   * keys, when every measure of that group is exact: a float sum depends on the order. `extra`
   * counts the pieces after the group that `wanted` used.
   */
  final case class Follow(
      input: Vector[ColumnField],
      steps: Vector[Executor.Step],
      next: Option[(Vector[Measure], Int)],
      extra: Int,
  )

  /**
   * The follow plan for the pieces after a group over `fields`, whose count column is `countAt`.
   */
  def plan(
      fields: Vector[ColumnField],
      after: Vector[Executor.Piece],
      countAt: Int,
  ): Follow =
    val steps = after.headOption
      .collect { case Executor.Piece.Narrow(found) => found }
      .getOrElse(Vector.empty[Executor.Step])
    val rest = after.filterNot(_.isInstanceOf[Executor.Piece.Narrow])
    val next = rest.headOption.collect {
      case Executor.Piece.GroupList(keys, measures) if keys.isEmpty =>
        (measures, countAt)
    } filter { case (measures, at) => exactNext(fields, measures, at) }
    Follow(fields, steps, next, (if steps.nonEmpty then 1 else 0) + next.size)

  /** Runs a follow plan on one finished part. */
  def runPlan(plan: Follow, groups: ColumnBatch): (Vector[ColumnField], ColumnBatch) =
    val (outFields, batch) =
      if plan.steps.isEmpty then (plan.input, groups)
      else NarrowPipeline.run(plan.input, groups, plan.steps)
    plan.next match
      case Some((measures, _)) =>
        WideUngrouped.aggregate(Vector(batch), outFields, measures).getOrElse((outFields, batch))
      case None => (outFields, batch)

  /** The fields of the partial row a follow plan makes, on an empty batch. */
  def planFields(plan: Follow): Vector[ColumnField] =
    val afterSteps =
      if plan.steps.isEmpty then plan.input
      else NarrowPipeline.run(plan.input, ColumnSlices.empty(plan.input), plan.steps)._1
    plan.next match
      case Some((measures, _)) =>
        WideUngrouped
          .aggregate(Seq(ColumnSlices.empty(afterSteps)), afterSteps, measures)
          .map(_._1)
          .getOrElse(afterSteps)
      case None => afterSteps

  /**
   * Whether a following ungrouped group can take one partial row per part. Sums must be exact: a
   * float sum depends on the order. A measure over a key column has no column in a partial row, so
   * it is refused, as is anything `WideUngrouped` will not take.
   */
  private def exactNext(
      fields: Vector[ColumnField],
      measures: Vector[Measure],
      countAt: Int,
  ): Boolean =
    measures.forall { measure =>
      measure.source == countAt || measure.source > countAt
    } &&
      measures.forall {
        case Measure.Sum(at) =>
          fields.lift(at).exists {
            case ColumnField(_, ColumnKind.Float32 | ColumnKind.Float64) => false
            case ColumnField(_, _) => true
          }
        case Measure.Min(_) | Measure.Max(_) | Measure.Present(_) => true
        case _ => false
      } &&
      WideUngrouped.aggregate(Seq(ColumnSlices.empty(fields)), fields, measures).isDefined

  /**
   * Merges the partial rows a follow plan made, one per part, into the one row of the following
   * group. Each measure is re-pointed at its column of the partial row: the count column, or the
   * measure column, which is a sum of counts when the measure was a count.
   */
  def mergeNext(
      plan: Follow,
      parts: Vector[ColumnBatch],
  ): Option[(Vector[ColumnField], ColumnBatch)] =
    plan.next.map { case (measures, countAt) =>
      val outFields = planFields(plan)
      val remapped = measures.map { measure =>
        val at =
          if measure.source == countAt then 0
          else 1 + (measure.source - (countAt + 1))
        measure match
          case Measure.Sum(_) | Measure.Present(_) => Measure.Sum(at)
          case Measure.Min(_) => Measure.Min(at)
          case Measure.Max(_) => Measure.Max(at)
          case other => other
      }
      WideUngrouped.aggregate(parts, outFields, remapped)
    }.flatten

  /** Rows are folded before they are written when that leaves one of this many, or fewer. */
  private val MinShrink = 4L

  /** Rows that are folded at once. */
  private val FoldRows = 65536

  /** Rows of one part that are folded at once. */
  private val RawRows = 32768

  private def rowsOf(run: Vector[ColumnBatch]): Long = run.iterator.map(_.length.toLong).sum

  /** `batches` in runs of about [[FoldRows]] rows. */
  private def runs(batches: Iterable[ColumnBatch]): Vector[Vector[ColumnBatch]] =
    val live = batches.iterator.filter(_.length > 0).toVector
    val starts = live.scanLeft(0L)(_ + _.length)
    live.zip(starts).groupBy((_, start) => start / FoldRows).toVector.sortBy(_._1).map {
      (_, run) => run.map(_._1)
    }

  /** Partial groups that one merge takes at least. */
  private val MergeRows = 65536

  /** What merging a part takes for each byte of its file, roughly. */
  private val FileGrowth = 6L

  /**
   * A hash table of `rows` groups. It is at most 70% full and its size is a power of two. A slot
   * takes a value and a mark for each key and measure.
   */
  private def tableBytes(rows: Int, columns: Int): Long =
    val slots = java.lang.Long.highestOneBit(math.max(rows * 10L / 7L, 16L)) * 2L
    slots * 9L * columns
