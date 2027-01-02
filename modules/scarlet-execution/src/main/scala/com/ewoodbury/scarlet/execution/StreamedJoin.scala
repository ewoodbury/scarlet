package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable.ArrayBuffer

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.ColumnField
import com.ewoodbury.scarlet.core.internal.{
  ChunkSpan,
  MemoryScope,
  Partition,
  Reservation,
  WideInput,
}
import com.ewoodbury.scarlet.execution.Executor.{Piece, Step, Tree}
import com.ewoodbury.scarlet.execution.WideColumnExchange.ColumnSlice

/**
 * Groups over inner joins whose left-most input is a scan. The right sides are read and hashed
 * first. Then each scan worker takes one small batch at a time through the filters, the probes and
 * its own group table, while the CPU cache still holds the batch. Nothing between the scan and the
 * group is written out for a whole table.
 */
private[execution] object StreamedJoin:

  private val runs = new AtomicInteger(0)

  def runsForTest: Int = runs.get()

  def resetRunsForTest(): Unit = runs.set(0)

  private enum Stage:
    case Narrow(steps: Vector[Step])
    case Probe(join: Tree.Join)

  private final case class Plan(
      scan: PhysicalOp.Scan,
      parts: TableScanStream.ScanPartitions,
      stages: Vector[Stage],
  )

  /**
   * Runs `tree` and the narrow and group pieces that `pieces` start with. Gives how many of the
   * pieces it ran, or None, with nothing read, when `tree` is not such a join.
   */
  def fold(
      tree: Tree,
      pieces: Vector[Piece],
      query: QueryContext,
  ): Option[(Int, Seq[Partition[ColumnSlice]])] =
    if query.memory.enabled then SpilledJoin.fold(tree, pieces, query)
    else
      for
        _ <- groupOf(pieces)
        plan <- joinsOf(tree)
      yield piped(plan, query)(finished(plan.scan, plan.parts, _, pieces, query))

  private def groupOf(pieces: Vector[Piece]): Option[Piece] =
    split(pieces)._2.headOption.filter {
      case Piece.GroupList(_, _) | Piece.Group(_, _, _, None, _) => true
      case _ => false
    }

  /** The narrow steps that `pieces` start with, and the other pieces. */
  private[execution] def split(pieces: Vector[Piece]): (Vector[Step], Vector[Piece]) =
    pieces match
      case Piece.Narrow(found) +: after => (found, after)
      case all => (Vector.empty[Step], all)

  /**
   * Reads the scan through `joined`, and runs the narrow and group pieces that `pieces` start with
   * on the way. Gives how many it ran.
   */
  private[execution] def finished(
      scan: PhysicalOp.Scan,
      parts: TableScanStream.ScanPartitions,
      joined: ChunkPipe,
      pieces: Vector[Piece],
      query: QueryContext,
  ): (Int, Seq[Partition[ColumnSlice]]) =
    val (steps, rest) = split(pieces)
    val narrow = pieces.size - rest.size
    val pipe = joined.narrow(steps)
    val having = Executor.leadingFilters(rest.drop(1))
    val grouped = groupOf(pieces) match
      case Some(Piece.GroupList(keys, measures)) =>
        FusedScanGroup.foldPiped(scan, pipe, keys, measures, having, query)
      case Some(Piece.Group(key, measure, key2, _, textMin)) =>
        FusedScanGroup.foldPipedClassic(scan, pipe, key, measure, key2, textMin, having, query)
      case _ => None
    grouped match
      case Some(groups) =>
        val _ = runs.incrementAndGet()
        (narrow + 1, groups)
      case None => (narrow, collected(parts, pipe, query))

  private def planOf(tree: Tree): Option[Plan] = tree match
    case Tree.Scan(scan) =>
      scan.partitions match
        case parts: TableScanStream.ScanPartitions if parts.canFoldChunks =>
          Some(Plan(scan, parts, Vector.empty))
        case _ => None
    case Tree.Chain(input, pieces) =>
      val steps = pieces.collect { case Piece.Narrow(found) => Stage.Narrow(found) }
      planOf(input)
        .filter(_ => steps.size == pieces.size)
        .map(plan => plan.copy(stages = plan.stages ++ steps))
    case join: Tree.Join if !join.outer && rightFirst(join) =>
      planOf(join.left).map(plan => plan.copy(stages = plan.stages :+ Stage.Probe(join)))
    case _ => None

  /** False when the left side has to be read first, for the keys that the right side needs. */
  private def rightFirst(join: Tree.Join): Boolean =
    JoinRuntimePushdown.groupScanInfo(join.right, join.rightKey).isEmpty &&
      JoinRuntimePushdown.largeTable(join.right, join.rightKey, join.left).isEmpty

  /**
   * Each right side by its join, the last join first: its keys filter the scans below it.
   * `filters` keeps the bytes of those filters.
   */
  private def buildsOf(
      plan: Plan,
      filters: Reservation,
      query: QueryContext,
  ): Vector[Seq[Partition[ColumnSlice]]] =
    plan.stages
      .collect { case Stage.Probe(join) => join }
      .reverse
      .foldLeft(Vector.empty[Seq[Partition[ColumnSlice]]]) { (done, join) =>
        val parts = query.memory.holding(done.iterator.flatMap(ExecutorBounded.batchesOf)) {
          Executor.eval(join.right, query)
        }
        val fields = ColumnSlices.fields(parts, "wide join right has no schema")
        for
          (scanned, field) <- JoinRuntimePushdown.probeScanInfo(join.left, join.leftKey)
          key <- fields.lift(join.rightKey)
          found <- RuntimeFilter.build(
            ColumnSlices.batches(parts),
            join.rightKey,
            key.kind,
            TableScanRun.streamedRows(scanned).getOrElse(0L),
            filters,
          )
        do
          val _ = TableScanRun.installRuntimeFilter(scanned, found, field.name)
        done :+ parts
      }
      .reverse

  /**
   * Runs `body` with the joins of `plan`, and keeps what they hold reserved until it is done. Each
   * right side is let go as soon as it is hashed, because the probe has its own copy.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def piped[A](plan: Plan, query: QueryContext)(body: ChunkPipe => A): A =
    var builds = Vector.empty[Seq[Partition[ColumnSlice]]]
    val filters = new Reservation(Some(query.memory))
    val waiting = new Reservation(Some(query.memory))
    val hashed = new Reservation(Some(query.memory))
    def reserveWaiting(): Unit =
      waiting.set(HeldBytes.of(builds.iterator.flatMap(ExecutorBounded.batchesOf)))
    try
      builds = buildsOf(plan, filters, query)
      reserveWaiting()
      val pipe = plan.stages.foldLeft(ChunkPipe.of(plan.parts.schema)) {
        case (pipe, Stage.Narrow(steps)) => pipe.narrow(steps)
        case (pipe, Stage.Probe(join)) =>
          val build = builds.headOption.getOrElse(Vector.empty[Partition[ColumnSlice]])
          builds = builds.drop(1)
          reserveWaiting()
          probed(pipe, join, build, hashed)
      }
      body(pipe)
    finally
      waiting.close()
      hashed.close()
      filters.close()

  /** Adds one probe that gives the columns `join.keep` names, in ascending order. */
  private[execution] def probed(
      pipe: ChunkPipe,
      join: Tree.Join,
      build: Seq[Partition[ColumnSlice]],
      hashed: Reservation,
  ): ChunkPipe = probeOf(pipe.fields, join, build, hashed).after(pipe)

  /** A right side that is hashed, and the columns that a probe of it gives. */
  private[execution] final class Probe(probe: JoinProbe, fields: Vector[ColumnField]):
    def after(pipe: ChunkPipe): ChunkPipe = pipe.probe(probe, fields)

  /** Hashes `build`, for left rows that have the columns `left`. */
  private[execution] def probeOf(
      left: Vector[ColumnField],
      join: Tree.Join,
      build: Seq[Partition[ColumnSlice]],
      hashed: Reservation,
  ): Probe =
    val right = ColumnSlices.fields(build, "wide join right has no schema")
    val (fromLeft, rightOut) = kept(join, left.size, right.size)
    val probe = JoinProbe.of(
      ColumnSlices.batches(build),
      left,
      right,
      join.leftKey,
      join.rightKey,
      join.sides.others,
      fromLeft,
      rightOut,
      hashed,
      join.outer,
      exact = join.outer,
    )
    new Probe(probe, fromLeft.flatMap(left.lift) ++ rightOut.flatMap(right.lift))

  /**
   * The columns of the left and of the right side that `join` gives, by their ordinals there. The
   * result has them in this order.
   */
  private[execution] def kept(
      join: Tree.Join,
      left: Int,
      right: Int,
  ): (Vector[Int], Vector[Int]) =
    val outputs =
      join.keep.filter(_.nonEmpty).fold(Vector.range(0, left + right - 1))(_.toVector.sorted)
    val (fromLeft, fromRight) = outputs.partition(_ < left)
    val fromInput = fromRight.map { output =>
      val at = output - left
      if at >= join.rightKey then at + 1 else at
    }
    (fromLeft, fromInput)

  /** The rows of a whole tree of joins over a scan, or None when `tree` is not one. */
  def collect(tree: Tree, query: QueryContext): Option[Seq[Partition[ColumnSlice]]] =
    if query.memory.enabled then SpilledJoin.collect(tree, query)
    else joinsOf(tree).map(plan => piped(plan, query)(collected(plan.parts, _, query)))

  private def joinsOf(tree: Tree): Option[Plan] =
    planOf(tree).filter(_.stages.exists(_.isInstanceOf[Stage.Probe]))

  /** The rows `pipe` gives, a partition for each row group that has any, in the file's order. */
  private[execution] def collected(
      parts: TableScanStream.ScanPartitions,
      pipe: ChunkPipe,
      query: QueryContext,
  ): Seq[Partition[ColumnSlice]] =
    val align = new ScanAlign(pipe.from, parts)
    val workers = parts
      .foldChunks(
        align.names,
        math.max(query.conf.threadPoolSize, 1),
        () => new Collector(align.open(), pipe),
        (worker, inputs, span) => worker.add(inputs, span),
      )
      .getOrElse(throw new IllegalStateException("a scan that could be streamed no longer can"))
    val _ = runs.incrementAndGet()
    val groups = workers.flatMap(_.finish()).groupMap(_._1)(_._2).toVector.sortBy(_._1)
    if groups.isEmpty then ColumnSlices.one(pipe.fields, ColumnSlices.empty(pipe.fields))
    else groups.map((_, batches) => Partition(batches.map(new ColumnSlice(pipe.fields, _))))

  /** Rows a worker puts into one batch when the joins leave few of each batch they get. */
  private val FullRows = 4096

  /** One worker's results. A worker reads whole row groups, so each group's rows stay in order. */
  @SuppressWarnings(
    Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
  )
  private final class Collector(align: ScanAlign.Worker, whole: ChunkPipe):
    private val pipe = whole.open()
    private val done = new ArrayBuffer[(Int, ColumnBatch)]
    private val small = new ArrayBuffer[ColumnBatch]
    private var smallRows = 0
    private val bytes = new HeldBytes(whole.held)
    // Batches often share one dictionary, so those that are done are counted together.
    private val doneBytes = new HeldBytes(whole.held)
    private val reserved = new Reservation(MemoryScope.current)
    private var group = -1

    /** True when no array of `inputs` is read again. */
    def add(inputs: Vector[WideInput], span: ChunkSpan): Boolean =
      if span.group != group then
        join()
        group = span.group
      @SuppressWarnings(Array("org.wartremover.warts.Var"))
      var free = addRows(pipe.run(align(inputs, span.rows)))
      while pipe.more do free = addRows(pipe.next()) && free
      free

    private def addRows(out: ColumnBatch): Boolean =
      if out.length == 0 then
        pipe.reuse()
        true
      else
        val free = pipe.keep()
        small += out
        bytes.add(out)
        reserved.set(doneBytes.total + bytes.total)
        smallRows += out.length
        if smallRows >= FullRows then join()
        free

    private def join(): Unit =
      if smallRows > 0 then
        done += ((
          group,
          small.headOption
            .filter(_ => small.sizeIs == 1)
            .getOrElse(ColumnBatches.concat(small.toVector)),
        ))
        small.clear()
        smallRows = 0
        done.lastOption.foreach((_, batch) => doneBytes.add(batch))
        bytes.clear()
        reserved.set(doneBytes.total)

    def finish(): Vector[(Int, ColumnBatch)] =
      join()
      // The caller reserves the rows for as long as it keeps them.
      reserved.close()
      done.toVector
