package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable.ArrayBuffer

import com.ewoodbury.scarlet.columnar.internal.{
  ColumnBatch,
  ColumnBatches,
  HeldBytes,
  JoinProbe,
  LongHashJoin,
  RuntimeFilter,
  WideJoin,
}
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
    val (steps, rest) = pieces match
      case Piece.Narrow(found) +: after => (found, after)
      case all => (Vector.empty[Step], all)
    val narrow = if steps.isEmpty then 0 else 1
    val group = rest.headOption.filter {
      case Piece.GroupList(_, _) | Piece.Group(_, _, _, None, _) => true
      case _ => false
    }
    for
      wanted <- group
      plan <- joinsOf(tree, query)
    yield
      val builds = buildsOf(plan, query)
      holding(builds, query) {
        val pipe = pipeOf(plan, builds).narrow(steps)
        val having = Executor.leadingFilters(rest.drop(1))
        val grouped = wanted match
          case Piece.GroupList(keys, measures) =>
            FusedScanGroup.foldPiped(plan.scan, pipe, keys, measures, having, query)
          case Piece.Group(key, measure, key2, _, textMin) =>
            FusedScanGroup
              .foldPipedClassic(plan.scan, pipe, key, measure, key2, textMin, having, query)
          case _ => None
        grouped match
          case Some(parts) =>
            val _ = runs.incrementAndGet()
            (narrow + 1, parts)
          case None => (narrow, collected(plan, pipe, query))
      }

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

  /** Each right side by its join, the last join first: its keys filter the scans below it. */
  private def buildsOf(
      plan: Plan,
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
          )
        do
          val _ = TableScanRun.installRuntimeFilter(scanned, found, field.name)
        done :+ parts
      }
      .reverse

  private def pipeOf(plan: Plan, builds: Vector[Seq[Partition[ColumnSlice]]]): ChunkPipe =
    val start = (ChunkPipe.of(plan.parts.schema), builds)
    plan.stages
      .foldLeft(start) {
        case ((pipe, left), Stage.Narrow(steps)) => (pipe.narrow(steps), left)
        case ((pipe, left), Stage.Probe(join)) =>
          (
            probed(pipe, join, left.headOption.getOrElse(Vector.empty[Partition[ColumnSlice]])),
            left.drop(1),
          )
      }
      ._1

  /** Adds one probe that gives the columns `join.keep` names, in ascending order. */
  private def probed(
      pipe: ChunkPipe,
      join: Tree.Join,
      build: Seq[Partition[ColumnSlice]],
  ): ChunkPipe =
    val left = pipe.fields
    val right = ColumnSlices.fields(build, "wide join right has no schema")
    val all = WideJoin.outputFields(left, right, join.rightKey)
    val kept = join.keep.filter(_.nonEmpty).fold(all.indices.toVector)(_.toVector.sorted)
    val (fromLeft, fromRight) = kept.partition(_ < left.size)
    val rightOut = fromRight.map { output =>
      val at = output - left.size
      if at >= join.rightKey then at + 1 else at
    }
    val probe = JoinProbe.of(
      ColumnSlices.batches(build),
      left,
      right,
      join.leftKey,
      join.rightKey,
      join.sides.second,
      fromLeft,
      rightOut,
    )
    pipe.probe(probe, kept.flatMap(all.lift))

  /** The rows of a whole tree of joins over a scan, or None when `tree` is not one. */
  def collect(tree: Tree, query: QueryContext): Option[Seq[Partition[ColumnSlice]]] =
    joinsOf(tree, query).map { plan =>
      val builds = buildsOf(plan, query)
      holding(builds, query)(collected(plan, pipeOf(plan, builds), query))
    }

  /** Runs `body` with the build sides reserved, and about what an index of each takes. */
  private def holding[A](builds: Vector[Seq[Partition[ColumnSlice]]], query: QueryContext)(
      body: => A,
  ): A =
    val indexes = builds.iterator
      .map(parts => LongHashJoin.retainedBuildBytes(ColumnSlices.batches(parts).map(_.length).sum))
      .sum
    query.memory.holding(builds.iterator.flatMap(ExecutorBounded.batchesOf)) {
      query.memory.withReservation(indexes)(body)
    }

  private def joinsOf(tree: Tree, query: QueryContext): Option[Plan] =
    if query.memory.enabled || query.conf.spillEnabled then None
    else planOf(tree).filter(_.stages.exists(_.isInstanceOf[Stage.Probe]))

  /** The rows `pipe` gives, a partition for each row group that has any, in the file's order. */
  private def collected(
      plan: Plan,
      pipe: ChunkPipe,
      query: QueryContext,
  ): Seq[Partition[ColumnSlice]] =
    val align = new ScanAlign(pipe.from, plan.parts)
    val workers = plan.parts
      .foldChunks(
        align.names,
        math.max(query.conf.threadPoolSize, 1),
        () => new Collector(align.open(), pipe.open()),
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
  private final class Collector(align: ScanAlign.Worker, pipe: ChunkPipe.Runner):
    private val done = new ArrayBuffer[(Int, ColumnBatch)]
    private val small = new ArrayBuffer[ColumnBatch]
    private var smallRows = 0
    private val bytes = new HeldBytes
    private val reserved = new Reservation(MemoryScope.current)
    private var group = -1
    private var doneBytes = 0L

    /** True when no array of `inputs` is read again. */
    def add(inputs: Vector[WideInput], span: ChunkSpan): Boolean =
      if span.group != group then
        join()
        group = span.group
      val out = pipe.run(align(inputs, span.rows))
      if out.length == 0 then
        pipe.reuse()
        true
      else
        val free = pipe.keep()
        small += out
        bytes.add(out)
        reserved.set(doneBytes + bytes.total)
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
        done.lastOption.foreach((_, batch) => doneBytes += HeldBytes.of(Iterator(batch)))
        bytes.clear()
        reserved.set(doneBytes)

    def finish(): Vector[(Int, ColumnBatch)] =
      join()
      // The caller reserves the rows for as long as it keeps them.
      reserved.close()
      done.toVector
