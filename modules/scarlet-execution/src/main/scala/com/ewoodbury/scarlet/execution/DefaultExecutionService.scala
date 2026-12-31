package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.{CancellationException, TimeoutException}

import scala.collection.mutable
import scala.concurrent.duration.{FiniteDuration, NANOSECONDS}

import com.ewoodbury.scarlet.columnar.internal.{ColumnMetrics, CountingSink, PairStep}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.runtime.{ScarletLogger, ScarletRuntime}

/**
 * Bridges the API to the execution engine. A bare source returns its partitions. Plans that
 * [[PhysicalPlanner]] accepts run on the columnar kernels. A `mapPartitions` tail runs that child
 * first, then the row function. A `flatMap` keeps a decoded child only when those partitions equal
 * the row executor's, in order, and then runs the flat-map function. `flatMapValues` uses that
 * same decode and runs the value function. It does not grow a second decoder. An untyped `sortBy`
 * sorts that decoded child with the row scheduler. A typed sort stays on its kernel. A `cogroup`
 * decodes each child on its own. One disagreement runs the original plan on rows. A `map` or
 * `mapValues` that [[Executor.act]] accepts stays on that kernel. A refused one keeps a decoded
 * child and runs the row function. A same-type map never takes that boundary. A mismatch runs the
 * original plan on rows. A non-source child of `mapPartitions` is kept only when its decoded
 * partitions equal the row executor's, in order. A lowered filter that drops a null, or a decoder
 * that rejects a null pair, runs that child on rows. A child the planner refuses publishes
 * nothing. A join with one lowered side decodes that side and runs the join on the row executor
 * when those rows match. `take` asks [[Executor.act]] and `count` asks [[Executor.act]] before
 * either splits the original plan. A miss on `count` of a `repartition`, `coalesce`, or
 * `partitionBy` counts that child and does not shuffle. A wide project keeps every row, so that
 * count is the child's count. A `map` still runs once per row. Neither wraps that plan in
 * `MapPartitionsOp` first. Every other refused plan is compiled into a stage graph and executed
 * through the DAGScheduler.
 */
private[scarlet] class DefaultExecutionService extends ExecutionService {

  private val logger =
    ScarletLogger.named("com.ewoodbury.scarlet.execution.DefaultExecutionService")

  /**
   * One job scope per public action; shuffle, broadcast, and leftover spill are released after.
   */
  private def runPublic[A](plan: Plan[?])(body: QueryContext => A): A =
    val query = QueryContext.compatibility
    QueryMetricsListeners.notifyStart(query.queryId)
    try
      // A compatibility context reads the process-wide sink, which is a no-op unless a host
      // installed a counting sink. Bind a counting sink to this job for the run so the spill
      // notes are counted; a host's installed counting sink keeps receiving them unchanged.
      val bound = query.metrics match
        case _: CountingSink => None
        case _ => Some(new CountingSink)
      val limited: QueryContext => A = active =>
        refuseInput(plan, active)
        body(active)
      val result = bound match
        case Some(counting) =>
          ColumnMetrics.withJobSink(query.jobId.toLong, counting)(
            QueryContext.run(query)(limited),
          )
        case None => QueryContext.run(query)(limited)
      bound match
        case Some(counting) => noteSpillPublished(query, counting)
        case None => noteSpillPublished(query)
      result
    catch
      case failed: Exception =>
        noteQueryFailure(query, failed)
        throw failed

  /** One INFO line when a public action fails by cancellation or timeout. */
  private def noteQueryFailure(query: QueryContext, failed: Exception): Unit =
    failed match
      case _: CancellationException =>
        logger.info(
          s"DefaultExecutionService: query job=${query.jobId.toLong} failed by cancellation",
        )
      case _: TimeoutException =>
        logger.info(s"DefaultExecutionService: query job=${query.jobId.toLong} failed by timeout")
      case _ => ()

  /**
   * One INFO line when the action's sink counted published spill files: count and bytes at the end
   * of the action. The message is by-name, so a disabled level builds no string.
   */
  private def noteSpillPublished(query: QueryContext): Unit =
    query.metrics match
      case counting: CountingSink => noteSpillPublished(query, counting)
      case _ => ()

  private def noteSpillPublished(query: QueryContext, counting: CountingSink): Unit =
    val files = counting.spillFileCount
    if files > 0L then
      logger.info(
        s"DefaultExecutionService: query job=${query.jobId.toLong} published $files " +
          s"spill file(s), ${counting.spillByteCount} byte(s)",
      )
      QueryMetricsListeners.notifySpill(query.queryId, counting.spillByteCount)

  /** The plan node name for the fallback line; the Rel node when the plan is a RelOp. */
  private def planNode(plan: Plan[?]): String = plan match
    case Plan.RelOp(rel, _) => rel.productPrefix
    case product: Product => product.productPrefix

  /**
   * Counts a fallback only when the planner accepted `plan` and the kernel then refused. A planner
   * decline, including `columnarExecution = false` and a shape lowering never accepts, contributes
   * nothing: [[ExecutionMetrics.fallbackCount]] and `onFallback` stay at the documented zero.
   */
  private def noteRuntimeFallback(query: QueryContext, plan: Plan[?]): Unit =
    if PhysicalPlanner.accepted(plan, query).isDefined then query.noteFallback(planNode(plan))

  /** Notes a runtime fallback when the planner had accepted `plan`, then runs the row body. */
  private def fallback[A](query: QueryContext, plan: Plan[?])(row: => A): A =
    noteRuntimeFallback(query, plan)
    row

  /** Runs `action` on columns, or notes a runtime fallback and runs `row` on a decline. */
  private def actOrFallback[R](
      bound: Plan[?],
      query: QueryContext,
      action: Executor.TypedAction[R],
  )(
      row: => R,
  ): R =
    Executor.act(bound, query, action).getOrElse(fallback(query, bound)(row))

  /**
   * The input rows of one run: every row present in the plan's leaf source partitions when the run
   * starts, summed across every source, so a join counts both sides. Reading a non-materialized
   * partition iterates it, as the spill estimates do.
   */
  private def sourceRows(plan: Plan[?]): Long = plan match
    case s: Plan.Source[?] if s.partitions.isInstanceOf[StreamedPartitions] => 0L
    case s: Plan.Source[?] => s.partitions.iterator.map(_.data.size.toLong).sum
    case Plan.TableScan(source) => source.estimatedRows.getOrElse(0L)
    case Plan.MapPartitionsOp(source, _) => sourceRows(source)
    case Plan.RepartitionOp(source, _) => sourceRows(source)
    case Plan.CoalesceOp(source, _) => sourceRows(source)
    case Plan.PartitionByOp(source, _) => sourceRows(source)
    case Plan.MapOp(source, _) => sourceRows(source)
    case Plan.FilterOp(source, _) => sourceRows(source)
    case Plan.FlatMapOp(source, _) => sourceRows(source)
    case Plan.FlatMapValuesOp(source, _) => sourceRows(source)
    case Plan.SortByOp(source, _, _) => sourceRows(source)
    case Plan.CoGroupOp(left, right) => sourceRows(left) + sourceRows(right)
    case Plan.RelOp(_, sources) => sources.iterator.map(sourceRows).sum

  /**
   * Fails the action when in-memory leaf rows pass `maxInputRows`. A table scan is not estimated:
   * [[TableScanRun]] counts the rows the cursor yields and fails as soon as they pass the limit.
   * `None` does not check.
   */
  private def refuseInput(plan: Plan[?], query: QueryContext): Unit =
    query.options.maxInputRows.foreach { limit =>
      val observed = TableScanRun.inMemoryRows(plan)
      if observed > limit then throw new RowLimitExceededException(limit, observed, input = true)
    }

  /** Fails the action when returned rows pass `maxResultRows`. `None` does not check. */
  private def refuseResult(observed: Long, query: QueryContext): Unit =
    query.options.maxResultRows.foreach { limit =>
      if observed > limit then throw new RowLimitExceededException(limit, observed, input = false)
    }

  private def resultRows(parts: Seq[Partition[?]]): Long =
    parts.iterator.map(part => part.data.size.toLong).sum

  def execute[A](plan: Plan[A]): Seq[A] =
    runPublic(plan) { query =>
      val rows = collectBound(plan, query)
      refuseResult(rows.size.toLong, query)
      rows
    }

  private def collectBound[A](plan: Plan[A], query: QueryContext): Seq[A] =
    TableScanRun.withBound(plan) { bound =>
      bound match
        case s: Plan.Source[A] if s.partitions.isInstanceOf[StreamedPartitions] =>
          collectStream[A](s.partitions.asInstanceOf[StreamedPartitions], query)
        case _ =>
          collectParts(executePartitionsBound(bound, query))
    }

  def executePartitions[A](plan: Plan[A]): Seq[Partition[A]] =
    runPublic(plan) { query =>
      val parts = executePartitions(plan, query)
      refuseResult(resultRows(parts), query)
      parts
    }

  /**
   * Streams a wide-row plan to `consume` one batch of rows at a time. A scan and a narrow
   * relational chain pull batches from the source cursor; a plan the engine stages first runs as
   * usual and its result partitions are handed over one at a time. Nothing is collected into one
   * whole-result row vector.
   */
  override def foreachRowBatch(plan: Plan[Row])(consume: Iterator[Row] => Unit): Unit =
    runPublic(plan) { query =>
      TableScanRun.withBound(plan) { bound =>
        val observed = new AtomicLong(0L)
        val limit = query.options.maxResultRows
        def checked(rows: Iterator[Row]): Iterator[Row] = new Iterator[Row]:
          def hasNext: Boolean = rows.hasNext
          def next(): Row =
            CancellationToken.checkCurrent()
            val row = rows.next()
            val total = observed.incrementAndGet()
            limit.foreach { allowed =>
              if total > allowed then
                throw new RowLimitExceededException(allowed, total, input = false)
            }
            row
        streamBound(bound, query, rows => consume(checked(rows)))
      }
    }

  private def streamBound(
      plan: Plan[Row],
      query: QueryContext,
      emit: Iterator[Row] => Unit,
  ): Unit =
    plan match
      case op: Plan.RelOp[?] => streamRel(op.rel, op.sources, plan, query, emit)
      case other => streamAny(other, query, emit)

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Any"))
  private def streamAny[A](
      plan: Plan[A],
      query: QueryContext,
      emit: Iterator[A] => Unit,
  ): Unit =
    plan match
      case source: Plan.Source[?] =>
        streamPartitions(source.partitions, emit)
      case op: Plan.FilterOp[?] =>
        streamAny(op.source, query, rows => emit(rows.filter(op.p)))
      case op: Plan.MapOp[?, ?] =>
        val typed = op.asInstanceOf[Plan.MapOp[Any, A]]
        streamAny(typed.source, query, rows => emit(rows.map(typed.f)))
      case op: Plan.FlatMapOp[?, ?] =>
        val typed = op.asInstanceOf[Plan.FlatMapOp[Any, A]]
        streamAny(
          typed.source,
          query,
          rows => emit(rows.flatMap(row => typed.f(row).iterator)),
        )
      case other =>
        streamPartitions(executePartitionsBound(other, query), emit)

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def streamPartitions[A](
      parts: Seq[Partition[A]],
      emit: Iterator[A] => Unit,
  ): Unit =
    parts match
      case stream: StreamedPartitions =>
        val iterator = stream.iterator.asInstanceOf[Iterator[Partition[A]]]
        try
          while iterator.hasNext do
            CancellationToken.checkCurrent()
            emitPartition(iterator.next(), emit)
        finally stream.close()
      case seq => seq.foreach(part => emitPartition(part, emit))

  private def emitPartition[A](part: Partition[A], emit: Iterator[A] => Unit): Unit =
    emit(part.data.iterator)

  private def streamRel(
      rel: Rel,
      sources: Vector[Plan[?]],
      bound: Plan[Row],
      query: QueryContext,
      emit: Iterator[Row] => Unit,
  ): Unit =
    val streamed =
      if query.conf.columnarExecution then
        PhysicalPlanner.physical(rel, sources) match
          case (Some(op), rest) if rest.isEmpty =>
            Executor.compiled(op).flatMap(streamingTree)
          case _ => None
      else None
    streamed match
      case Some((stream, pieces)) =>
        ExecutorBounded.streamChain(stream, pieces, query, emit)
      case None =>
        streamPartitions(executePartitionsBound(bound, query), emit)

  private def streamingTree(
      tree: Executor.Tree,
  ): Option[(StreamedPartitions, Vector[Executor.Piece])] =
    val found = tree match
      case Executor.Tree.Scan(scan) =>
        scan.partitions match
          case stream: StreamedPartitions => Some((stream, Vector.empty[Executor.Piece]))
          case _ => None
      case Executor.Tree.Chain(Executor.Tree.Scan(scan), pieces) =>
        scan.partitions match
          case stream: StreamedPartitions => Some((stream, pieces))
          case _ => None
      case _ => None
    found.filter { (_, pieces) =>
      pieces.forall {
        case _: Executor.Piece.Narrow => true
        case _ => false
      }
    }

  override def executeColumnBatches(plan: Plan[Row]): Option[Vector[ColumnarBatch]] =
    runPublic(plan) { query =>
      if !query.conf.columnarExecution then None
      else
        TableScanRun.withBound(plan) { bound =>
          bound match
            case Plan.RelOp(rel, sources) =>
              PhysicalPlanner.physical(rel, sources) match
                case (Some(op), rest) if rest.isEmpty =>
                  Executor.columnarBatches(op, query).map { batches =>
                    refuseResult(batches.iterator.map(_.rowCount.toLong).sum, query)
                    batches
                  }
                case _ => None
            case _ => None
        }
    }

  override def executeWideInputs(plan: Plan[Row]): Option[Vector[WideInput]] =
    runPublic(plan) { query =>
      if !query.conf.columnarExecution then None
      else TableScanRun.withBound(plan)(bound => wideInputs(bound, query))
    }

  private def wideInputs(bound: Plan[Row], query: QueryContext): Option[Vector[WideInput]] =
    bound match
      case Plan.RelOp(rel, sources) =>
        PhysicalPlanner.physical(rel, sources) match
          case (Some(op), rest) if rest.isEmpty =>
            WideFields.known(bound).flatMap { fields =>
              ColumnSliceInputs.inputs(Executor.batches(op, query), fields)
            }
          case _ => None
      case _ => None

  /** Reads every row of a streaming bare source into the result, releasing batches as it goes. */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def collectStream[A](stream: StreamedPartitions, query: QueryContext): Seq[A] =
    ResultRows.scoped(query.memory) { rows =>
      stream.iterator
        .flatMap(part => ExecutorBounded.tableOf(part).fold(part.data.toVector)(rows.of))
        .map(row => row.asInstanceOf[A])
        .toVector
    }

  private def collectParts[A](parts: Seq[Partition[A]]): Seq[A] =
    if parts.sizeCompare(1) == 0 then parts.headOption.fold(Vector.empty[A])(_.data.toVector)
    else parts.iterator.flatMap(_.data.iterator).toVector

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def drainStream[A](stream: StreamedPartitions, query: QueryContext): Seq[Partition[A]] =
    query.memory.holder { held =>
      stream.iterator.map { part =>
        ExecutorBounded.tableOf(part).foreach(held.add)
        part.asInstanceOf[Partition[A]]
      }.toVector
    }

  private[execution] def executePartitions[A](
      plan: Plan[A],
      query: QueryContext,
  ): Seq[Partition[A]] =
    TableScanRun.withBound(plan) { bound =>
      val parts = executePartitionsBound(bound, query)
      parts match
        case stream: StreamedPartitions => drainStream[A](stream, query)
        case other => other
    }

  private[execution] def executePartitionsBound[A](
      bound: Plan[A],
      query: QueryContext,
  ): Seq[Partition[A]] = {
    bound match {
      case s: Plan.Source[A] =>
        // A bare source needs no tasks; its partitions are the result
        s.partitions

      case Plan.MapPartitionsOp(source, f) =>
        RowBoundary.tail(source, f, query)

      case Plan.FlatMapOp(source, f) =>
        RowBoundary
          .flatMap(source, f, query)
          .getOrElse(fallback(query, bound)(runRow(bound, query)))

      case Plan.FlatMapValuesOp(source, f) =>
        RowBoundary
          .flatMapValues(source, f, query)
          .getOrElse(fallback(query, bound)(runRow(bound, query)))

      case Plan.SortByOp(source, keyFunc, ordering) =>
        RowBoundary
          .sortBy(source, keyFunc, ordering, query)
          .getOrElse(fallback(query, bound)(runRow(bound, query)))

      case Plan.CoGroupOp(left, right) =>
        RowBoundary
          .cogroup(left, right, query)
          .getOrElse(fallback(query, bound)(runRow(bound, query)))

      case Plan.MapOp(source, f) =>
        actOrFallback(bound, query, Executor.TypedAction.Collect())(
          RowBoundary.map(source, f, query).getOrElse(runRow(bound, query)),
        )

      case Plan.RelOp(
            Rel.Project(_, Vector((Expr.Opaque(mapFunction, _, _, _), _)), Some(ColumnPick.Value)),
            Vector(source),
          ) =>
        // A `mapValues` keeps the pair distribution. Executor first, then the decoded-child row
        // path, then the row plan.
        actOrFallback(bound, query, Executor.TypedAction.Collect())(
          mapValuesDecoded[A](source, mapFunction, query).getOrElse(runRow(bound, query)),
        )

      case Plan.RelOp(_, sources) if sources.isEmpty =>
        throw ScarletFailure.unsupported("Rel is not executed")

      // An element chain, a picked project, an aggregate, sort, distinct, or typed union runs on
      // the typed path. A typed union is the kindless node SQL writes for UNION ALL, over two
      // element scans; a SQL union keeps wide rel inputs and stays on [[PhysicalPlanner]].
      case Plan.RelOp(rel, _) if PhysicalPlanner.isElement(rel) || typedColumnar(rel) =>
        actOrFallback(bound, query, Executor.TypedAction.Collect())(runRow(bound, query))

      case Plan.RelOp(Rel.Join(_, _, _, _, _, _, place, _), _) if place != JoinPlace.Wide =>
        actOrFallback(bound, query, Executor.TypedAction.Collect())(
          RowBoundary.joinOneSide(bound, query).getOrElse(runRow(bound, query)),
        )

      // A typed set op stores the kindless node over two element scans; the wide branch keeps wide
      // rel inputs and stays on [[PhysicalPlanner]].
      case Plan.RelOp(Rel.Intersect(Rel.ElemScan(_), Rel.ElemScan(_), all), Vector(left, right)) =>
        actOrFallback(bound, query, Executor.TypedAction.Collect())(
          rowSet(left, right, query, present = true, all),
        )

      case Plan.RelOp(Rel.Except(Rel.ElemScan(_), Rel.ElemScan(_), all), Vector(left, right)) =>
        actOrFallback(bound, query, Executor.TypedAction.Collect())(
          rowSet(left, right, query, present = false, all),
        )

      case bound if JoinedSum.matches(bound) =>
        // The join sum stores the wide join and group shape SQL runs. Executor acts on that tree;
        // a decline runs the witnessed row plan the move replaced.
        actOrFallback(bound, query, Executor.TypedAction.Collect())(joinedSumRows[A](bound, query))

      case Plan.RelOp(rel, sources) =>
        relPartitions(rel, sources, query)

      case _ =>
        actOrFallback(bound, query, Executor.TypedAction.Collect())(
          RowBoundary.joinOneSide(bound, query).getOrElse(runRow(bound, query)),
        )
    }
  }

  /**
   * A `mapValues` over a decoded child, the row fallback for it. Plan is invariant; the source
   * produces the pairs of this result's element.
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def mapValuesDecoded[A](
      source: Plan[?],
      fn: AnyRef,
      query: QueryContext,
  ): Option[Seq[Partition[A]]] =
    RowBoundary
      .mapValues(
        source.asInstanceOf[Plan[(Any, Any)]],
        fn.asInstanceOf[Any => Any],
        query,
      )
      .map(_.map(part => part.asInstanceOf[Partition[A]]))

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.MutableDataStructures",
      "org.wartremover.warts.Var",
    ),
  )
  private def rowSet[A](
      left: Plan[?],
      right: Plan[?],
      query: QueryContext,
      present: Boolean,
      all: Boolean,
  ): Seq[Partition[A]] =
    // Plan is invariant. The sources of a typed set are that element's plans.
    val leftPlan = left.asInstanceOf[Plan[A]]
    val rightPlan = right.asInstanceOf[Plan[A]]
    if all then
      val remaining = scala.collection.mutable.HashMap.empty[A, Int]
      executePartitions(rightPlan, query).foreach { partition =>
        partition.data.foreach { row =>
          remaining.update(row, remaining.getOrElse(row, 0) + 1)
        }
      }
      val kept = scala.collection.mutable.ArrayBuffer.empty[A]
      executePartitions(leftPlan, query).foreach { partition =>
        partition.data.foreach { row =>
          val count = remaining.getOrElse(row, 0)
          if present then
            if count > 0 then
              kept += row
              remaining.update(row, count - 1)
          else if count > 0 then remaining.update(row, count - 1)
          else kept += row
        }
      }
      Seq(Partition(kept.toSeq))
    else
      val rightSeen = scala.collection.mutable.HashSet.empty[A]
      executePartitions(rightPlan, query).foreach { partition =>
        partition.data.foreach(row => rightSeen.add(row))
      }
      val first = scala.collection.mutable.LinkedHashSet.empty[A]
      executePartitions(leftPlan, query).foreach { partition =>
        partition.data.foreach { row =>
          if rightSeen.contains(row) == present then { val _ = first.add(row) }
        }
      }
      Seq(Partition(first.toSeq))

  def count[A](plan: Plan[A]): Long =
    runPublic(plan) { query =>
      TableScanRun.withBound(plan, neededOutput = Some(Set.empty))(bound =>
        countBound(bound, query),
      )
    }

  def explain(plan: Plan[?]): String =
    QueryExplain.of(plan, QueryContext.compatibility)

  def collectMeasured[A](plan: Plan[A]): Measured[Seq[A]] =
    runMeasured(plan)(query =>
      val started = System.nanoTime()
      val rows = collectBound(plan, query)
      (rows, System.nanoTime() - started, Some(rows.size.toLong)),
    )

  def countMeasured[A](plan: Plan[A]): Measured[Long] =
    runMeasured(plan)(query =>
      val started = System.nanoTime()
      val total = TableScanRun.withBound(plan, neededOutput = Some(Set.empty))(bound =>
        countBound(bound, query),
      )
      (total, System.nanoTime() - started, None),
    )

  /**
   * One measured action: its own query context with its own metrics sink, so concurrent measured
   * actions never mix numbers. The path is the planner's choice for the plan, the same decision
   * [[QueryExplain]] reports; the counters come from the action's own sink; the peak is read
   * before the job releases.
   */
  private def runMeasured[A](plan: Plan[?])(
      body: QueryContext => (A, Long, Option[Long]),
  ): Measured[A] =
    val context = QueryContext.of(EngineConfig.get, ScarletRuntime.get, QueryOptions.current)
    QueryMetricsListeners.notifyStart(context.queryId)
    try
      QueryContext.run(context) { query =>
        refuseInput(plan, query)
        val columnar = PhysicalPlanner.lower(plan, query).isDefined
        val inputRows = sourceRows(plan)
        val ran = body(query)
        ran._3.foreach(rows => refuseResult(rows, query))
        val sink = query.dedicatedMetrics match
          case Some(counting: CountingSink) => Some(counting)
          case _ => None
        noteSpillPublished(query)
        val metrics = ExecutionMetrics(
          wallTime = FiniteDuration(ran._2, NANOSECONDS),
          outputRows = ran._3,
          peakAccountedBytes = query.memory.highWaterBytes,
          spillFileCount = sink.fold(0L)(_.spillFileCount),
          spillByteCount = sink.fold(0L)(_.spillByteCount),
          publishedBatches = sink.fold(0L)(_.batchCount),
          columnarPath = columnar,
          queryId = query.queryId,
          inputRows = inputRows,
          fallbackCount = query.fallbackCount,
        )
        QueryMetricsListeners.notifyEnd(query.queryId, metrics)
        Measured(ran._1, metrics)
      }
    catch
      case failed: Exception =>
        noteQueryFailure(context, failed)
        throw failed

  /** A typed aggregate, sort, distinct, union, picked project, or slot filter. */
  private def typedColumnar(rel: Rel): Boolean = rel match
    case Rel.Project(_, _, Some(_)) => true
    case Rel.FilterOpaque(_, _, Some(_)) => true
    case Rel.Aggregate(_, _, _, Some(_)) => true
    // A typed count is the kindless group SQL writes for count(*), and a typed min or max is the
    // kindless group SQL writes for a grouped min or max, over an element scan: the typed path
    // runs them, like the kinded aggregates above. A SQL kindless group has a table scan input
    // and stays on [[PhysicalPlanner]].
    case Rel.Aggregate(Rel.ElemScan(_), _, _, None) => true
    case Rel.Sort(_, _, Some(_)) => true
    // A typed distinct is the kindless node SQL writes for SELECT DISTINCT, over an element
    // scan: the typed path runs it, like the kinded nodes above. A SQL kindless distinct has a
    // wide rel input and stays on [[PhysicalPlanner]].
    case Rel.Distinct(Rel.ElemScan(_)) => true
    // A typed union is the kindless node SQL writes for UNION ALL, over two element scans: the
    // typed path runs it, like the kinded nodes above. A SQL kindless union has wide rel inputs
    // and stays on [[PhysicalPlanner]].
    case Rel.Union(Rel.ElemScan(_), Rel.ElemScan(_)) => true
    case _ => false

  /** A typed set operation, which also counts through the same columnar count. */
  private def typedSet(rel: Rel): Boolean = rel match
    // A typed set op stores the kindless node over two element placeholders; the wide branch
    // keeps wide rel inputs and stays on [[PhysicalPlanner]].
    case Rel.Intersect(Rel.ElemScan(_), Rel.ElemScan(_), _) |
        Rel.Except(Rel.ElemScan(_), Rel.ElemScan(_), _) =>
      true
    case _ => false

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def relPartitions[A](
      rel: Rel,
      sources: Vector[Plan[?]],
      query: QueryContext,
  ): Seq[Partition[A]] =
    PhysicalPlanner.partitions(rel, sources, query).asInstanceOf[Seq[Partition[A]]]

  private def countBound[A](bound: Plan[A], query: QueryContext): Long =
    bound match
      case Plan.RelOp(_, sources) if sources.isEmpty =>
        throw ScarletFailure.unsupported("Rel is not executed")
      case Plan.RelOp(rel, _)
          if PhysicalPlanner.isElement(rel) || typedColumnar(rel) ||
            typedSet(rel) =>
        actOrFallback(bound, query, Executor.TypedAction.Count)(countAfterMiss(bound, query))
      case Plan.RelOp(Rel.Join(_, _, _, _, _, _, place, _), _) if place != JoinPlace.Wide =>
        actOrFallback(bound, query, Executor.TypedAction.Count)(countAfterMiss(bound, query))
      case bound if JoinedSum.matches(bound) =>
        actOrFallback(bound, query, Executor.TypedAction.Count)(
          countBound(JoinedSum.rowPlan(bound), query),
        )
      case Plan.RelOp(rel, sources) =>
        PhysicalPlanner.rowCount(rel, sources, query)
      case _ =>
        actOrFallback(bound, query, Executor.TypedAction.Count)(countAfterMiss(bound, query))

  /**
   * Count when no columnar count exists. `repartition`, `coalesce`, and `partitionBy` keep every
   * row, including a null key, so the count is the child's count and no shuffle is written. A wide
   * project keeps every row and only drops columns, so the count is the child's count. A `map` is
   * not peeled: a refused map runs once per row.
   */
  private def countAfterMiss[A](plan: Plan[A], query: QueryContext): Long =
    widthChild(plan) match
      case Some(child) => countBound(child, query)
      case None =>
        RowBoundary
          .afterMiss(plan, query)
          .foldLeft(0L)((total, partition) => total + partition.data.size)

  private def widthChild(plan: Plan[?]): Option[Plan[?]] =
    plan match
      case Plan.RepartitionOp(source, _) => Some(source)
      case Plan.CoalesceOp(source, _) => Some(source)
      case Plan.PartitionByOp(source, _) => Some(source)
      case _ => None

  /**
   * Folds every row of `plan` into `zero` with `add`. Inlined, so call sites keep one fold loop.
   */
  private inline def rowSum[T, Z](plan: Plan[T], query: QueryContext, zero: Z)(
      inline add: (Z, T) => Z,
  ): Z =
    rowPartitions(plan, query).foldLeft(zero) { (total, partition) =>
      partition.data.foldLeft(total)((acc, value) => add(acc, value))
    }

  def sumInt(plan: Plan[Int]): Long =
    runPublic(plan) { query =>
      Executor
        .act(plan, query, Executor.TypedAction.SumInt)
        .getOrElse(
          rowSum(plan, query, 0L)((acc, value) => acc + value.toLong),
        )
    }

  def sumLong(plan: Plan[Long]): Long =
    runPublic(plan) { query =>
      Executor
        .act(plan, query, Executor.TypedAction.SumLong)
        .getOrElse(
          rowSum(plan, query, 0L)((acc, value) => acc + value),
        )
    }

  def sumWideLong(plan: Plan[Row], ordinal: Int): Long =
    runPublic(plan) { query =>
      WideSum.longColumn(plan, ordinal, query).getOrElse {
        // A join under this sum is not a stage. The partition path runs that join on rows.
        executePartitions(plan, query).foldLeft(0L) { (total, partition) =>
          partition.data.foldLeft(total)((acc, row) => addLongCell(acc, row, ordinal))
        }
      }
    }

  private def cellAt(row: Row, ordinal: Int): Cell =
    row.cells.lift(ordinal).getOrElse {
      throw ScarletFailure.user(s"column $ordinal outside width ${row.cells.size}")
    }

  private def addLongCell(total: Long, row: Row, ordinal: Int): Long =
    cellAt(row, ordinal) match
      case Cell.Int64(value) => total + value
      case Cell.Null => total
      case other =>
        throw ScarletFailure.user(s"column $ordinal is $other, expected a long")

  def minWideInt(plan: Plan[Row], ordinal: Int): Int =
    runPublic(plan)(query =>
      WideExtremum.minInt(plan, ordinal, query).getOrElse(ints(plan, ordinal, true, query)),
    )

  def maxWideInt(plan: Plan[Row], ordinal: Int): Int =
    runPublic(plan)(query =>
      WideExtremum.maxInt(plan, ordinal, query).getOrElse(ints(plan, ordinal, false, query)),
    )

  def minWideLong(plan: Plan[Row], ordinal: Int): Long =
    runPublic(plan)(query =>
      WideExtremum.minLong(plan, ordinal, query).getOrElse(longs(plan, ordinal, true, query)),
    )

  def maxWideLong(plan: Plan[Row], ordinal: Int): Long =
    runPublic(plan)(query =>
      WideExtremum.maxLong(plan, ordinal, query).getOrElse(longs(plan, ordinal, false, query)),
    )

  def countWideDistinct(plan: Plan[Row], ordinal: Int): Long =
    runPublic(plan) { query =>
      // A bare table scan counts the one column from its cursor. Binding the whole plan first
      // would pad every other column with nulls, and the row fold would box each cell. Columnar
      // execution off keeps that fold, so the row path stays the oracle.
      val projected =
        if query.conf.columnarExecution then TableScanRun.countProjected(plan, ordinal) else None
      // The row fold binds the plan itself. Folding a plan this method already bound would open
      // that scan a second time.
      projected
        .orElse {
          if query.conf.columnarExecution then
            TableScanRun.withBound(plan, neededOutput = Some(Set(ordinal))) { bound =>
              WideDistinctCount.count(bound, ordinal, query)
            }
          else None
        }
        .getOrElse(foldDistinct(plan, ordinal, query))
    }

  @SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
  private def foldDistinct(plan: Plan[Row], ordinal: Int, query: QueryContext): Long =
    val seen = mutable.HashSet.empty[Cell]
    rowPartitions(plan, query, Some(Set(ordinal))).foreach { partition =>
      partition.data.foreach { row =>
        if (ordinal < 0 || ordinal >= row.cells.size) then
          throw ScarletFailure.user(s"column $ordinal outside width ${row.cells.size}")
        noteDistinct(seen, row, ordinal)
      }
    }
    seen.size.toLong

  @SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
  private def noteDistinct(seen: mutable.HashSet[Cell], row: Row, ordinal: Int): Unit =
    val kind = row.fields.lift(ordinal).map(_.kind).getOrElse {
      throw ScarletFailure.user(s"column $ordinal outside width ${row.fields.size}")
    }
    kind match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Date |
          ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
        cellAt(row, ordinal) match
          case Cell.Null => ()
          case cell =>
            val _ = seen.add(cell)
      case other =>
        throw ScarletFailure.unsupported(s"distinct of $other is not supported")

  private def ints(plan: Plan[Row], ordinal: Int, least: Boolean, query: QueryContext): Int =
    extremum(rowPartitions(plan, query), ordinal, least, 0, "an int") { case Cell.Int32(value) =>
      value
    }(_ < _)

  private def longs(plan: Plan[Row], ordinal: Int, least: Boolean, query: QueryContext): Long =
    extremum(longPartitions(plan, query), ordinal, least, 0L, "a long") { case Cell.Int64(value) =>
      value
    }(_ < _)

  /**
   * Least or greatest non-null cell of one column, or `zero` when every cell is null. `less` is
   * the primitive compare, so a NaN never replaces a value and is kept only when it comes first.
   */
  private def extremum[T](
      partitions: Seq[Partition[Row]],
      ordinal: Int,
      least: Boolean,
      zero: T,
      expected: String,
  )(read: PartialFunction[Cell, T])(less: (T, T) => Boolean): T =
    partitions
      .foldLeft((zero, false)) { (state, partition) =>
        partition.data.foldLeft(state) { (acc, row) =>
          val (best, seen) = acc
          cellAt(row, ordinal) match
            case Cell.Null => acc
            case cell =>
              read.lift(cell) match
                case Some(value) =>
                  if !seen || (if least then less(value, best) else less(best, value)) then
                    (value, true)
                  else acc
                case None =>
                  throw ScarletFailure.user(
                    s"column $ordinal is $cell, expected $expected",
                  )
        }
      }
      ._1

  def sumDouble(plan: Plan[Double]): Double =
    runPublic(plan) { query =>
      Executor
        .act(plan, query, Executor.TypedAction.SumDouble)
        .getOrElse(
          rowSum(plan, query, 0.0)((acc, value) => acc + value),
        )
    }

  def sumFloat(plan: Plan[Float]): Float =
    runPublic(plan) { query =>
      Executor
        .act(plan, query, Executor.TypedAction.SumFloat)
        .getOrElse(
          rowSum(plan, query, 0.0f)((acc, value) => acc + value),
        )
    }

  def groupedSum(plan: Plan[(Int, Int)]): Long =
    runPublic(plan) { query =>
      Executor
        .act(plan, query, Executor.TypedAction.GroupedSum)
        .getOrElse(groupedSumOnRows(plan, query))
    }

  /**
   * Row fallback. Pair filters and pair maps are peeled like the wide path and run on present
   * cells, so a typed `(Int, Int)` pattern never unboxes a null to 0. Any other plan is executed
   * first, and its pairs are folded the same way.
   */
  private def groupedSumOnRows(plan: Plan[(Int, Int)], query: QueryContext): Long =
    val (base, steps) = PhysicalPlanner.peelPairOps(plan)
    base match
      case source: Plan.Source[_] if PhysicalPlanner.groupedPairSource(source) =>
        foldPartitions(source.partitions, steps)
      case _ =>
        foldPartitions(rowPartitions(plan, query), Nil)

  private def foldPartitions(partitions: Seq[Partition[?]], steps: List[PairStep]): Long =
    partitions.foldLeft(0L)((total, partition) => addRows(partition.data, steps, total))

  /**
   * Sum of present pairs. A null component drops the row before `steps`. Any other cell type
   * fails.
   *
   * Named erasure boundary. `(Int, Int)` erases its fields. `productElement` keeps a null
   * component visible without unboxing, and the two cells are matched in place so the row does not
   * allocate. A non-null cell is a reference, so the class-name cast is safe.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def addRows(rows: Iterable[?], steps: List[PairStep], total: Long): Long =
    def reject(role: String, cell: Any): Nothing =
      val found = cell match
        case null => "null"
        case other => other.asInstanceOf[AnyRef].getClass.getName
      throw ScarletFailure.user(s"grouped sum expected an Int $role, found $found")

    def one(row: Any): Long = row match
      case pair: Tuple2[?, ?] =>
        val key = pair.productElement(0)
        val value = pair.productElement(1)
        key match
          case null =>
            value match
              case null | _: Int => 0L
              case other => reject("value", other)
          case presentKey: Int =>
            value match
              case null => 0L
              case present: Int =>
                PairStep.valueAfter(presentKey, present, steps).fold(0L)(_.toLong)
              case other => reject("value", other)
          case other => reject("key", other)
      case other => reject("key", other)

    rows.foldLeft(total)((acc, row) => acc + one(row))

  /**
   * A group, join, sort, or limit under this fold is not a stage. The row scheduler names the
   * kernel that runs it, and that path returns the partitions.
   */
  private def longPartitions(plan: Plan[Row], query: QueryContext): Seq[Partition[Row]] =
    try rowPartitions(plan, query)
    catch
      case error: UnsupportedOperationException if rowKernel(error) =>
        executePartitions(plan, query)

  private def rowKernel(error: UnsupportedOperationException): Boolean =
    Option(error.getMessage).exists(text => text.contains("executed by"))

  private def rowPartitions[A](
      plan: Plan[A],
      query: QueryContext,
      neededOutput: Option[Set[Int]] = None,
  ): Seq[Partition[A]] =
    TableScanRun.withBound(plan, neededOutput = neededOutput) { bound =>
      rowPartitionsBound(bound, query) match
        case stream: StreamedPartitions => drainStream[A](stream, query)
        case parts => parts
    }

  private def rowPartitionsBound[A](bound: Plan[A], query: QueryContext): Seq[Partition[A]] =
    bound match {
      case source: Plan.Source[A] => source.partitions
      case bound if JoinedSum.matches(bound) =>
        // The column form is only lowered by the join-sum dispatch. The row actions run the
        // witnessed row plan the move replaced.
        joinedSumRows[A](bound, query)
      case Plan.RelOp(rel, _)
          if PhysicalPlanner.isElement(rel) || typedColumnar(rel) || typedSet(rel) =>
        runRow(bound, query)
      case Plan.RelOp(Rel.Join(_, _, _, _, _, _, place, _), _) if place != JoinPlace.Wide =>
        runRow(bound, query)
      case Plan.RelOp(rel, sources) if sources.nonEmpty =>
        relPartitions(rel, sources, query)
      case _ => runRow(bound, query)
    }

  private def runRow[A](plan: Plan[A], query: QueryContext): Seq[Partition[A]] =
    logger.info(
      s"DefaultExecutionService: query job=${query.jobId.toLong} row fallback; " +
        s"columnar lowering declined node=${planNode(plan)}",
    )
    new DAGScheduler(query).executePartitions(plan)

  def take[A](plan: Plan[A], n: Int): Seq[A] =
    if (n <= 0) Seq.empty
    else
      runPublic(plan) { query =>
        TableScanRun.withBound(plan, Some(n)) { bound =>
          val rows = actOrFallback(bound, query, Executor.TypedAction.Take[A](n)) {
            // First `n` rows of the split plan. Wrapping `it.take(n)` around `plan` first makes
            // the root opaque, and the row scheduler then publishes no child batch.
            if JoinedSum.matches(bound) then
              joinedSumRows[A](bound, query).iterator.flatMap(_.data.iterator).take(n).toSeq
            else
              RowBoundary.afterMiss(bound, query).iterator.flatMap(_.data.iterator).take(n).toSeq
          }
          refuseResult(rows.size.toLong, query)
          rows
        }
      }

  /**
   * The join sum's row-path partitions, typed as the plan's own element. The column form is only
   * ever stored as `(Int, Long)`, so the cast carries the element type the plan was stored with.
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def joinedSumRows[A](plan: Plan[?], query: QueryContext): Seq[Partition[A]] =
    runRow(JoinedSum.rowPlan(plan).asInstanceOf[Plan[A]], query)
}

/**
 * Registers the default execution service when the execution module is loaded. A service already
 * installed in [[com.ewoodbury.scarlet.core.internal.ExecutionService]] is left in place.
 */
private[scarlet] object DefaultExecutionService {

  /**
   * Installs this service only while the registry still holds its unregistered placeholder.
   * Repeated calls are idempotent.
   */
  def initialize(): Unit = {
    val _ = ExecutionService.registerIfEmpty(new DefaultExecutionService())
  }
}
