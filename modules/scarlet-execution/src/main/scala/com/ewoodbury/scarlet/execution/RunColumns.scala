package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong}

import scala.annotation.tailrec

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

import Executor.{Columns, Piece, Tree, eval, inPieces}
import NarrowPipeline.Step
import PairFold.PairOp

/**
 * The interpret arms of [[Executor]] and the fused column folds. [[interpret]] walks a lowered
 * [[PhysicalOp]] tree into [[Executor.Columns]]; the fold helpers run the count, sum, group, top,
 * and int-join folds over scan columns without copying rows out.
 */
private[execution] object RunColumns:

  /**
   * Runs a lowered [[PhysicalOp]] tree and encodes source partitions into columns.
   *
   * Named erasure boundary, shared with [[PhysicalPlanner]]. [[PhysicalPlanner.lower]] chooses the
   * tree and does not call user functions. [[interpret]] walks that tree and applies the operator
   * recorded on each node. An op with no arm throws `IllegalStateException`, which
   * [[Executor.act]] does not turn into a row-path fallback. A broadcast build table above
   * `broadcastBuildBudgetBytes` throws `IllegalStateException` the same way: both inputs are
   * already evaluated, and the budget covers that table only. A partition selector on an
   * aggregate, a join, or a sort fails a `require` guard with `IllegalArgumentException`, and that
   * is not a fallback either. A `ClassCastException` from a filter, or from a string map that
   * declares `String` and returns another value, is not a fallback and propagates; that function
   * may already have run. [[ColumnarFallback]] is the named form of a deliberate decline,
   * including a null value on a long or string outer join: the value columns are already encoded,
   * and the kernel is not chosen. An int outer join, shuffle-hash, broadcast, or sort-merge, on
   * the left, right, or full side, keeps the null. A null value on a long inner hash join stays
   * columnar. A clear validity bit is a null value, not an absence bit. A selected null on an int
   * inner join, and a null on the dense side of a mixed int hash join, stay a clear validity bit.
   * That bit is not absence. A null on a dropped row is not a decline. A null value on a string
   * inner hash or broadcast join stays columnar. String `reduceByKey` and string `groupByKey` with
   * a live null value are that fallback. A string outer join still declines a null value. A
   * string-pair filter keeps the null int. A value projection that kept a null int is that
   * fallback too. With spill off, an over-budget int, long, or string `countByKey` throws
   * `ClosedKernelRefusal`, which does not extend `ClassCastException`, so the action fails instead
   * of rerunning on rows. With spill on, an over-budget post-exchange bucket spills. A count table
   * that still does not fit throws `ClosedKernelRefusal`. The long estimate charges 8-byte keys.
   * The string estimate charges dictionary bytes. The running partial is `O(distinct keys)`.
   */
  private[execution] def interpret(
      op: PhysicalOp,
      selectedPartition: Option[Int] = None,
      preserveAbsence: Boolean = false,
  ): Columns =
    // A whole-row filter or a triple map asks the join to keep null values. A bare join does not,
    // and a slot filter does not: its kernel rejects a clear bit.
    val absence = preserveAbsence || op.requestsTripleAbsence
    interpretAt(
      op,
      selectedPartition,
      absence,
      ColumnUse.ordinals(op),
    )

  /**
   * `ordinals` is the scan demand of the root op. Recursive calls pass that same set. Recomputing
   * it on a child would forget a projection or a filter above the join.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.Throw"))
  private[execution] def interpretAt(
      op: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns = op match
    case PhysicalOp.Union(leftOp, rightOp) =>
      // A union is not partition-preserving, so take never drives it per partition. If a caller
      // ever passes a selected partition here, both sides would read their own partition i, which
      // is not a global union partition.
      ColumnsConcat(
        interpretAt(leftOp, selectedPartition, preserveAbsence, ordinals),
        interpretAt(rightOp, selectedPartition, preserveAbsence, ordinals),
      )
    case PhysicalOp.Dedupe(PhysicalOp.Exchange(child)) =>
      DistinctColumns.run(child, selectedPartition, preserveAbsence, ordinals)
    case _: PhysicalOp.Dedupe =>
      throw new ColumnarFallback("distinct needs an exchange")
    case PhysicalOp.Scan(kind, partitions) =>
      RunNarrow.scan(op, kind, partitions, selectedPartition, preserveAbsence, ordinals)
    // A string-pair filter is not [[FilterChain.accepts]]. A key or value stack stays in
    // [[StringPairWalk]]. A whole-row string stack is one selection pass there. A long-pair stack
    // of two or more atoms is one selection pass in [[FilterChain.run]]. A lone long-pair filter
    // still chains. A sort reads [[FilterChain.selected]], which does not compact.
    case physical @ PhysicalOp.Filter(child, _, _) if KindTable.stringPairs(child) =>
      StringPairWalk.filter(physical, selectedPartition, preserveAbsence, ordinals)
    case physical: PhysicalOp.Filter if FilterChain.accepts(physical) =>
      FilterChain.run(physical, selectedPartition, preserveAbsence, ordinals)
    case PhysicalOp.Project(child, mapper) =>
      RunNarrow.project(interpretAt(child, selectedPartition, preserveAbsence, ordinals), mapper)
    case PhysicalOp.Pipeline(child, steps) =>
      RunNarrow.interpretPipeline(child, steps, selectedPartition, preserveAbsence, ordinals)
    case PhysicalOp.Column(
          agg @ PhysicalOp.Agg(PhysicalOp.Exchange(child), AggForm.CountByKey, _),
          0,
        ) =>
      agg match
        case PhysicalOp.Agg(_, _, AggKind.GroupByKey) =>
          // Boundary guard: take refuses an aggregate, so a selector never reaches this arm.
          // The count node is the typed witness. This arm publishes distinct keys, not counts.
          require(selectedPartition.isEmpty, "a partition selector cannot run an aggregate")
          RunAggregate.groupKeyColumns(
            child,
            selectedPartition,
            preserveAbsence,
            ordinals,
          )
        case _ =>
          RunNarrow.pairProjection(
            agg,
            ordinal = 0,
            selectedPartition = selectedPartition,
            preserveAbsence = preserveAbsence,
            ordinals = ordinals,
          )
    case PhysicalOp.Column(group: PhysicalOp.WideGroup, ordinal) if CountByGroup.decodes(group) =>
      // The keys or values pick over a typed count: one column of the pair columns the bridge
      // publishes. The binder does not tag a wide group, so the planner routes this shape here.
      CountByGroup.project(group, ordinal, selectedPartition, preserveAbsence, ordinals)
    case PhysicalOp.Column(child, 0) =>
      RunNarrow.pairProjection(
        child,
        ordinal = 0,
        selectedPartition = selectedPartition,
        preserveAbsence = preserveAbsence,
        ordinals = ordinals,
      )
    case PhysicalOp.Column(child, 1) =>
      RunNarrow.pairProjection(
        child,
        ordinal = 1,
        selectedPartition = selectedPartition,
        preserveAbsence = preserveAbsence,
        ordinals = ordinals,
      )
    case PhysicalOp.MapValue(child, mapper) =>
      val input = interpretAt(child, selectedPartition, preserveAbsence, ordinals)
      if (IntLongParents.widened(child)) then IntLongParents.mapLong(input, mapper)
      else
        KindTable.mapValueArm(child) match
          case KindTable.MapValueArm.LongValues => RunNarrow.mapLongValues(input, mapper)
          case KindTable.MapValueArm.StringValues => StringPairWalk.mapValues(input, mapper)
          case KindTable.MapValueArm.IntValues => RunNarrow.mapIntValues(input, mapper)
    case PhysicalOp.IntLongMapValue(child, mapper) =>
      IntLongMapRun.columns(
        interpretAt(child, selectedPartition, preserveAbsence, ordinals),
        mapper,
      )
    case PhysicalOp.MapKey(child, mapper) =>
      MapIntKey.columns(
        interpretAt(child, selectedPartition, preserveAbsence, ordinals),
        mapper,
      )
    case group: PhysicalOp.WideGroup if CountByGroup.decodes(group) =>
      // A typed count over a pair stack: the SQL grouped-count operator, bridged to the pair
      // columns under it. A wide group never reaches this arm; it runs through the compiled tree.
      CountByGroup.columns(group, selectedPartition, preserveAbsence, ordinals)
    case group: PhysicalOp.WideGroupList if ExtremumByGroup.decodes(group) =>
      // A typed min or max over a pair stack: the SQL list-group operator, bridged to the pair
      // columns under it. A wide list group never reaches this arm; it runs through the
      // compiled tree.
      ExtremumByGroup.columns(group, selectedPartition, preserveAbsence, ordinals)
    case group: PhysicalOp.WideGroup if CountSumByGroup.decodes(group) =>
      // A typed count-sum over a pair stack: the SQL grouped-count-and-sum operator, bridged to
      // the pair columns under it. A wide group never reaches this arm; it runs through the
      // compiled tree.
      CountSumByGroup.columns(group, selectedPartition, preserveAbsence, ordinals)
    case _: PhysicalOp.Agg =>
      RunAggregate.run(op, selectedPartition, preserveAbsence, ordinals)
    case PhysicalOp.TypedJoin(leftChild, rightChild, choice, buildSide, hint) =>
      RunJoin.run(
        leftChild,
        rightChild,
        choice,
        buildSide,
        hint,
        selectedPartition,
        preserveAbsence,
        ordinals,
      )
    case _: PhysicalOp.Sort =>
      RunSort.run(op, selectedPartition, ordinals)
    case _ =>
      throw new IllegalStateException(
        s"no interpreter arm for ${op.shape}",
      )

  /** Row count of narrow steps over a scan, as row-range tasks that copy nothing out. */
  private[execution] def countNarrow(tree: Tree, query: QueryContext): Option[Long] =
    overNarrow(tree, query)(NarrowPipeline.count)

  /** Runs `f` on row ranges of a scan when one chunked pass runs every narrow step. */
  private[execution] def overNarrow(tree: Tree, query: QueryContext)(
      f: (Vector[ColumnField], ColumnBatch, Vector[Step], Int, Int) => Option[Long],
  ): Option[Long] = tree match
    case Tree.Scan(scan) =>
      scan.partitions match
        case stream: StreamedPartitions =>
          foldStream(stream, Vector.empty, query)(f)
        case _ => None
    case Tree.Chain(Tree.Scan(scan), Vector(Piece.Narrow(steps))) if fusesAll(scan, steps) =>
      scan.partitions match
        case stream: StreamedPartitions =>
          foldStream(stream, steps, query)(f)
        case _ =>
          val parts = inPieces(scan.partitions, query) { (slice, from, until) =>
            f(slice.fields, slice.batch, steps, from, until)
          }.flatten
          Option.when(parts.forall(_.isDefined))(parts.flatten.sum)
    case _ => None

  private def foldStream(
      stream: StreamedPartitions,
      steps: Vector[Step],
      query: QueryContext,
  )(
      f: (Vector[ColumnField], ColumnBatch, Vector[Step], Int, Int) => Option[Long],
  ): Option[Long] =
    val _ = query
    val fields = stream.schema
    val total = new AtomicLong(0L)
    val failed = new AtomicBoolean(false)
    val it = stream.iterator
    while it.hasNext && !failed.get() do
      val part = it.next()
      val batch = part.data match
        case columns: WideColumns => WideBatch.encode(columns)
        case _ => throw new IllegalStateException("a streamed scan batch must be wide columns")
      val counted =
        if steps.isEmpty then Some(batch.length.toLong)
        else f(fields, batch, steps, 0, batch.length)
      counted match
        case Some(value) => val _ = total.addAndGet(value)
        case None => val _ = failed.set(true)
    Option.when(!failed.get())(total.get())

  /**
   * Decided on an empty batch of the scan's fields, so no partition is encoded or packed here. An
   * empty first partition falls back to the staged path.
   */
  private def fusesAll(scan: PhysicalOp.Scan, steps: Vector[Step]): Boolean =
    scanFields(scan).exists(fields => NarrowPipeline.fusesAll(fields, emptyOf(fields), steps))

  private def scanFields(scan: PhysicalOp.Scan): Option[Vector[ColumnField]] =
    scan.partitions match
      case stream: StreamedPartitions => Some(stream.schema)
      case _ =>
        scan.partitions.headOption.flatMap(_.data match
          case table: WideColumns => Some(table.fields)
          case data =>
            data.iterator.collectFirst {
              case slice: WideColumnExchange.ColumnSlice => slice.fields
              case row: Row => row.fields
            })

  private def emptyOf(fields: Vector[ColumnField]): ColumnBatch =
    WideBatch.encode(WidePack.columns(Vector.empty, fields))

  /**
   * A group on an int or long key and measure right after the scan's narrow pass folds in that
   * pass. Each scan piece fills its own key table on the one scheduler, the tables merge, and the
   * groups split by the [[HashExchange]] bucket rule like the staged group. No survivor is copied
   * out or exchanged. Null keys drop and null measures only count, as in [[WideGroup]]. When the
   * staged group could spill (its estimate over every scan row), this is None and the staged path
   * with its spill twin runs instead. Below [[FoldRows]] scan rows the staged group runs: there
   * the fixed cost of the pieces and the merge is most of the query.
   */
  private val FoldRows = 1L << 15

  /** Fused group folds since the last [[resetFoldedGroupsForTest]], wide and typed pair alike. */
  private val foldedGroups = new AtomicInteger(0)

  private[execution] def foldedGroupsForTest: Int = foldedGroups.get()

  private[execution] def resetFoldedGroupsForTest(): Unit =
    foldedGroups.set(0)

  /** Fused affine sum folds since the last [[resetFoldedAffineSumsForTest]]. */
  private val foldedAffineSums = new AtomicInteger(0)

  private[execution] def foldedAffineSumsForTest: Int = foldedAffineSums.get()

  private[execution] def resetFoldedAffineSumsForTest(): Unit =
    foldedAffineSums.set(0)

  private[execution] def foldGroup(
      scan: PhysicalOp.Scan,
      steps: Vector[Step],
      key: Int,
      measure: Int,
      query: QueryContext,
  ): Option[Seq[Partition[WideColumnExchange.ColumnSlice]]] =
    foldGroupStaged(scan, steps, key, measure, query)

  private def foldGroupStaged(
      scan: PhysicalOp.Scan,
      steps: Vector[Step],
      key: Int,
      measure: Int,
      query: QueryContext,
  ): Option[Seq[Partition[WideColumnExchange.ColumnSlice]]] =
    val wide = (field: ColumnField) =>
      field.kind == ColumnKind.Int32 || field.kind == ColumnKind.Int64
    // A streamed scan is one-shot, so its row count is unknown and counting it would drain it;
    // like [[foldAffineSums]], the threshold applies to staged scans alone. The staged streamed
    // path collects every batch, so the fused fold is never worse there, and the spill estimate
    // cannot be priced from an unknown row count.
    val streamed = scan.partitions.isInstanceOf[StreamedPartitions]
    val rows =
      if streamed then FoldRows
      else scan.partitions.iterator.map(_.data.size.toLong).sum
    val estimate =
      if streamed then WideGroupSpill.retainedBytes(FoldRows.toInt, 2)
      else WideGroupSpill.retainedBytes(math.min(rows, Int.MaxValue.toLong).toInt, 2)
    for
      fields <- scanFields(scan)
      if rows >= FoldRows && fusesAll(scan, steps) && (streamed || !query.memory.shouldSpill(
        estimate,
      ))
      narrowed = NarrowPipeline.run(fields, emptyOf(fields), steps)._1
      keyField <- narrowed.lift(key).filter(wide)
      measureField <- narrowed.lift(measure).filter(wide)
      out <- WideAggregate.output(narrowed, key, measure)
    yield
      val _ = foldedGroups.incrementAndGet()
      query.memory.withReservation(estimate) {
        val intKey = keyField.kind == ColumnKind.Int32
        val tables = inPieces(scan.partitions, query) { (slice, from, until) =>
          val table = new WideGroup.Keys(intKey, measureField.kind)
          if !NarrowPipeline.fold(
              slice.fields,
              slice.batch,
              steps,
              key,
              measure,
              from,
              until,
              table,
            )
          then throw new IllegalStateException("a fused group's narrow pass did not fold")
          table
        }.flatten
        val batch = tables
          .reduceOption(_.merge(_))
          .getOrElse(new WideGroup.Keys(intKey, measureField.kind))
          .emit()
        val width = math.max(query.conf.defaultPartitions, 1)
        val par = math.max(query.conf.threadPoolSize, 1)
        val split =
          if batch.length == 0 then Vector.empty[ColumnBatch]
          else ColumnGroup.splitByKey(Vector(batch), out, 0, width, par)
        (0 until width).map { index =>
          val bucket = split.lift(index).getOrElse(ColumnSlices.empty(out))
          Partition(Seq(WideColumnExchange.ColumnSlice(out, bucket)))
        }
      }

  /**
   * A sum of `source + delta`, or `delta - source` when `negate`, with the computed value wrapped
   * as an int when `int32Result`.
   */
  private final case class Affine(source: Int, delta: Long, int32Result: Boolean, negate: Boolean)

  /**
   * A global list of sums whose sources are int or long batch columns, or `source + literal` and
   * `source - literal` computes of them, folds in the scan's narrow pass. Each piece feeds its
   * survivors' source values once through [[NarrowPipeline.foldAffine]] and every affine sum
   * updates from the wrapped value, so no computed column is materialized and each source is read
   * once. A null source skips its sums, a sum with no present row stays null, and the count is
   * every surviving row, as [[WideGroup.listed]] emits. None, and the staged group runs, when a
   * step is not a leading filter or an affine compute, a measure is not such a sum, or the scan is
   * below [[FoldRows]].
   */
  private[execution] def foldAffineSums(
      scan: PhysicalOp.Scan,
      steps: Vector[Step],
      measures: Vector[Measure],
      query: QueryContext,
  ): Option[Seq[Partition[WideColumnExchange.ColumnSlice]]] =
    if measures.isEmpty || !measures.forall(_.isInstanceOf[Measure.Sum]) then None
    else
      for
        fields <- scanFields(scan)
        shape <- affineShape(fields, steps, measures)
        out <- GroupShape.output(shape.narrowed, Vector.empty, measures)
        if out.size == measures.size + 1
        // A streamed scan is one-shot, so its row count is unknown; the fold state is only the
        // measures, so the threshold applies to staged scans alone.
        rows =
          if scan.partitions.isInstanceOf[StreamedPartitions] then FoldRows
          else scan.partitions.iterator.map(_.data.size.toLong).sum
        if rows >= FoldRows && (shape.filters.isEmpty || fusesAll(scan, shape.filters)) &&
          !query.memory.shouldSpill(measures.size.toLong * 32L + 1024L)
      yield
        val _ = foldedAffineSums.incrementAndGet()
        // Per-source measure plans, hoisted out of the row loop: each entry carries the
        // measure, the affine constants, and the int32-wrap flag, so a row reads only the
        // source value and one plan array.
        final case class MeasurePlan(
            measure: Int,
            delta: Long,
            deltaInt: Int,
            int32Result: Boolean,
            negate: Boolean,
        )
        val bySource: Map[Int, Array[MeasurePlan]] = shape.affines.zipWithIndex
          .groupBy(_._1.source)
          .view
          .mapValues { plans =>
            plans.map { (affine, measure) =>
              MeasurePlan(
                measure,
                affine.delta,
                affine.delta.toInt,
                affine.int32Result,
                affine.negate,
              )
            }.toArray
          }
          .toMap
        val pieces = inPieces(scan.partitions, query) { (slice, from, until) =>
          val sums = new Array[Long](measures.size)
          val seen = new Array[Boolean](measures.size)
          val count = new Array[Long](1)
          val sources = shape.sources.toArray
          val sink = new NarrowPipeline.AffineSink:
            def chunk(
                views: Array[NarrowPipeline.AffineSource],
                dense: Boolean,
                sel: Array[Int],
                n: Int,
            ): Unit =
              count(0) += n.toLong
              @tailrec def sumsLoopInt(
                  view: NarrowPipeline.AffineSource,
                  base: Int,
                  plans: Array[MeasurePlan],
                  mi: Int,
              ): Unit =
                if mi < plans.length then
                  val plan = plans(mi)
                  sums(plan.measure) += {
                    if plan.negate then
                      if plan.int32Result then (plan.deltaInt - view.ints(base)).toLong
                      else plan.delta - view.ints(base).toLong
                    else if plan.int32Result then (view.ints(base) + plan.deltaInt).toLong
                    else view.ints(base).toLong + plan.delta
                  }
                  seen(plan.measure) = true
                  sumsLoopInt(view, base, plans, mi + 1)
              @tailrec def sumsLoopLong(
                  view: NarrowPipeline.AffineSource,
                  base: Int,
                  plans: Array[MeasurePlan],
                  mi: Int,
              ): Unit =
                if mi < plans.length then
                  val plan = plans(mi)
                  sums(plan.measure) += {
                    if plan.negate then plan.delta - view.longs(base)
                    else view.longs(base) + plan.delta
                  }
                  seen(plan.measure) = true
                  sumsLoopLong(view, base, plans, mi + 1)
              @tailrec def rowsLoopInt(
                  view: NarrowPipeline.AffineSource,
                  plans: Array[MeasurePlan],
                  i: Int,
              ): Unit =
                if i < n then
                  val r = if dense then i else sel(i)
                  if view.pres == null || view.pres(r) then
                    sumsLoopInt(view, view.off + r, plans, 0)
                  rowsLoopInt(view, plans, i + 1)
              @tailrec def rowsLoopLong(
                  view: NarrowPipeline.AffineSource,
                  plans: Array[MeasurePlan],
                  i: Int,
              ): Unit =
                if i < n then
                  val r = if dense then i else sel(i)
                  if view.pres == null || view.pres(r) then
                    sumsLoopLong(view, view.off + r, plans, 0)
                  rowsLoopLong(view, plans, i + 1)
              @tailrec def viewsLoop(at: Int): Unit =
                if at < views.length then
                  val view = views(at)
                  val plans = bySource.getOrElse(sources(at), Array.empty[MeasurePlan])
                  if view.ints != null then rowsLoopInt(view, plans, 0)
                  else rowsLoopLong(view, plans, 0)
                  viewsLoop(at + 1)
              viewsLoop(0)
          if !NarrowPipeline.foldAffine(
              slice.fields,
              slice.batch,
              shape.filters,
              shape.sources,
              from,
              until,
              sink,
            )
          then throw new IllegalStateException("an affine sum's narrow pass did not fold")
          (sums, seen, count(0))
        }.flatten
        val total = new Array[Long](measures.size)
        val anySeen = new Array[Boolean](measures.size)
        val pieceArray = pieces.toArray
        @tailrec def addMeasure(m: Int, sums: Array[Long], seen: Array[Boolean]): Unit =
          if m < measures.size then
            total(m) += sums(m)
            anySeen(m) = anySeen(m) || seen(m)
            addMeasure(m + 1, sums, seen)
        @tailrec def merge(index: Int, rowCount: Long): Long =
          if index >= pieceArray.length then rowCount
          else
            val (sums, seen, count) = pieceArray(index)
            addMeasure(0, sums, seen)
            merge(index + 1, rowCount + count)
        val rowCount = merge(0, 0L)
        val columns: Vector[Column] =
          Vector(Int64Column.of(Array(rowCount), Validity.allValid(1), 1)) ++
            measures.indices.map { m =>
              Int64Column.of(Array(total(m)), Validity.packed(Array(anySeen(m))), 1)
            }
        Seq(
          Partition(
            Seq(
              WideColumnExchange.ColumnSlice(
                out,
                new ColumnBatch(columns.map(_.logicalType), columns, 1),
              ),
            ),
          ),
        )

  private final case class AffineShape(
      filters: Vector[Step],
      sources: Vector[Int],
      affines: Array[Affine],
      narrowed: Vector[ColumnField],
  )

  /** The affine shape of `steps` for `measures`, or None when any part is not affine. */
  private def affineShape(
      fields: Vector[ColumnField],
      steps: Vector[Step],
      measures: Vector[Measure],
  ): Option[AffineShape] =
    val width = fields.size
    val intKind = (ordinal: Int) =>
      fields.lift(ordinal).map(_.kind).exists {
        case ColumnKind.Int32 | ColumnKind.Int64 => true
        case _ => false
      }
    def affineAdd(
        left: Int,
        right: Int,
        subtract: Boolean,
        filters: Vector[Step],
        lits: Map[Int, (Long, Boolean)],
        affines: Map[Int, Affine],
    ): Option[(Vector[Step], Map[Int, (Long, Boolean)], Map[Int, Affine], Boolean)] =
      val ordinal = width + lits.size + affines.size
      // (source, literal, delta sign, negate): `source - literal` is source plus a negative
      // delta; `literal - source` negates the source and keeps a positive delta.
      val orders =
        if subtract then List((left, right, -1L, false), (right, left, 1L, true))
        else List((left, right, 1L, false), (right, left, 1L, false))
      orders.collectFirst {
        case (source, lit, sign, negate)
            if source < width && intKind(source) && lits.contains(lit) =>
          val (value, isInt32) = lits(lit)
          val int32Result = isInt32 && fields.lift(source).exists(_.kind == ColumnKind.Int32)
          (
            filters,
            lits,
            affines + (ordinal -> Affine(source, sign * value, int32Result, negate)),
            true,
          )
      }
    val walk = steps.foldLeft(
      Option(
        (
          Vector.empty[Step],
          Map.empty[Int, (Long, Boolean)],
          Map.empty[Int, Affine],
          false,
          Vector.empty[Vector[(Int, String)]],
        ),
      ),
    ) {
      case (Some((filters, lits, affines, computing, projects)), step) =>
        step match
          case Step.Filter(column, _) if !computing && column < width && projects.isEmpty =>
            Some((filters :+ step, lits, affines, computing, projects))
          case Step.Compute(expr, name) if projects.isEmpty =>
            val ordinal = width + lits.size + affines.size
            expr match
              case ColumnExpr.Lit(ColumnLiteral.Int32(value)) =>
                Some((filters, lits + (ordinal -> (value.toLong, true)), affines, true, projects))
              case ColumnExpr.Lit(ColumnLiteral.Int64(value)) =>
                Some((filters, lits + (ordinal -> (value, false)), affines, true, projects))
              case ColumnExpr.Add(left, right) =>
                affineAdd(left, right, subtract = false, filters, lits, affines).map {
                  case (f, l, a, c) =>
                    (f, l, a, c, projects)
                }
              case ColumnExpr.Sub(left, right) =>
                affineAdd(left, right, subtract = true, filters, lits, affines).map {
                  case (f, l, a, c) =>
                    (f, l, a, c, projects)
                }
              case _ => None
          case Step.Project(spec) =>
            Some((filters, lits, affines, computing, projects :+ spec))
          case _ => None
      case (None, _) => None
    }
    walk.flatMap { case (filters, _, affines, _, projects) =>
      val resolved = measures.map(_.source).map { ordinal =>
        val before = projects.reverse
          .foldLeft(Option(ordinal)) { (found, spec) =>
            found.flatMap(at => spec.lift(at).map(_._1))
          }
          .getOrElse(-1)
        affines
          .get(before)
          .orElse(
            Option.when(before < width && intKind(before))(
              Affine(before, 0L, fields.lift(before).exists(_.kind == ColumnKind.Int32), false),
            ),
          )
      }
      if resolved.exists(_.isEmpty) then None
      else
        val all = resolved.flatten
        Some(
          AffineShape(
            filters,
            all.map(_.source).distinct,
            all.toArray,
            NarrowPipeline.run(fields, emptyOf(fields), steps)._1,
          ),
        )
    }

  /**
   * A typed count over a compiled pair stack: every stripe of every partition folds into the group
   * kernel's own key table ([[WideGroup.Keys]]) on the query's pool through
   * [[PairFold.foldPairs]], the tables merge, and the merged groups emit once. The stripe wraps
   * the partition's owned arrays, so nothing of the input is copied out or exchanged. The
   * [[FoldRows]] threshold and the spill estimate are [[foldGroup]]'s, and below them this is
   * [[scala.None]] and the staged count path runs. A partition that is not an owned primitive pair
   * array is [[scala.None]] too: the staged path encodes those.
   */
  private[execution] def foldPairGroup(
      tree: Tree,
      query: QueryContext,
  ): Option[ColumnBatch] = tree match
    case Tree.Chain(Tree.Scan(scan), pieces) =>
      val (pairs, rest) = pieces.span { case Piece.Pair(_) => true; case _ => false }
      rest match
        case Vector(Piece.Group(key, measure, None, None, None)) =>
          val rows = scan.partitions.iterator.map(_.data.size.toLong).sum
          val estimate =
            WideGroupSpill.retainedBytes(math.min(rows, Int.MaxValue.toLong).toInt, 2)
          if rows >= FoldRows && !query.memory.shouldSpill(estimate) then
            val workers = math.max(query.conf.threadPoolSize, 1)
            // The piece policy of [[Executor.inPieces]]: a partition is cut when it is longer
            // than the span, into pieces of about `rows / workers` rows, at least `PieceRows`.
            // The typed pair fold cuts its stripes the way SQL's fused group cuts its pieces.
            val span = math.max(Executor.PieceRows.toLong, rows / workers + 1)
            foldPairStripes(
              scan,
              pairs.collect { case Piece.Pair(op) => op },
              key,
              measure,
              workers,
              span,
            )
              .map { merged =>
                val _ = foldedGroups.incrementAndGet()
                merged
              }
          else None
        case _ => None
    case _ => None

  private def foldPairStripes(
      scan: PhysicalOp.Scan,
      ops: Vector[PairOp],
      key: Int,
      measure: Int,
      workers: Int,
      span: Long,
  ): Option[ColumnBatch] =
    scan.sourceKind match
      case PhysicalOp.Kind.Pairs =>
        val arrays = scan.partitions.toVector.map { partition =>
          partition.data match
            case arrays: IntPairArrays => Some((arrays.keys, arrays.values))
            case _ => None
        }
        if arrays.forall(_.isDefined) then
          Some(foldIntStripes(arrays.flatten, ops, key, measure, workers, span))
        else None
      case PhysicalOp.Kind.LongPairs =>
        val arrays = scan.partitions.toVector.map { partition =>
          partition.data match
            case arrays: LongPairArrays => Some((arrays.keys, arrays.values))
            case _ => None
        }
        if arrays.forall(_.isDefined) then
          Some(foldLongStripes(arrays.flatten, ops, key, measure, workers, span))
        else None
      case _ => None

  private def foldIntStripes(
      arrays: Vector[(Array[Int], Array[Int])],
      ops: Vector[PairOp],
      key: Int,
      measure: Int,
      workers: Int,
      span: Long,
  ): ColumnBatch =
    val stripes: Vector[(ColumnBatch, Int, Int)] = arrays.flatMap { (keys, values) =>
      val length = keys.length
      if length == 0 then Vector.empty
      else
        // The wrap retains the partition arrays; the fold writes only chunk scratch.
        val all = Validity.allValid(length)
        val batch = new ColumnBatch(
          IntPairSchema,
          Vector(Int32Column.of(keys, all, length), Int32Column.of(values, all, length)),
          length,
        )
        stripeWindows(batch, length, span)
    }
    foldStripes(
      stripes,
      ops,
      key,
      measure,
      workers,
      () => new WideGroup.Keys(true, ColumnKind.Int32),
    )

  private def foldLongStripes(
      arrays: Vector[(Array[Long], Array[Long])],
      ops: Vector[PairOp],
      key: Int,
      measure: Int,
      workers: Int,
      span: Long,
  ): ColumnBatch =
    val stripes: Vector[(ColumnBatch, Int, Int)] = arrays.flatMap { (keys, values) =>
      val length = keys.length
      if length == 0 then Vector.empty
      else
        val all = Validity.allValid(length)
        val batch = new ColumnBatch(
          LongPairSchema,
          Vector(Int64Column.of(keys, all, length), Int64Column.of(values, all, length)),
          length,
        )
        stripeWindows(batch, length, span)
    }
    foldStripes(
      stripes,
      ops,
      key,
      measure,
      workers,
      () => new WideGroup.Keys(false, ColumnKind.Int64),
    )

  /**
   * The contiguous windows of one batch the [[Executor.inPieces]] span policy cuts: the whole
   * batch when it is not longer than `span`, else pieces of `span` rows in source order, the last
   * one shorter.
   */
  private def stripeWindows(
      batch: ColumnBatch,
      length: Int,
      span: Long,
  ): Vector[(ColumnBatch, Int, Int)] =
    if length.toLong <= span then Vector((batch, 0, length))
    else
      val step = span.toInt
      Vector.tabulate((length + step - 1) / step) { piece =>
        val from = piece * step
        (batch, from, math.min(length, from + step))
      }

  private def foldStripes(
      stripes: Vector[(ColumnBatch, Int, Int)],
      ops: Vector[PairOp],
      key: Int,
      measure: Int,
      workers: Int,
      open: () => WideGroup.Keys,
  ): ColumnBatch =
    val tables = MorselScheduler.map(stripes, workers) { (_, stripe) =>
      val (batch, from, until) = stripe
      val table = open()
      PairFold.foldPairs(batch, ops.toList, key, measure, from, until, table)
      table
    }
    tables
      .reduceOption((left, right) => left.merge(right))
      .getOrElse(open())
      .emit()

  private val IntPairSchema = Vector(LogicalType.Int32, LogicalType.Int32)

  private val LongPairSchema = Vector(LogicalType.Int64, LogicalType.Int64)

  /**
   * `order by value desc, key limit count` over two int columns right after the scan's narrow
   * pass, selecting only those two columns, folds in that pass: each scan piece feeds its
   * survivors to the typed take heap ([[IntTopN.Best]]) and nothing is copied out. Equal ranks are
   * equal pairs, so the order matches the staged sort. A null key or value, or fewer than
   * [[FoldRows]] scan rows, is None and the staged sort and limit run. Without a select above the
   * limit, the narrow pass itself must end with only those two columns.
   */
  private[execution] def foldTop(
      scan: PhysicalOp.Scan,
      steps: Vector[Step],
      key: Int,
      value: Int,
      count: Int,
      project: Option[Vector[(Int, String)]],
      query: QueryContext,
  ): Option[Seq[Partition[WideColumnExchange.ColumnSlice]]] =
    foldTopStaged(scan, steps, key, value, count, project, query)

  private def foldTopStaged(
      scan: PhysicalOp.Scan,
      steps: Vector[Step],
      key: Int,
      value: Int,
      count: Int,
      project: Option[Vector[(Int, String)]],
      query: QueryContext,
  ): Option[Seq[Partition[WideColumnExchange.ColumnSlice]]] =
    // A streamed scan is one-shot, so its row count is unknown and counting it would drain it;
    // the heap state is only `count` pairs, so the row threshold applies to staged scans alone.
    val streamed = scan.partitions.isInstanceOf[StreamedPartitions]
    val rows =
      if streamed then FoldRows
      else scan.partitions.iterator.map(_.data.size.toLong).sum
    for
      fields <- scanFields(scan)
      if count > 0 && rows >= FoldRows && key != value && fusesAll(scan, steps)
      narrowed = NarrowPipeline.run(fields, emptyOf(fields), steps)._1
      select = project.getOrElse(narrowed.zipWithIndex.map((f, at) => (at, f.name)))
      if select.forall((ordinal, _) => ordinal == key || ordinal == value)
      if Vector(key, value).forall(narrowed.lift(_).exists(_.kind == ColumnKind.Int32))
      sinks = inPieces(scan.partitions, query) { (slice, from, until) =>
        val sink = new IntTopN.Best(math.max(1, math.min(count, until - from)))
        if !NarrowPipeline.fold(slice.fields, slice.batch, steps, key, value, from, until, sink)
        then throw new IllegalStateException("a fused top's narrow pass did not fold")
        sink
      }.flatten
      if !sinks.exists(_.sawNull)
    yield
      val pairs = IntTopN.packedPairs(sinks.map(_.ranked), count)
      val out = select.map { (ordinal, name) =>
        narrowed
          .lift(ordinal)
          .getOrElse(
            throw new IllegalStateException(s"column $ordinal outside width ${narrowed.size}"),
          )
          .copy(name = name)
      }
      val columns = select.map { (ordinal, _) =>
        pairs.columns
          .lift(if ordinal == key then 0 else 1)
          .getOrElse(throw new IllegalStateException("missing packed pair column"))
      }
      ColumnSlices.one(
        out,
        new ColumnBatch(out.map(_ => LogicalType.Int32), columns, pairs.length),
      )

  /**
   * Row count, or the sum of long column `ordinal`, of an int inner join by [[JoinScalar]],
   * without writing the match columns. A project, compute, or sort above a counted join keeps the
   * count. A summed join reads its sides from scans. Any other tree, an outer join, or a moved
   * step that throws uses the staged batches.
   */
  private[execution] def foldIntJoin(
      tree: Tree,
      ordinal: Option[Int],
      query: QueryContext,
  ): Option[Long] =
    tree match
      case Tree.Join(left, right, leftKey, rightKey, _, false, _) =>
        joinFold(left, right, leftKey, rightKey, Vector.empty, ordinal, query)
      case Tree.Chain(Tree.Join(left, right, leftKey, rightKey, _, false, _), pieces) =>
        joinSteps(pieces).flatMap(joinFold(left, right, leftKey, rightKey, _, ordinal, query))
      case Tree.Chain(input, pieces) if ordinal.isEmpty && keepsRows(pieces) =>
        foldIntJoin(input, None, query)
      case _ => None

  /**
   * Distinct count of one int column.
   *
   * [[DistinctKernel.ints]] keeps one null and collapses repeats, which is the same cardinality as
   * [[WideUnique]] on that column. A wider row stays on the staged batches. A project or sort
   * above the distinct does not change the count.
   */
  private[execution] def countIntDistinct(tree: Tree, query: QueryContext): Option[Long] =
    tree match
      // Narrow steps over a scan: each scan piece filters and dedupes on the scheduler, as a count
      // does, so only the small per-piece sets meet in the last dedupe.
      case Tree.Distinct(Tree.Chain(Tree.Scan(scan), Vector(Piece.Narrow(steps))))
          if fusesAll(scan, steps) =>
        val pieces = inPieces(scan.partitions, query) { (slice, from, until) =>
          val out = NarrowPipeline.run(slice.fields, slice.batch, steps, from, until)._2
          if oneInt32(out) && out.length > 0 then DistinctKernel.ints(Vector(out), 1)
          else Vector(out)
        }
        distinctInts(pieces.flatten.flatten)
      // A streamed input is one-shot: evaluating it here would drain it, so the staged
      // caller must read it once instead.
      case Tree.Distinct(input) if !isStreamed(input) =>
        distinctInts(ColumnSlices.batches(eval(input, query)))
      case Tree.Chain(input, pieces) if keepsRows(pieces) =>
        countIntDistinct(input, query)
      case _ => None

  /** Whether `tree` reads a one-shot streamed scan. */
  private def isStreamed(tree: Tree): Boolean = tree match
    case Tree.Scan(scan) => scan.partitions.isInstanceOf[StreamedPartitions]
    case Tree.Chain(input, _) => isStreamed(input)
    case _ => false

  private def distinctInts(batches: Seq[ColumnBatch]): Option[Long] =
    if batches.forall(oneInt32) then
      val present = batches.iterator.filter(_.length > 0).toVector
      val counted = DistinctKernel.ints(present, 1)
      Some(counted.foldLeft(0L)((total, batch) => total + batch.length.toLong))
    else None

  private def oneInt32(batch: ColumnBatch): Boolean =
    batch.schema.length == 1 && batch.schema.lift(0).exists {
      case LogicalType.Int32 => true
      case _ => false
    }

  private def keepsRows(pieces: Vector[Piece]): Boolean =
    pieces.forall {
      case Piece.Narrow(steps) =>
        steps.forall {
          case Step.Project(_) | Step.Compute(_, _) => true
          case Step.Filter(_, _) => false
        }
      case Piece.Sort(_) => true
      case _ => false
    }

  /** Narrow steps above a join. [[None]] when a limit or group sits there. */
  private def joinSteps(pieces: Vector[Piece]): Option[Vector[Step]] =
    pieces.foldLeft(Option(Vector.empty[Step])) { (acc, piece) =>
      acc.flatMap { found =>
        piece match
          case Piece.Narrow(more) => Some(found ++ more)
          case Piece.Sort(_) => Some(found)
          case _ => None
      }
    }

  private def joinFold(
      left: Tree,
      right: Tree,
      leftKey: Int,
      rightKey: Int,
      steps: Vector[Step],
      ordinal: Option[Int],
      query: QueryContext,
  ): Option[Long] =
    for
      (leftIn, leftBelow, leftFields) <- sideInput(left, ordinal.isEmpty, query)
      (rightIn, rightBelow, rightFields) <- sideInput(right, ordinal.isEmpty, query)
      if intKey(leftFields, leftKey) && intKey(rightFields, rightKey)
      fold <- JoinScalar.plan(leftFields, rightFields, leftKey, rightKey, steps, ordinal)
      total <-
        try
          val leftTally = tallied(leftIn, leftBelow, fold.left, query)
          JoinScalar.total(fold, leftTally, tallied(rightIn, rightBelow, fold.right, query))
        catch case _: IllegalArgumentException | _: ArithmeticException => None
    yield total

  /**
   * A join side's input partitions, the narrow steps still to run on them, and the fields after
   * those steps. A side that is not a scan is evaluated only when `staged` allows it.
   */
  private def sideInput(
      tree: Tree,
      staged: Boolean,
      query: QueryContext,
  ): Option[(Seq[Partition[?]], Vector[Step], Vector[ColumnField])] =
    def scanned(scan: PhysicalOp.Scan, steps: Vector[Step]) =
      // `tallied` runs through [[Executor.inPieces]], which iterates a streamed scan once, so a
      // streamed side folds the same tally as a staged one.
      scanFields(scan).map { fields =>
        (scan.partitions, steps, NarrowPipeline.run(fields, emptyOf(fields), steps)._1)
      }
    tree match
      case Tree.Scan(scan) => scanned(scan, Vector.empty)
      case Tree.Chain(Tree.Scan(scan), Vector(Piece.Narrow(steps))) => scanned(scan, steps)
      case _ if staged =>
        val parts = eval(tree, query)
        ColumnSlices.fieldsOption(parts).map(fields => (parts, Vector.empty[Step], fields))
      case _ => None

  /** One side's per-key totals: each scan piece fills a tally on the one scheduler, then merge. */
  private def tallied(
      inputs: Seq[Partition[?]],
      below: Vector[Step],
      side: JoinScalar.Side,
      query: QueryContext,
  ): JoinScalar.Tally =
    val steps = below ++ side.steps
    inPieces(inputs, query)((slice, from, until) =>
      JoinScalar.tally(slice.fields, slice.batch, steps, side, from, until),
    ).flatten.reduceOption(_.merge(_)).getOrElse(new JoinScalar.Tally(side.value.isDefined))

  private def intKey(fields: Vector[ColumnField], ordinal: Int): Boolean =
    fields.lift(ordinal).exists(_.kind == ColumnKind.Int32)
