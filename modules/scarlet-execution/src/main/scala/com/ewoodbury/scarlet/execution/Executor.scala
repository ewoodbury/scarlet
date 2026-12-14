package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicInteger

import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.*

/**
 * Runs every wide physical tree: scan, filter, project, compute, limit, group, join, sort, union,
 * distinct, intersect, except, and window, as stages of column batches. This is the only wide
 * executor; a tree it does not accept is refused.
 *
 * Narrow steps between limits run on each partition's batch. A limit is the next stage:
 * [[WideOrder.limit]] gathers the already-local batches in memory to one partition, without a
 * [[com.ewoodbury.scarlet.runtime.api.ShuffleService]] write. The next narrow step sees that
 * partition. A group uses the [[com.ewoodbury.scarlet.columnar.HashExchange]] bucket rule, in
 * memory. A keyed group emits one partition per shuffle bucket. A global group stays one
 * partition. Neither group writes through the shuffle. A hash join uses the [[WideJoin]] kernels
 * and the same bucket rule, in memory, and emits one partition per shuffle bucket. A broadcast
 * join probes the already-local build and gathers to one partition. Neither join writes through
 * the shuffle. A sort emits one partition without a range shuffle. Rows are decoded only at the
 * action boundary.
 */
private[execution] object Executor:

  export NarrowPipeline.Step

  /** A typed action. Each keeps its fused finish; [[act]] declines with [[scala.None]]. */
  enum TypedAction[R]:
    case Collect[A]() extends TypedAction[Seq[Partition[A]]]
    case Count extends TypedAction[Long]
    case SumInt extends TypedAction[Long]
    case SumLong extends TypedAction[Long]
    case SumDouble extends TypedAction[Double]
    case SumFloat extends TypedAction[Float]
    case GroupedSum extends TypedAction[Long]
    case Take[A](n: Int) extends TypedAction[Seq[A]]

  /**
   * The one typed action entry: lower `plan` under `query` and finish `action` on columns.
   * [[scala.None]] is a decline (not lowered, or a kernel fell back), and the caller reruns the
   * plan on rows.
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  def act[R](plan: Plan[_], query: QueryContext, action: TypedAction[R]): Option[R] =
    ColumnarPlanner.inQuery[Option[R]](query) {
      action match
        case TypedAction.GroupedSum => ColumnarPlanner.groupedSum(plan, query)
        case TypedAction.Take(n) if n <= 0 => Some(Seq.empty[Any]).asInstanceOf[Option[R]]
        case other =>
          ColumnarPlanner.accepted(plan, query).flatMap(op => finish[R](plan, op, query, other))
    }

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def finish[R](
      plan: Plan[_],
      op: PhysicalOp,
      query: QueryContext,
      action: TypedAction[R],
  ): Option[R] =
    val done: Option[Any] = action match
      case TypedAction.Collect() => ColumnarPlanner.runLowered(plan, op, query)
      case TypedAction.Count => count(plan, op)
      case TypedAction.SumInt => when(ColumnarPlanner.isInt(op))(ColumnarPlanner.sumInt(plan, op))
      case TypedAction.SumLong =>
        when(ColumnarPlanner.isLong(op))(ColumnarPlanner.sumLong(plan, op))
      case TypedAction.SumDouble =>
        when(ColumnarPlanner.isFloat(op))(ColumnarPlanner.sumDouble(plan, op))
      case TypedAction.SumFloat =>
        // A float32 total is a `Float`. Null slots are skipped.
        when(op.kind eq PhysicalOp.Kind.Float32s)(
          Float32Kernel.sum(RunNarrow.batchesOf(interpret(op))),
        )
      case TypedAction.Take(n) if op.kind eq PhysicalOp.Kind.Columns => take(op, n, query)
      case TypedAction.Take(n) =>
        // The rows are the prefix [[interpret]] already returns, not a second decoder.
        enter()
        try ColumnarPlanner.takeAccepted(plan, op, n)
        catch case _: ColumnarFallback => None
      case TypedAction.GroupedSum => None
    done.asInstanceOf[Option[R]]

  private val runs = new AtomicInteger

  /** Typed count, sum, and take calls since [[resetForTest]]. */
  def runsForTest: Int = runs.get()

  def resetForTest(): Unit =
    runs.set(0)

  /** Count finished rows. One int filter publishes the batches it counts. */
  def count(plan: Plan[_], op: PhysicalOp): Option[Long] =
    enter()
    try
      RunNarrow
        .trailingCount(plan, op)
        .orElse(
          Option.when(ColumnarPlanner.countsFilteredPairs(op))(
            ColumnarPlanner.countFilteredPairs(op),
          ),
        )
        .orElse(ColumnarPlanner.finishedCount(plan, op))
    catch case _: ColumnarFallback => None

  /** `value` when `matches`; a [[ColumnarFallback]] is [[scala.None]]. */
  private def when[A](matches: Boolean)(value: => A): Option[A] =
    enter()
    if (!matches) then None
    else
      try Some(value)
      catch case _: ColumnarFallback => None

  private def enter(): Unit =
    val _ = runs.incrementAndGet()

  private[execution] enum Columns:
    case Ints(parts: Vector[ColumnBatch])
    case Longs(parts: Vector[ColumnBatch])
    case Floats(parts: Vector[ColumnBatch])
    case Pairs(parts: Vector[ColumnBatch])
    case LongPairs(parts: Vector[ColumnBatch])

    /** `(Long, Int)` counts. Schema is `[Int64, Int32]`. A null key was already dropped. */
    case LongCounts(parts: Vector[ColumnBatch])

    /**
     * `(Int, Int, Long)` count and sum. Schema is `[Int32, Int64, Int64]`: key, count, sum. A null
     * key was already dropped. A null value was counted and not added.
     */
    case CountSums(parts: Vector[ColumnBatch])

    /**
     * `(Long, Int, Long)` count and sum. Schema is `[Int64, Int64, Int64]`: key, count, sum. A
     * null key was already dropped. A null value was counted and not added. The count narrows to
     * `Int` at decode.
     */
    case LongCountSums(parts: Vector[ColumnBatch])

    /**
     * `(String, Int, Long)` count and sum. Schema is `[Utf8Dict, Int64, Int64]`. An empty string
     * is a present key. A null key was already dropped. A null value was counted and not added.
     */
    case StringCountSums(parts: Vector[ColumnBatch])
    case Triples(parts: Vector[ColumnBatch])
    case LongTriples(parts: Vector[ColumnBatch])
    case Strings(parts: Vector[ColumnBatch])
    case Bools(parts: Vector[ColumnBatch])

    /** `(String, Int)` batches. Column 0 is the key, 1 the value; narrowed batch may carry one. */
    case StringPairs(parts: Vector[ColumnBatch])

    /**
     * `(String, (Int, Int))` batches. Schema is `[Utf8Dict, Int32, Int32]`. The key is the probe
     * row's dictionary and code.
     */
    case StringTriples(parts: Vector[ColumnBatch])

    /**
     * Outer-join batches stay `(key, left, right)`. `absent` tells the decoder which value column
     * is the `Option`. A string batch is [[StringOuterDecode]]. A long batch is
     * [[LongOuterDecode]]. An int batch still reaches [[BatchCodec.decodeOuter]] inside
     * [[LongOuterDecode]]. [[AbsentSide.Right]] is a left outer join. [[AbsentSide.Left]] is a
     * right outer join. [[AbsentSide.Both]] is a full outer join.
     */
    case Outer(parts: Vector[ColumnBatch], absent: AbsentSide)

    /** Int `groupByKey` batches. Not a [[ColumnBatch]]. */
    case GroupedInts(parts: Vector[GroupedIntBatch])

    /** String `groupByKey` batches. Not a [[ColumnBatch]]. */
    case GroupedStrings(parts: Vector[GroupedStringBatch])

    /** Long `groupByKey` batches. Not a [[ColumnBatch]]. Values are `Long`. */
    case GroupedLongs(parts: Vector[GroupedLongBatch])

    /**
     * Int-key, long-value `groupByKey`. Not a [[ColumnBatch]]. A clear value bit is a null `Long`.
     */
    case GroupedIntLongs(parts: Vector[GroupedIntLongBatch])

  /**
   * Runs a lowered [[PhysicalOp]] tree and encodes source partitions into columns.
   *
   * Named erasure boundary, shared with [[ColumnarPlanner]]. [[ColumnarPlanner.lower]] chooses the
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
    case physical @ PhysicalOp.Filter(child, _, _) if ExecutionRoute.stringPairs(child) =>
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
          GroupByKeyKeysArms.columns(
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
        ExecutionRoute.mapValueArm(child) match
          case ExecutionRoute.MapValueArm.LongValues => RunNarrow.mapLongValues(input, mapper)
          case ExecutionRoute.MapValueArm.StringValues => StringPairWalk.mapValues(input, mapper)
          case ExecutionRoute.MapValueArm.IntValues => RunNarrow.mapIntValues(input, mapper)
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
    case _: PhysicalOp.Agg =>
      RunAggregate.run(op, selectedPartition, preserveAbsence, ordinals)
    case PhysicalOp.TypedJoin(leftChild, rightChild, choice, buildSide, hint) =>
      JoinDispatch.run(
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

  /** Runs `op`, or refuses a tree with a node this stage does not accept. */
  def partitions(op: PhysicalOp, query: QueryContext): Seq[Partition[WideRow]] =
    run(op, query).getOrElse(refuse(op))

  def take(op: PhysicalOp, n: Int, query: QueryContext): Option[Seq[WideRow]] =
    Some(partitions(op, query).iterator.flatMap(_.data.iterator).take(n).toSeq)

  def batches(op: PhysicalOp, query: QueryContext): Seq[ColumnBatch] =
    stagedTables(op, query).map(_.batch)

  def rowCount(op: PhysicalOp, query: QueryContext): Long =
    compiled(op)
      .flatMap { tree =>
        foldIntJoin(tree, None, query)
          .orElse(countIntDistinct(tree, query))
          .orElse(countNarrow(tree, query))
      }
      .getOrElse {
        stagedTables(op, query).foldLeft(0L)((total, slice) => total + slice.batch.length.toLong)
      }

  /** Sum of long column `ordinal` of narrow steps over a scan, by [[NarrowPipeline.sum]]. */
  def sumLong(op: PhysicalOp, ordinal: Int, query: QueryContext): Option[Long] =
    compiled(op).flatMap { tree =>
      foldIntJoin(tree, Some(ordinal), query).orElse(
        overNarrow(tree, query)((fields, batch, steps, from, until) =>
          NarrowPipeline.sum(fields, batch, steps, ordinal, from, until),
        ),
      )
    }

  /** Row count of narrow steps over a scan, as row-range tasks that copy nothing out. */
  private def countNarrow(tree: Tree, query: QueryContext): Option[Long] =
    overNarrow(tree, query)(NarrowPipeline.count)

  /** Runs `f` on row ranges of a scan when one chunked pass runs every narrow step. */
  private def overNarrow(tree: Tree, query: QueryContext)(
      f: (Vector[ColumnField], ColumnBatch, Vector[Step], Int, Int) => Option[Long],
  ): Option[Long] = tree match
    case Tree.Chain(Tree.Scan(scan), Vector(Piece.Narrow(steps))) if fusesAll(scan, steps) =>
      val parts = inPieces(scan.partitions, query) { (slice, from, until) =>
        f(slice.fields, slice.batch, steps, from, until)
      }.flatten
      Option.when(parts.forall(_.isDefined))(parts.flatten.sum)
    case _ => None

  /**
   * Decided on an empty batch of the scan's fields, so no partition is encoded or packed here. An
   * empty first partition falls back to the staged path.
   */
  private def fusesAll(scan: PhysicalOp.Scan, steps: Vector[Step]): Boolean =
    scanFields(scan).exists(fields => NarrowPipeline.fusesAll(fields, emptyOf(fields), steps))

  private def scanFields(scan: PhysicalOp.Scan): Option[Vector[ColumnField]] =
    scan.partitions.headOption.flatMap(_.data match
      case table: WideColumns => Some(table.fields)
      case data =>
        data.iterator.collectFirst {
          case slice: WideColumnExchange.ColumnSlice => slice.fields
          case row: WideRow => row.fields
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

  private def foldGroup(
      scan: PhysicalOp.Scan,
      steps: Vector[Step],
      key: Int,
      measure: Int,
      query: QueryContext,
  ): Option[Seq[Partition[WideColumnExchange.ColumnSlice]]] =
    val wide = (field: ColumnField) =>
      field.kind == ColumnKind.Int32 || field.kind == ColumnKind.Int64
    val rows = scan.partitions.iterator.map(_.data.size.toLong).sum
    val estimate = WideGroupSpill.retainedBytes(math.min(rows, Int.MaxValue.toLong).toInt, 2)
    for
      fields <- scanFields(scan)
      if rows >= FoldRows && fusesAll(scan, steps) && !query.memory.shouldSpill(estimate)
      narrowed = NarrowPipeline.run(fields, emptyOf(fields), steps)._1
      keyField <- narrowed.lift(key).filter(wide)
      measureField <- narrowed.lift(measure).filter(wide)
      out <- WideAggregate.output(narrowed, key, measure)
    yield query.memory.withReservation(estimate) {
      val intKey = keyField.kind == ColumnKind.Int32
      val tables = inPieces(scan.partitions, query) { (slice, from, until) =>
        val table = new WideGroup.Keys(intKey, measureField.kind)
        if !NarrowPipeline.fold(slice.fields, slice.batch, steps, key, measure, from, until, table)
        then throw new IllegalStateException("a fused group's narrow pass did not fold")
        table
      }.flatten
      val batch = tables
        .reduceOption(_.merge(_))
        .getOrElse(new WideGroup.Keys(intKey, measureField.kind))
        .emit()
      val width = math.max(query.conf.defaultShufflePartitions, 1)
      val par = math.max(query.conf.threadPoolSize, 1)
      val split =
        if batch.length == 0 then Vector.empty
        else ColumnGroup.splitByKey(Vector(batch), out, 0, width, par)
      (0 until width).map { index =>
        val bucket = split.lift(index).getOrElse(ColumnSlices.empty(out))
        Partition(Seq(WideColumnExchange.ColumnSlice(out, bucket)))
      }
    }

  /**
   * `order by value desc, key limit count` over two int columns right after the scan's narrow
   * pass, selecting only those two columns, folds in that pass: each scan piece feeds its
   * survivors to the typed take heap ([[IntTopN.Best]]) and nothing is copied out. Equal ranks are
   * equal pairs, so the order matches the staged sort. A null key or value, or fewer than
   * [[FoldRows]] scan rows, is None and the staged sort and limit run. Without a select above the
   * limit, the narrow pass itself must end with only those two columns.
   */
  private def foldTop(
      scan: PhysicalOp.Scan,
      steps: Vector[Step],
      key: Int,
      value: Int,
      count: Int,
      project: Option[Vector[(Int, String)]],
      query: QueryContext,
  ): Option[Seq[Partition[WideColumnExchange.ColumnSlice]]] =
    val rows = scan.partitions.iterator.map(_.data.size.toLong).sum
    for
      fields <- scanFields(scan)
      if count > 0 && rows >= FoldRows && key != value && fusesAll(scan, steps)
      narrowed = NarrowPipeline.run(fields, emptyOf(fields), steps)._1
      select = project.getOrElse(narrowed.indices.toVector.map(at => (at, narrowed(at).name)))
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
      val out = select.map((ordinal, name) => narrowed(ordinal).copy(name = name))
      val columns = select.map((ordinal, _) => pairs.columns(if ordinal == key then 0 else 1))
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
  private def foldIntJoin(tree: Tree, ordinal: Option[Int], query: QueryContext): Option[Long] =
    tree match
      case Tree.Join(left, right, leftKey, rightKey, _, false) =>
        joinFold(left, right, leftKey, rightKey, Vector.empty, ordinal, query)
      case Tree.Chain(Tree.Join(left, right, leftKey, rightKey, _, false), pieces) =>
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
  private def countIntDistinct(tree: Tree, query: QueryContext): Option[Long] = tree match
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
    case Tree.Distinct(input) =>
      distinctInts(ColumnSlices.batches(eval(input, query)))
    case Tree.Chain(input, pieces) if keepsRows(pieces) =>
      countIntDistinct(input, query)
    case _ => None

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
    def scanned(scan: PhysicalOp.Scan, steps: Vector[Step]) = scanFields(scan).map { fields =>
      (scan.partitions, steps, NarrowPipeline.run(fields, emptyOf(fields), steps)._1)
    }
    tree match
      case Tree.Scan(scan) => scanned(scan, Vector.empty)
      case Tree.Chain(Tree.Scan(scan), Vector(Piece.Narrow(steps))) => scanned(scan, steps)
      case _ if staged =>
        val parts = eval(tree, query)
        ColumnSlices.fieldsOption(parts).map(fields => (parts, Vector.empty, fields))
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

  private def stagedTables(
      op: PhysicalOp,
      query: QueryContext,
  ): Seq[WideColumnExchange.ColumnSlice] =
    val tree = compiled(op).getOrElse(refuse(op))
    scoped(query) {
      eval(tree, query).iterator.flatMap(WideColumnExchange.slicesOf).toVector
    }

  private def refuse(op: PhysicalOp): Nothing =
    throw new IllegalStateException(s"executor does not accept ${op.shape}")

  private enum Piece:
    case Narrow(steps: Vector[Step])
    case Limit(count: Int, skip: Int)
    case Group(
        key: Int,
        measure: Int,
        key2: Option[Int],
        distinct: Option[Int],
        textMin: Option[Int],
    )
    case GroupList(keys: Vector[Int], measures: Vector[Measure])
    case Sort(keys: Vector[SortKey])

    /** A sort cut to its first `count` rows. Built only by [[topped]], never compiled. */
    case Top(keys: Vector[SortKey], count: Int)

  private enum Tree:
    case Scan(scan: PhysicalOp.Scan)
    case Chain(input: Tree, pieces: Vector[Piece])
    case Join(
        left: Tree,
        right: Tree,
        leftKey: Int,
        rightKey: Int,
        broadcast: Boolean,
        outer: Boolean,
    )
    case Union(left: Tree, right: Tree)
    case Distinct(input: Tree)
    case Intersect(left: Tree, right: Tree, all: Boolean)
    case Except(left: Tree, right: Tree, all: Boolean)
    case Window(
        input: Tree,
        partitions: Vector[Int],
        keys: Vector[SortKey],
        calls: Vector[WindowCall],
        frame: WindowFrame,
    )

  def run(op: PhysicalOp, query: QueryContext): Option[Seq[Partition[WideRow]]] =
    compiled(op).map { tree =>
      scoped(query) {
        val finished = eval(tree, query)
        finished.map { part =>
          Partition(
            WideColumnExchange.slicesOf(part).flatMap(slice => rowsOf((slice.fields, slice.batch))),
          )
        }
      }
    }

  /**
   * Tag shuffle writes with the active job, or bind and release this query's job when the caller
   * has no scope (direct tests).
   */
  private def scoped[A](query: QueryContext)(body: => A): A =
    if JobScope.current.isDefined then body
    else QueryContext.run(query)(_ => body)

  private def compiled(op: PhysicalOp): Option[Tree] = op match
    case scan: PhysicalOp.Scan => Some(Tree.Scan(scan))
    case PhysicalOp.WideLimit(child, count, skip) =>
      compiled(child).map(tree => chain(tree, Piece.Limit(count, skip)))
    case PhysicalOp.WideFilter(child, ordinal, compare) =>
      compiled(child).map(tree => addStep(tree, Step.Filter(ordinal, compare)))
    // A select over a sort keeps only its columns and the keys through the sort, so an int pair
    // under a SQL compute filter is the rank split, not a three-column radix and gather.
    case PhysicalOp.WideProject(
          PhysicalOp.WideSort(child, keys),
          Vector(Step.Project(select)),
          _,
        ) =>
      compiled(child).map { tree =>
        narrowed(child, tree, select.map(_._1) ++ keys.map(_.ordinal)) match
          case Some((kept, at)) =>
            val sorted =
              chain(kept, Piece.Sort(keys.map(key => key.copy(ordinal = at(key.ordinal)))))
            addStep(sorted, Step.Project(select.map((ordinal, name) => (at(ordinal), name))))
          case None => addStep(chain(tree, Piece.Sort(keys)), Step.Project(select))
      }
    case PhysicalOp.WideProject(child, steps, _) =>
      compiled(child).map(tree => steps.foldLeft(tree)(addStep))
    case PhysicalOp.WideGroup(child, key, measure, key2, distinct, textMin) =>
      compiled(child).map { tree =>
        val used = Vector(key, measure) ++ key2 ++ distinct ++ textMin
        narrowed(child, tree, used) match
          case Some((kept, at)) =>
            val group = Piece.Group(
              at(key),
              at(measure),
              key2.map(at),
              distinct.map(at),
              textMin.map(at),
            )
            chain(kept, group)
          case None => chain(tree, Piece.Group(key, measure, key2, distinct, textMin))
      }
    case PhysicalOp.WideGroupList(child, keys, measures) =>
      compiled(child).map { tree =>
        narrowed(child, tree, keys ++ measures.map(_.source)) match
          case Some((kept, at)) =>
            chain(kept, Piece.GroupList(keys.map(at), measures.map(_.moved(at))))
          case None => chain(tree, Piece.GroupList(keys, measures))
      }
    case PhysicalOp.WideSort(child, keys) =>
      compiled(child).map(tree => chain(tree, Piece.Sort(keys)))
    case PhysicalOp.WideJoin(left, right, leftKey, rightKey, strategy) =>
      joinTree(left, right, leftKey, rightKey, strategy.broadcast, strategy.outer)
    case PhysicalOp.Union(left, right) =>
      compiled(left).flatMap(l => compiled(right).map(r => Tree.Union(l, r)))
    case PhysicalOp.WideDistinct(child) =>
      compiled(child).map(tree => Tree.Distinct(tree))
    case PhysicalOp.WideSetOp(left, right, all, intersect) =>
      compiled(left).flatMap(l =>
        compiled(right).map(r =>
          if intersect then Tree.Intersect(l, r, all) else Tree.Except(l, r, all),
        ),
      )
    case PhysicalOp.WideWindow(child, partitions, keys, calls, frame) =>
      compiled(child).map(tree => Tree.Window(tree, partitions, keys, calls, frame))
    case _ => None

  private def joinTree(
      left: PhysicalOp,
      right: PhysicalOp,
      leftKey: Int,
      rightKey: Int,
      broadcast: Boolean,
      outer: Boolean,
  ): Option[Tree] =
    compiled(left).flatMap { l =>
      compiled(right).map { r =>
        Tree.Join(l, r, leftKey, rightKey, broadcast, outer)
      }
    }

  /**
   * A group reads only its key and measure columns. When the tree already ends in a narrow pass,
   * that pass also drops the other columns, so the exchange scatters only what the group reads.
   */
  private def narrowed(
      child: PhysicalOp,
      tree: Tree,
      used: Vector[Int],
  ): Option[(Tree, Int => Int)] =
    tree match
      case Tree.Chain(_, pieces) if pieces.lastOption.exists(_.isInstanceOf[Piece.Narrow]) =>
        WideLowering.fieldsOf(child) match
          case Some(fields) if used.forall(fields.isDefinedAt) =>
            val kept = used.distinct.sorted
            val names = kept.map(fields(_).name)
            if kept.size == fields.size || names.distinct.size != names.size then None
            else
              val at = kept.zipWithIndex.toMap
              Some((addStep(tree, Step.Project(kept.zip(names))), at))
          case _ => None
      case _ => None

  /**
   * The narrow steps of a project: each distinct compute of `spec`'s trees once, then a select. A
   * compute that is one output column takes that name when it is free; another is a `$t`
   * temporary. A spec that is every input column, then those computes in order, needs no select.
   * [[None]] when a tree does not apply to `fields` or the select is not legal.
   */
  private[execution] def projectSteps(
      fields: Vector[ColumnField],
      spec: Vector[(Expr, String)],
  ): Option[(Vector[Step], Vector[ColumnField])] =
    appendSteps(fields, spec).orElse(flatSteps(fields, spec))

  /**
   * The common API shape: every input column in order, then one-level computes under new names.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.While"))
  private def appendSteps(
      fields: Vector[ColumnField],
      spec: Vector[(Expr, String)],
  ): Option[(Vector[Step], Vector[ColumnField])] =
    val width = fields.size
    var ok = spec.size > width
    var at = 0
    while ok && at < width do
      ok = spec(at) match
        case (Expr.Col(from), name) => from == at && name.equals(fields(at).name)
        case _ => false
      at += 1
    var known = fields
    val steps = Vector.newBuilder[Step]
    while ok && at < spec.size do
      val (expr, name) = spec(at)
      val step = Expr
        .leaf(expr)
        .filter(_ => name.nonEmpty && !known.exists(_.name.equals(name)))
        .flatMap(compute => ColumnExpr.resultKind(compute, known).map(compute -> _))
      step match
        case Some((compute, kind)) =>
          known = known :+ ColumnField(name, kind)
          steps += Step.Compute(compute, name)
        case None => ok = false
      at += 1
    Option.when(ok)((steps.result(), known))

  private def flatSteps(
      fields: Vector[ColumnField],
      spec: Vector[(Expr, String)],
  ): Option[(Vector[Step], Vector[ColumnField])] =
    val width = fields.size
    val (computes, ats) = Expr.flatten(spec.map(_._1), width)
    val names = computes.indices.foldLeft(fields.map(_.name)) { (taken, k) =>
      val wanted = spec.indices.find(i => ats(i) == width + k).map(spec(_)._2)
      val free = Iterator.from(0).map(n => s"$$t$k" + "$" * n).find(!taken.contains(_))
      taken :+ wanted
        .filter(name => name.nonEmpty && !taken.contains(name))
        .orElse(free)
        .getOrElse("")
    }
    val all = computes.indices.foldLeft(Option(fields)) { (acc, k) =>
      acc.flatMap { known =>
        ColumnExpr
          .resultKind(computes(k), known)
          .map(kind => known :+ ColumnField(names(width + k), kind))
      }
    }
    val select = ats.zip(spec.map(_._2))
    val whole = ats == names.indices.toVector && spec.map(_._2) == names
    all.filter(known => whole || legal(select, known)).map { known =>
      val steps = computes.indices.toVector.map(k => Step.Compute(computes(k), names(width + k)))
      if whole then (steps, known)
      else (steps :+ Step.Project(select), select.map((o, name) => known(o).copy(name = name)))
    }

  /** Distinct in-range ordinals; a repeated name is only one the input already repeats. */
  private def legal(spec: Vector[(Int, String)], fields: Vector[ColumnField]): Boolean =
    spec.nonEmpty &&
      spec.forall((ordinal, name) => name.nonEmpty && ordinal >= 0 && ordinal < fields.size) &&
      spec.map(_._1).distinct.size == spec.size &&
      spec.forall((ordinal, name) => spec.count(_._2 == name) == 1 || fields(ordinal).name == name)

  private def chain(tree: Tree, piece: Piece): Tree = tree match
    case Tree.Chain(input, pieces) => Tree.Chain(input, pieces :+ piece)
    case other => Tree.Chain(other, Vector(piece))

  private def addStep(tree: Tree, step: Step): Tree = tree match
    case Tree.Chain(input, pieces) => Tree.Chain(input, fuse(pieces, step))
    case other => Tree.Chain(other, Vector(Piece.Narrow(Vector(step))))

  /** A sort right under a limit only needs the first `skip + count` rows. */
  private def topped(pieces: Vector[Piece]): Vector[Piece] =
    pieces.foldLeft(Vector.empty[Piece]) { (done, piece) =>
      (done.lastOption, piece) match
        case (Some(Piece.Sort(keys)), Piece.Limit(count, skip))
            if count.toLong + skip < Int.MaxValue =>
          done.dropRight(1) :+ Piece.Top(keys, count + skip) :+ piece
        case _ => done :+ piece
    }

  private def fuse(pieces: Vector[Piece], step: Step): Vector[Piece] = pieces.lastOption match
    case Some(Piece.Narrow(steps)) => pieces.dropRight(1) :+ Piece.Narrow(steps :+ step)
    case _ => pieces :+ Piece.Narrow(Vector(step))

  private def eval(
      tree: Tree,
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    tree match
      case Tree.Scan(scan) => narrowSlices(scan.partitions, Vector.empty, query)
      case Tree.Chain(input, pieces) =>
        // A fold runs the scan's narrow pass and the pieces it names in one pass.
        val folded = (input, pieces) match
          case (
                Tree.Scan(scan),
                Piece.Narrow(steps) +: Piece.Group(k, m, None, None, None) +: _,
              ) =>
            foldGroup(scan, steps, k, m, query).map((2, _))
          case (
                Tree.Scan(scan),
                Piece.Narrow(steps) +: Piece.Sort(
                  Vector(SortKey(value, true), SortKey(key, false)),
                ) +:
                Piece.Limit(count, 0) +: after,
              ) if after.size <= 1 =>
            val select = after.headOption.map {
              case Piece.Narrow(Vector(Step.Project(spec))) => Some(spec)
              case _ => None
            }
            if select.contains(None) then None
            else
              foldTop(scan, steps, key, value, count, select.flatten, query).map(
                (3 + after.size, _),
              )
          case _ => None
        val (rest, started) = (input, pieces.headOption) match
          case _ if folded.isDefined =>
            folded.fold((pieces, Seq.empty))((used, parts) => (pieces.drop(used), parts))
          case (Tree.Scan(scan), Some(Piece.Narrow(steps))) =>
            (pieces.drop(1), narrowSlices(scan.partitions, steps, query))
          case (Tree.Scan(scan), _) =>
            (pieces, narrowSlices(scan.partitions, Vector.empty, query))
          case (other, _) =>
            (pieces, eval(other, query))
        topped(rest).foldLeft(started) { (parts, piece) =>
          piece match
            case Piece.Top(keys, count) =>
              ColumnSort.top(parts, keys, count, query)
            case Piece.Narrow(steps) =>
              query.memory.withReservation(liveBytes(parts)) {
                narrowSlices(parts, steps, query)
              }
            case Piece.Limit(count, skip) =>
              query.memory.withReservation(liveBytes(parts)) {
                Seq(limitSlices(parts, count, skip))
              }
            // Group and sort already reserve their working set in ColumnSpill.
            case Piece.Group(key, measure, key2, distinct, textMin) =>
              ColumnGroup.classic(parts, key, measure, key2, distinct, textMin, query)
            case Piece.GroupList(keys, measures) =>
              ColumnGroup.list(parts, keys, measures, query)
            case Piece.Sort(keys) =>
              ColumnSort.run(parts, keys, query)
        }
      case Tree.Join(left, right, leftKey, rightKey, broadcast, outer) =>
        val leftParts = eval(left, query)
        val rightParts = eval(right, query)
        query.memory.withReservation(liveBytes(leftParts) + liveBytes(rightParts)) {
          ColumnJoin.run(
            leftParts,
            rightParts,
            leftKey,
            rightKey,
            broadcast,
            outer,
            query,
          )
        }
      case Tree.Union(left, right) =>
        val leftParts = eval(left, query)
        val rightParts = eval(right, query)
        query.memory.withReservation(liveBytes(leftParts) + liveBytes(rightParts)) {
          leftParts ++ rightParts
        }
      case Tree.Distinct(input) =>
        val parts = eval(input, query)
        query.memory.withReservation(liveBytes(parts)) {
          ColumnDistinct.run(parts)
        }
      case Tree.Intersect(left, right, all) =>
        val leftParts = eval(left, query)
        val rightParts = eval(right, query)
        query.memory.withReservation(liveBytes(leftParts) + liveBytes(rightParts)) {
          ColumnSetOp.intersect(leftParts, rightParts, all)
        }
      case Tree.Except(left, right, all) =>
        val leftParts = eval(left, query)
        val rightParts = eval(right, query)
        query.memory.withReservation(liveBytes(leftParts) + liveBytes(rightParts)) {
          ColumnSetOp.except(leftParts, rightParts, all)
        }
      case Tree.Window(input, partitions, keys, calls, frame) =>
        val parts = eval(input, query)
        query.memory.withReservation(liveBytes(parts)) {
          ColumnWindow.rank(parts, partitions, keys, calls, frame)
        }

  private def liveBytes(parts: Seq[Partition[_]]): Long =
    parts.iterator
      .flatMap(WideColumnExchange.slicesOf)
      .map(slice => WideOrderSpill.retainedBytes(slice.batch.length, slice.fields.size))
      .foldLeft(0L)(_ + _)

  /**
   * One task of a narrow stage: rows `[from, until)` of a scan table, or every slice of `part`
   * when `until` is negative. The task encodes its own input, so encoding stays parallel.
   */
  private final case class Rows(part: Partition[_], from: Int, until: Int)

  /** A narrow stage splits a scan table into pieces of at least this many rows. */
  private val PieceRows = 1 << 17

  /**
   * Runs `steps` as row-range tasks on the one scheduler. Each input partition's pieces come back
   * as that partition's slices, in row order, so the partition count does not change.
   */
  private def narrowSlices(
      inputs: Seq[Partition[_]],
      steps: Vector[Step],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    inPieces(inputs, query) { (slice, from, until) =>
      val (fields, batch) = NarrowPipeline.run(slice.fields, slice.batch, steps, from, until)
      WideColumnExchange.ColumnSlice(fields, batch)
    }.map(Partition(_))

  /**
   * Applies `f` to row ranges of every input slice as tasks on the one scheduler. A scan table
   * splits so that the stage has about one piece per worker; other partitions are one task each.
   * Results come back grouped by input partition, in row order.
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Any"))
  private def inPieces[B](inputs: Seq[Partition[_]], query: QueryContext)(
      f: (WideColumnExchange.ColumnSlice, Int, Int) => B,
  ): Seq[Vector[B]] =
    var rows = 0L
    inputs.foreach(_.data match
      case table: WideColumns => rows += table.length
      case _ => ())
    val span = math.max(PieceRows.toLong, rows / math.max(query.conf.threadPoolSize, 1) + 1)
    def whole(part: Partition[_]) =
      WideColumnExchange.slicesOf(part).map(slice => f(slice, 0, slice.batch.length))
    val split = inputs.exists(_.data match
      case table: WideColumns => table.length > span
      case _ => false)
    if !split then onScheduler(inputs, query)(whole).map(_.data.toVector)
    else
      val pieces = inputs.map { part =>
        part.data match
          case table: WideColumns if table.length > span =>
            Range(0, table.length, span.toInt).map(from =>
              Rows(part, from, math.min(table.length, from + span.toInt)),
            )
          case _ => Seq(Rows(part, 0, -1))
      }
      val done = onScheduler(pieces.flatten.map(piece => Partition(Seq(piece))), query) { task =>
        task.data.toSeq.flatMap {
          case Rows(part, _, until) if until < 0 => whole(part)
          case Rows(part, from, until) =>
            WideColumnExchange.slicesOf(part).map(slice => f(slice, from, until))
          case _ => Seq.empty[B]
        }
      }
      val ends = pieces.map(_.size).scanLeft(0)(_ + _)
      ends.zip(ends.drop(1)).map((start, end) => done.slice(start, end).flatMap(_.data).toVector)

  /** One stage of `tasks` on the one scheduler; `g` turns a task's input into its output. */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Any"))
  private def onScheduler[B](tasks: Seq[Partition[_]], query: QueryContext)(
      g: Partition[_] => Seq[B],
  ): Seq[Partition[B]] =
    val stage = Stage.SingleOpStage[Any, B](task => Partition(g(task)))
    val info = StageBuilder.StageInfo(
      StageId(0),
      stage,
      Seq(StageBuilder.SourceInput(tasks)),
      isShuffleStage = false,
      wideOp = None,
      outputPartitioning = None,
    )
    val executor = new StageExecutor(query, new JoinExecutor(query))
    // Named erasure boundary: the stage above returns partitions of `B`.
    executor.executeStage(info, tasks, Map.empty).map(_.asInstanceOf[Partition[B]])

  private def limitSlices(
      parts: Seq[Partition[_]],
      count: Int,
      skip: Int,
  ): Partition[WideColumnExchange.ColumnSlice] =
    val slices = parts.iterator.flatMap(WideColumnExchange.slicesOf).toVector
    val fields = slices.headOption.map(_.fields).getOrElse(Vector.empty[ColumnField])
    val batch =
      if slices.isEmpty then new ColumnBatch(IndexedSeq.empty, IndexedSeq.empty, 0)
      else WideOrder.limit(slices.map(_.batch), count, skip)
    Partition(Seq(WideColumnExchange.ColumnSlice(fields, batch)))

  private def rowsOf(table: (Vector[ColumnField], ColumnBatch)): Vector[WideRow] =
    val (fields, batch) = table
    if fields.isEmpty || batch.length == 0 then Vector.empty
    else WideBatch.decode(batch, fields)
