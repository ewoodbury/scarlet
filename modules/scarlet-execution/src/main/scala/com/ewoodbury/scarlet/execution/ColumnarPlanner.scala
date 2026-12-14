package com.ewoodbury.scarlet.execution

import scala.annotation.tailrec

import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.*

import PlanNarrow.ElementStep

/**
 * Lowers typed plans to [[PhysicalOp]] and runs that tree on the columnar kernels.
 *
 * Selection, fusion, which joins lower, and the fallback contract are documented in
 * `docs/ARCHITECTURE.md`.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Throw",
    "org.wartremover.warts.Null",
  ),
)
object ColumnarPlanner:

  /**
   * Lower `plan` when a parent can wrap it. [[PlanSort.acceptsAsChild]] refuses a sort, so this
   * does not wrap one. [[filterOverKeySort]] is the exception for one filter over an int, long, or
   * string key sort, and only when that key column is fully present. A join, aggregate, or
   * projection above a sort stays on the row path.
   */
  private def lowerChild(plan: Plan[_]): Option[PhysicalOp] =
    lowerPlan(plan).filter(PlanSort.acceptsAsChild)

  private def lowerPlanNode(plan: Plan[_]): Option[PhysicalOp] = plan match
    case Plan.RelOp(Rel.Union(_, _, Some(_)), Vector(left, right)) =>
      // A key map can still hold a null key. Union would publish it, and the pair decoder
      // rejects a clear bit. That shape stays on the row path.
      PlanSort.lower(left, right, lowerChild).filterNot(MapIntKey.inTree)
    case Plan.RelOp(Rel.Distinct(_, Some(_)), Vector(source)) =>
      lowerChild(source).flatMap(PlanSort.apply)
    case Plan.RelOp(Rel.Intersect(_, _, all, Some(_)), Vector(left, right)) =>
      (lowerChild(left), lowerChild(right)) match
        case (Some(leftOp), Some(rightOp)) => PlanSort.intersect(leftOp, rightOp, all)
        case _ => None
    case Plan.RelOp(Rel.Except(_, _, all, Some(_)), Vector(left, right)) =>
      (lowerChild(left), lowerChild(right)) match
        case (Some(leftOp), Some(rightOp)) => PlanSort.except(leftOp, rightOp, all)
        case _ => None
    case plan if PlanJoin.isJoin(plan) => PlanJoin.lower(plan, lowerChild)
    case Plan.RelOp(Rel.Sort(_, _, Some(kind)), Vector(source)) =>
      PlanSort.lowerKind(kind, source, lowerPlan)
    case Plan.RelOp(Rel.Aggregate(_, _, _, Some(kind)), Vector(source)) =>
      kind match
        case AggKind.GroupByKey =>
          lowerChild(source).flatMap(PlanAggregate.group)
        case AggKind.CountByKey =>
          PlanAggregate.planCount(source, lowerChild)
        case AggKind.ReduceByKey(fn) =>
          JoinProbeAggregate
            .lower(source, fn, lowerChild)
            .orElse(PlanAggregate.planReduce(source, fn, lowerChild))
        case AggKind.CountSumInt | AggKind.CountSumLong | AggKind.CountSumString |
            AggKind.CountSumIntLong =>
          PlanAggregate.planCountSum(source, kind, lowerChild)
        case AggKind.Extremum(minimum) =>
          PlanAggregate.planExtremum(source, minimum, lowerChild)
    case Plan.RelOp(Rel.Project(_, _, Some(ColumnPick.Key)), Vector(grouped)) =>
      grouped match
        case Plan.RelOp(Rel.Aggregate(_, _, _, Some(AggKind.GroupByKey)), Vector(source)) =>
          PlanAggregate.groupKeys(source, lowerChild)
        case source =>
          PlanAggregate.project(source, 0, lowerChild)
    case Plan.RelOp(Rel.Project(_, _, Some(ColumnPick.Value)), Vector(source)) =>
      PlanAggregate.project(source, 1, lowerChild)
    case Plan.RelOp(rel, sources) if sources.nonEmpty =>
      val (op, rest) = RelStage.physical(rel, sources)
      if rest.nonEmpty then None else op
    case _: Plan.RelOp[?] => None
    case other => PlanNarrow.lower(other, lowerChild)

  /**
   * Runs `body` with `query` visible to [[batchSize]], [[parallelism]], and [[shuffleWidth]], and
   * with [[MorselScheduler]] object methods bound to [[QueryContext.morsels]]. Layout and kernel
   * helpers still take `Plan => Option[PhysicalOp]`, so the active query is scoped here rather
   * than added to that function type. Nested calls restore the previous query and executor.
   * Outside this scope those helpers read `ScarletConf.get`, and morsel work uses the process
   * compatibility pool, which is what tests and benches that call them directly expect.
   */
  private[execution] def inQuery[A](query: QueryContext)(body: => A): A =
    MorselScheduler.using(query.morsels) {
      val previous = activeQuery.get()
      activeQuery.set(query)
      try QueryContext.withMetrics(query)(body)
      finally
        if previous == null then activeQuery.remove() else activeQuery.set(previous)
    }

  private val activeQuery = new ThreadLocal[QueryContext]

  private[execution] def activeQueryContext: QueryContext =
    val query = activeQuery.get()
    if query == null then QueryContext.compatibility else query

  private[execution] def activeConf: ScarletConf =
    activeQueryContext.conf

  private[execution] def batchSize: Int =
    val size = activeConf.columnarBatchSize
    require(size > 0, s"columnar batch size must be positive, got $size")
    size

  private[execution] def parallelism: Int =
    val workers = activeConf.threadPoolSize
    require(workers > 0, s"thread pool size must be positive, got $workers")
    workers

  /**
   * Shuffle width of the query currently inside [[ColumnarPlanner.lower]] or a try-path. Outside
   * that scope this is `ScarletConf.get.defaultShufflePartitions`.
   */
  private[execution] def shuffleWidth: Int =
    val width = activeConf.defaultShufflePartitions
    require(width > 0, s"shuffle partitions must be positive, got $width")
    width

  /**
   * Layout of an accepted plan, without running it. A plan is accepted when [[lower]] returns a
   * physical tree and that tree's layout is valid. `None` means the plan is not accepted, which is
   * the row path. There is no second layout source. A string filter or map reports
   * [[Layout.Utf8Dict]]. An int, long, boolean, double, or int-pair plan reports
   * [[Layout.Columnar]]. A long-pair plan reports that layout too. An `(Int, Int)` pair map whose
   * function declares `apply(Tuple2): Tuple2` is accepted and stays [[PhysicalOp.Kind.Pairs]]. A
   * `(Long, Long)` map with that witness is a project and stays [[PhysicalOp.Kind.LongPairs]]. A
   * `(String, Int)` map with that witness is a project and stays [[PhysicalOp.Kind.StringPairs]].
   * The child kind selects the cell. One key or value filter above one string-pair project, on a
   * scan or a string-pair filter stack, lowers. The same slot above one long-pair project, on a
   * scan or a long-pair filter stack, lowers. A second slot, a whole-row filter, and a second map
   * stay `None`. Erasure also accepts `(Long, Int)`; the int-pair kernel declines that cell, a
   * long-pair project declines a cell that is not a long, and a string-pair project declines a
   * cell that is not a string or an int.
   */
  def partitioning[A](plan: Plan[A]): Option[PartitioningInfo] =
    partitioning(plan, QueryContext.compatibility)

  def partitioning[A](
      plan: Plan[A],
      query: QueryContext,
  ): Option[PartitioningInfo] =
    inQuery(query) {
      accepted(plan, query).map(PlanInfo.infoOf)
    }

  /**
   * The physical tree for `plan`, without running it. `None` means the row path, including an
   * element chain whose project does not declare the column's type. An int join lowers when its
   * hint is absent, shuffle-hash, or broadcast. A `(Long, Long)` inner join lowers for an absent
   * hint or a shuffle-hash hint to [[PhysicalOp.LongHashJoin]], for an explicit broadcast hint to
   * [[PhysicalOp.LongBroadcastJoin]], and for an explicit sort-merge hint to
   * [[PhysicalOp.LongSortMergeJoin]]. The broadcast node builds the right side and probes the left
   * in place. A null key is dropped. A null value stays a clear validity bit and [[tryRun]] keeps
   * the matched row. It is not an absence bit. An over-budget broadcast build throws. The
   * sort-merge node runs in memory. With spill on, a partition whose present-key estimate is above
   * `spillBudgetBytes` throws and writes nothing. A long outer join lowers for an absent hint,
   * shuffle-hash, broadcast, or sort-merge. A `(String, Int)` inner join lowers for an absent or
   * shuffle-hash hint to [[PhysicalOp.StringHashJoin]], and for broadcast to
   * [[PhysicalOp.StringBroadcastJoin]]. That node builds the right side and probes the left in
   * place. A null key is dropped. A null value stays a clear validity bit and [[tryRun]] keeps the
   * matched row. It is not an absence bit. A shuffle-hash key or value filter scatters the
   * survivor index and does not compact. An over-budget shuffle bucket spills when `spillEnabled`
   * is on. The estimate includes the dictionary. An over-budget broadcast build throws and writes
   * nothing. An explicit sort-merge hint lowers to [[PhysicalOp.StringSortMergeJoin]]. Both sides
   * are exchanged on `String.hashCode`. A null key is dropped. Comparison is `String.compareTo` on
   * the dictionary-decoded key. The join runs in memory. With spill on, a partition whose
   * present-key estimate, including the dictionary, is above `spillBudgetBytes` throws and writes
   * nothing. String outer joins lower for an absent hint, shuffle-hash, broadcast, or sort-merge.
   * Hash and broadcast do not spill. Sort-merge throws instead of spilling. Layout is
   * [[Layout.StringTriple]]. An explicit sort-merge hint on int pairs lowers to
   * [[PhysicalOp.SortMergeJoin]]. The same hint on long pairs lowers to
   * [[PhysicalOp.LongSortMergeJoin]]. A left, right, or full outer sort-merge hint lowers to the
   * matching node. Any other sort-merge returns `None`. A left, right, or full outer join on int
   * pairs lowers for a broadcast, shuffle-hash, absent, or sort-merge hint. An absent hint uses
   * the shuffle-hash op. On a right outer join the left input is the build and the right input is
   * the probe. A null value on an int shuffle-hash, broadcast, or sort-merge outer join, left,
   * right, or full, stays a clear validity bit and [[tryRun]] keeps the row. A null value on a
   * long or string outer join makes [[tryRun]] return `None`. [[PlanSort]] accepts an int, long,
   * or string key sort of a scan, or of filters over that scan. One int-pair project, or one
   * [[PhysicalOp.MapKey]], on that scan or filter stack, or one key or value filter immediately
   * above that map, lowers under [[SortKind.IntKey]]. The function is not read. A null input key
   * stays null, is not passed to the key function or a key predicate, and orders as zero.
   * [[com.ewoodbury.scarlet.columnar.RankSplit]] sorts the published pairs. One long-pair project
   * lowers under [[SortKind.LongKey]]. One string-pair project lowers under
   * [[SortKind.StringKey]]. One key or value filter immediately above that int, long, or string
   * project lowers too. Neither function is read. A second slot or a whole-row filter above the
   * key map, `mapValues`, a second map, a second slot or a whole-row filter above the long
   * project, a second slot, a whole-row filter above the string project, and every other map,
   * aggregate, or join under a sort stay on the row path. One [[PhysicalOp.MapKey]] on a scan or
   * an int-pair filter stack, or one key or value filter immediately above that map, lowers under
   * [[SortKind.IntValueDesc]]. A second slot and a whole-row filter stay on the row path. One
   * filter above an int, long, or string key sort lowers to [[PhysicalOp.Filter]] on
   * [[PhysicalOp.Slot.Row]] around that sort, and only for a fully present key column. The
   * pair-row filter drops a null key while the row path keeps it. The sort is
   * [[PlanSort.lowerInt]], [[PlanSort.lowerLong]], or [[PlanSort.lowerString]], not
   * [[lowerChild]]. [[PlanSort.acceptsAsChild]] stays false, so a null key, a second filter, a key
   * or value filter above the sort, and every other parent stay on the row path. A slot filter
   * sorts the survivor index. Over the budget, with spill on, that index is spilled. A long-pair
   * row filter and a whole-row string filter sort that index too. A long sort spills when
   * `spillEnabled` is on and the retained estimate exceeds `spillBudgetBytes`. The physical op
   * stays `SortByLongKey`. A string sort spills on that same budget. The physical op stays
   * `SortByStringKey`. At or under the budget, and whenever spill is off, the split stays in
   * memory and writes nothing. One map directly above an int, string, or long `groupByKey` lowers
   * to [[PhysicalOp.GroupedDecode]]. The group runs once. [[ColumnarInterpreter.decodeFor]] yields
   * `(K, Iterable[V])` and the logical function runs on those rows. The function is not inspected.
   * `values`, `take`, a second map, and a filter above that map stay on the row path. Int, long,
   * and string `keys` stay a distinct-key scan. [[partitioning]] and [[tryRun]] follow a refusal.
   * They also drop a lowered tree whose layout is invalid. `ScarletConf.traceLowering` prints one
   * line when this returns `None`. The flag is off by default, and the line is not built then.
   */
  def lower(plan: Plan[_]): Option[PhysicalOp] =
    lower(plan, QueryContext.compatibility)

  def lower(plan: Plan[_], query: QueryContext): Option[PhysicalOp] =
    inQuery(query) {
      val conf = query.conf
      if (!conf.columnarExecution) then None
      else if (!conf.traceLowering) then lowerPlan(plan)
      else LoweringTrace.traced(plan)(lowerPlan)
    }

  /**
   * Run `plan` on the columnar path. `None` means the caller should use the row path, including
   * when encode or interpretation threw [[ColumnarFallback]]. A user exception, including a
   * [[ClassCastException]] or [[IllegalArgumentException]] thrown from a lambda, propagates. The
   * single result cast is safe when selection succeeded: the decoded partitions have the plan's
   * element type.
   */
  def tryRun[A](plan: Plan[A]): Option[Seq[Partition[A]]] =
    tryRun(plan, QueryContext.compatibility)

  def tryRun[A](
      plan: Plan[A],
      query: QueryContext,
  ): Option[Seq[Partition[A]]] =
    inQuery(query) {
      accepted(plan, query) match
        case None => None
        case Some(op) => runLowered(plan, op, query)
    }

  /**
   * Decode a tree [[lower]] would hand to [[tryRun]]. The catch is the row-path fallback.
   * [[ColumnarFallback]] is its named form. Any other failure, including a boolean column in the
   * element pipeline, propagates.
   *
   * A pair, long-pair, triple, or string-pair stack whose selection steps are defined decodes
   * [[FilterChain.selected]], including a stack of one, and does not gather. That call interprets
   * the source under the stack, so this does not interpret the source again. Every other plan
   * decodes [[ColumnarInterpreter.interpret]]. [[PhysicalOp.GroupedDecode]] decodes the grouped
   * child once and runs the logical function on those rows. The result cast is the same erasure
   * boundary as [[tryRun]]: the decoded partitions have the plan's element type.
   */
  private[execution] def runLowered[A](
      plan: Plan[A],
      op: PhysicalOp,
      query: QueryContext,
  ): Option[Seq[Partition[A]]] =
    try
      val decoded = op match
        case PhysicalOp.Agg(child, AggForm.GroupedDecode, _) =>
          GroupedDecode.partitions(plan, child)
        case sum: PhysicalOp.JoinProbeSum => JoinProbeAggregate.partitions(plan, sum)
        case _ if op.kind eq PhysicalOp.Kind.Columns => Executor.partitions(op, query)
        case _ => decodeAccepted(op)
      Some(decoded.asInstanceOf[Seq[Partition[A]]])
    catch case _: ColumnarFallback => None

  /** Decode an accepted tree that is not a grouped map. Selection stacks are not gathered. */
  private def decodeAccepted(op: PhysicalOp): Seq[Partition[_]] =
    FilterChain.selected(
      op,
      selectedPartition = None,
      preserveAbsence = false,
      ordinals = ColumnUse.ordinals(op),
    ) match
      case Some(parts) =>
        parts.map { selected =>
          Partition(decodeSelected(selected, selected.count, op))
        }
      case None =>
        ColumnarInterpreter.decodeLowered(op)

  /**
   * Run an accepted plan until its first `n` results are available. Partition-preserving plans
   * interpret one source partition at a time. An int-key, long-key, or string-key sort is not
   * partition-preserving: the whole sort runs, then only the requested prefix is decoded across
   * the output partitions in order. An exchange, aggregate, or join is refused. `n <= 0` returns
   * empty without running. The catch is the row-path fallback. [[ColumnarFallback]] is its named
   * form. A user exception, including a [[ClassCastException]] or [[IllegalArgumentException]]
   * thrown from a lambda, propagates.
   */
  def tryTake[A](plan: Plan[A], n: Int): Option[Seq[A]] =
    tryTake(plan, n, QueryContext.compatibility)

  def tryTake[A](
      plan: Plan[A],
      n: Int,
      query: QueryContext,
  ): Option[Seq[A]] =
    inQuery(query) {
      if (n <= 0) then Some(Seq.empty[A])
      else
        accepted(plan, query) match
          case None => None
          case Some(op) if op.kind eq PhysicalOp.Kind.Columns =>
            // The prefix has the plan's element type.
            Executor.take(op, n, query).map(_.asInstanceOf[Seq[A]])
          case Some(op) =>
            // The prefix has the plan's element type. ColumnarQuery already caught a decline.
            ColumnarQuery.take(plan, op, n).map(_.asInstanceOf[Seq[A]])
    }

  private[execution] def takeAccepted(plan: Plan[_], op: PhysicalOp, n: Int): Option[Seq[Any]] =
    op match
      case PhysicalOp.Sort(_, SortForm.SortByIntKey) | PhysicalOp.Sort(_, SortForm.SortByLongKey) |
          PhysicalOp.Sort(_, SortForm.SortByStringKey) |
          PhysicalOp.Sort(_, SortForm.SortByLongValueDesc) |
          PhysicalOp.Sort(_, SortForm.SortByStringValueDesc) =>
        Some(
          ColumnarInterpreter.decodePrefixFor(ColumnarInterpreter.interpret(op), n, op),
        )
      case PhysicalOp.Sort(child, SortForm.SortByIntValueDesc) =>
        plan match
          case Plan.RelOp(Rel.Sort(_, _, Some(SortKind.IntValueDesc)), Vector(_)) =>
            Some(
              ColumnarInterpreter.decodePrefixFor(
                ColumnarInterpreter.Columns.Pairs(
                  SortArms.take(child, ColumnUse.ordinals(op), n),
                ),
                n,
                op,
              ),
            )
          case _ =>
            throw new IllegalStateException("SortByIntValueDesc expected a typed value sort")
      case other =>
        PartitionPreserving.of(other).map(count => prefixOf(other, count, n))

  /**
   * First `n` values in partition order. Decoding stops once `n` values are in hand, and every
   * batch of a partition contributes before the next partition is read. Each returned chunk is
   * appended once, in order.
   *
   * A partition-preserving pair, long-pair, triple, or string-pair filter stack, including a stack
   * of one, decodes a prefix of [[FilterChain.selected]]. The decoder sees `min(remaining, count)`
   * rows, so the rest of the index is not read and the stack is not gathered. Any other plan uses
   * [[ColumnarInterpreter.decodePrefixFor]].
   */
  private def prefixOf(op: PhysicalOp, count: Int, n: Int): Seq[Any] =
    val ordinals = ColumnUse.ordinals(op)
    takeChunks(
      n,
      Iterator.range(0, count).map { index => (remaining: Int) =>
        FilterChain.selected(
          op,
          Some(index),
          preserveAbsence = false,
          ordinals,
        ) match
          case Some(parts) => prefixSelected(parts, op, remaining)
          case None =>
            ColumnarInterpreter.decodePrefixFor(
              ColumnarInterpreter.interpret(op, Some(index)),
              remaining,
              op,
            )
      },
    )

  /** Prefix of one partition's selection. Later batches are not decoded once `limit` is filled. */
  private def prefixSelected(parts: Vector[Selected], op: PhysicalOp, limit: Int): Seq[Any] =
    takeChunks(
      limit,
      parts.iterator.map { selected => (remaining: Int) =>
        decodeSelected(selected, math.min(remaining, selected.count), op)
      },
    )

  /** `count` rows of `selected`, in index order. */
  private def decodeSelected(selected: Selected, count: Int, op: PhysicalOp): Seq[Any] =
    op.kind match
      case PhysicalOp.Kind.Pairs =>
        BatchCodec.decodeIntPairs(selected.batch, selected.rows, count)
      case PhysicalOp.Kind.LongPairs =>
        BatchCodec.decodeLongPairs(selected.batch, selected.rows, count)
      case PhysicalOp.Kind.Triples =>
        BatchCodec.decodeIntTriples(selected.batch, selected.rows, count)
      case PhysicalOp.Kind.StringPairs =>
        BatchCodec.decodeStringPairs(selected.batch, selected.rows, count)
      case other =>
        throw new ColumnarFallback(
          s"selection decode expected pairs, long pairs, triples, or string pairs, got $other",
        )

  /** Append chunks in order and stop once `limit` elements are stored. */
  @SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
  private[execution] def takeChunks[A](limit: Int, producers: Iterator[Int => Seq[A]]): Seq[A] =
    val acc = List.newBuilder[A]

    @tailrec
    def read(taken: Int): Unit =
      if (taken < limit && producers.hasNext) then
        val produce = producers.next()
        val chunk = produce(limit - taken)
        acc ++= chunk
        read(taken + chunk.length)

    read(0)
    acc.result()

  /**
   * Row count of a columnar plan. `None` means the row path. This does not decode a column.
   * [[PhysicalOp.GroupedDecode]] is the exception: the count is the mapped rows after one decode.
   * The trailing count folds an int, long, or dictionary-literal string chain without writing it.
   * A filter stack over an int-pair scan counts the source columns in the pair fold and does not
   * build a survivor index or a gathered batch. An int-key `distinct` over that stack counts
   * groups in [[DistinctKeyCount]]. Int, long, and string `groupByKey` counts occupied groups in
   * [[GroupByKeyCount]] and does not build value lists. A null key is dropped. Any other accepted
   * plan reads finished batch lengths. A string shape that is not the literal chain is that second
   * strategy. The catch is the row-path fallback. [[ColumnarFallback]] is its named form. A user
   * exception, including a [[ClassCastException]] or [[IllegalArgumentException]] thrown from a
   * lambda, propagates.
   */
  def tryCount(plan: Plan[_]): Option[Long] =
    tryCount(plan, QueryContext.compatibility)

  def tryCount(
      plan: Plan[_],
      query: QueryContext,
  ): Option[Long] =
    inQuery(query) {
      accepted(plan, query).flatMap(op => ColumnarQuery.count(plan, op))
    }

  /**
   * True when `plan` is a pair-slot filter stack whose source is an int-pair scan.
   * [[PredicatePlan.selectionSteps]] is defined for key, value, and row atoms, including a stack
   * of one. An empty stack, a long or string pair, a triple, and a stack reached through a map are
   * false, and [[finishedCount]] runs them.
   */
  private[execution] def countsFilteredPairs(op: PhysicalOp): Boolean =
    PredicatePlan.childOf(op) match
      case PhysicalOp.Scan(PhysicalOp.Kind.Pairs, _) =>
        PredicatePlan.compile(op).flatMap(PredicatePlan.selectionSteps) match
          case Some(steps) => steps.forall(pairCountStep)
          case None => false
      case _ => false

  private def pairCountStep(step: Selection.Step): Boolean = step match
    case Selection.Step.Int32(_, _) | Selection.Step.IntPair(_) => true
    case Selection.Step.Int64(_, _) | Selection.Step.Float64(_, _) | Selection.Step.Bool(_, _) |
        Selection.Step.Utf8(_, _) | Selection.Step.IntTriple(_, _) | Selection.Step.LongPair(_) |
        Selection.Step.StringPair(_) =>
      false

  /**
   * Counts the admitted stack over the source columns. A count does not read a copied batch, so
   * the scan is not encoded. Owned arrays are sliced like morsels and folded in parallel. A boxed
   * partition is one pass that keeps a null absent and does not retain a batch. `encoded` is a
   * no-op while the pair filter still demands both columns, so the steps stay on those logical
   * ordinals.
   */
  private[execution] def countFilteredPairs(op: PhysicalOp): Long =
    val compiled = PredicatePlan.compile(op).getOrElse(missingPairCount)
    val ordinals = ColumnUse.ordinals(op)
    val steps = PredicatePlan
      .selectionSteps(PredicatePlan.encoded(compiled, ordinals))
      .getOrElse(missingPairCount)
      .toList
    val partitions = PredicatePlan.childOf(op) match
      case PhysicalOp.Scan(PhysicalOp.Kind.Pairs, scanned) => scanned
      case _ => missingPairCount
    pairCount(partitions, steps, batchSize, parallelism)

  private def missingPairCount: Nothing =
    throw new IllegalStateException("pair filter count lost its scan")

  private[execution] def finishedCount(plan: Plan[_], op: PhysicalOp): Option[Long] =
    op match
      case PhysicalOp.Agg(child, AggForm.GroupedDecode, _) =>
        Some(GroupedDecode.count(plan, child))
      case sum: PhysicalOp.JoinProbeSum =>
        Some(JoinProbeAggregate.count(plan, sum))
      case group @ PhysicalOp.Agg(_, AggForm.GroupByKey, _) =>
        Some(GroupByKeyCount.of(group))
      case _ if op.kind eq PhysicalOp.Kind.Columns =>
        Some(Executor.rowCount(op, activeQueryContext))
      case _ =>
        Some(MatchCount.of(plan, op))

  /**
   * Wide sum of a finished int column. `None` means the row path, including a plan whose result is
   * not an int column. Null slots are skipped. This does not decode. The catch is the row-path
   * fallback. [[ColumnarFallback]] is its named form.
   */
  def trySumInt(plan: Plan[_]): Option[Long] =
    trySumInt(plan, QueryContext.compatibility)

  def trySumInt(
      plan: Plan[_],
      query: QueryContext,
  ): Option[Long] =
    inQuery(query) {
      accepted(plan, query).flatMap(op => ColumnarQuery.sumInt(plan, op))
    }

  /**
   * Sum of a double plan. `None` means the row path, including a plan whose result is not a double
   * column. A filter/project chain adds in the fused loop and does not write that chain's output
   * column. Null slots are skipped. The catch is the row-path fallback. [[ColumnarFallback]] is
   * its named form.
   */
  def trySumDouble(plan: Plan[_]): Option[Double] =
    trySumDouble(plan, QueryContext.compatibility)

  def trySumDouble(
      plan: Plan[_],
      query: QueryContext,
  ): Option[Double] =
    inQuery(query) {
      accepted(plan, query).flatMap(op => ColumnarQuery.sumDouble(plan, op))
    }

  /**
   * Sum of a float32 plan. `None` means the row path. Null slots are skipped. The total is a
   * `Float`, the same accumulator as the row fold. The catch is the row-path fallback.
   */
  def trySumFloat(plan: Plan[_]): Option[Float] =
    trySumFloat(plan, QueryContext.compatibility)

  def trySumFloat(
      plan: Plan[_],
      query: QueryContext,
  ): Option[Float] =
    inQuery(query) {
      accepted(plan, query).flatMap(op => ColumnarQuery.sumFloat(op))
    }

  /**
   * Wide sum of a finished long column. `None` means the row path, including a plan whose result
   * is not a long column. The sum wraps. Null slots are skipped. A filter/project chain adds in
   * the fused walk and does not write that chain's output column. The catch is the row-path
   * fallback. [[ColumnarFallback]] is its named form.
   */
  def trySumLong(plan: Plan[_]): Option[Long] =
    trySumLong(plan, QueryContext.compatibility)

  def trySumLong(
      plan: Plan[_],
      query: QueryContext,
  ): Option[Long] =
    inQuery(query) {
      accepted(plan, query).flatMap(op => ColumnarQuery.sumLong(plan, op))
    }

  /**
   * Folded wide sum of int pairs. `None` means the row path. A typed pair source runs
   * [[ColumnPipeline.sumByKey]]. A preceding row, key, or value filter is
   * [[PredicatePlan.pairSteps]] from one [[PredicatePlan.compile]]. A map that stays a pair is
   * still a [[com.ewoodbury.scarlet.columnar.PairStep.MapPair]]. Both run inside the partial
   * `sumInt32`. The child source is encoded with no predicate, so those steps run once. A source
   * descriptor supplies the type for empty partitions. A null component drops the row before those
   * steps. A 2-tuple of `Int` or null still witnesses a pair, so a leading null does not refuse
   * the encode. Any other cell type fails. This does not decode. A mistyped function throws a
   * plain `ClassCastException` and that exception propagates. Any other shape is refused. A pair
   * map that stays `(Int, Int)` lowers as well, and this sum still fuses it. [[groupedSumPeel]]
   * labels the walked steps and is not this action. A map to another pair type, such as
   * `(Long, Int)`, throws [[ColumnarFallback]] from the pair unbox and this catch returns `None`.
   * Erasure still lets [[lower]] accept that map.
   */
  def tryGroupedSum(plan: Plan[_]): Option[Long] =
    tryGroupedSum(plan, QueryContext.compatibility)

  def tryGroupedSum(
      plan: Plan[_],
      query: QueryContext,
  ): Option[Long] =
    inQuery(query) {
      if (!query.conf.columnarExecution) then None
      else
        val (base, steps) = peelPairOps(plan)
        base match
          case source: Plan.Source[_] =>
            try runGroupedSum(source, steps)
            catch case _: ColumnarFallback => None
          case _ => None
    }

  private[execution] def sumInt(plan: Plan[_], op: PhysicalOp): Long =
    (plan, op) match
      case (Plan.Source(_, _), PhysicalOp.Scan(PhysicalOp.Kind.Ints, partitions)) =>
        ColumnReduce.sumInt32(SourceEncode.encodeInts(partitions))
      case (_, PhysicalOp.Filter(child, PhysicalOp.Slot.Element, _)) if isInt(child) =>
        val keep = PredicatePlan.int32Filter(op)
        foldMorsels(ColumnarInterpreter.batchesOf(ColumnarInterpreter.interpret(child))) {
          morsel =>
            val column = Int32Pipeline.singleInt(morsel.batch)
            Int32Pipeline.sumFiltered(column, morsel.start, morsel.length, keep)
        }
      case (_, PhysicalOp.Pipeline(child, steps)) if isInt(child) =>
        foldMorsels(ColumnarInterpreter.batchesOf(ColumnarInterpreter.interpret(child))) {
          morsel =>
            ColumnarQuery.sumInts(morsel, steps)
        }
      case (
            Plan.RelOp(
              Rel.Project(_, _, Some(ColumnPick.Value)),
              Vector(Plan.MapValuesOp(source, _)),
            ),
            PhysicalOp.Column(PhysicalOp.MapValue(child, mapper), 1),
          ) if child.kind eq PhysicalOp.Kind.Pairs =>
        // Named erasure boundary. The descriptor check verified the declared `Int => Int` shape
        // before lowering, so this cast is safe.
        @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
        val fn = mapper.asInstanceOf[Int => Int]
        foldSliced(ColumnarInterpreter.pairsOf(ColumnarInterpreter.interpret(child))) { batch =>
          ColumnReduce.sumMappedInt32(batch, ordinal = 1, value => fn(value))
        }
      case (
            Plan.RelOp(Rel.Project(_, _, Some(ColumnPick.Key)), Vector(grouped)),
            PhysicalOp.Column(agg @ PhysicalOp.Agg(_, AggForm.CountByKey, _), 0),
          ) =>
        grouped match
          case Plan.RelOp(Rel.Aggregate(_, _, _, Some(AggKind.GroupByKey)), _) =>
            // The child kind is Pairs, but the kernel publishes distinct keys, not pair batches.
            ColumnReduce.sumInt32(
              ColumnarInterpreter.batchesOf(ColumnarInterpreter.interpret(op)),
            )
          case _ =>
            sumPairColumn(agg, ordinal = 0)
      case (
            Plan.RelOp(Rel.Project(_, _, Some(ColumnPick.Key)), Vector(_)),
            PhysicalOp.Column(child, 0),
          ) =>
        sumPairColumn(child, ordinal = 0)
      case (
            Plan.RelOp(Rel.Project(_, _, Some(ColumnPick.Value)), Vector(_)),
            PhysicalOp.Column(child, 1),
          ) if child.kind ne PhysicalOp.Kind.StringPairs =>
        sumPairColumn(child, ordinal = 1)
      case _ =>
        ColumnReduce.sumInt32(
          ColumnarInterpreter.batchesOf(ColumnarInterpreter.interpret(op)),
        )

  private[execution] def sumLong(plan: Plan[_], op: PhysicalOp): Long =
    (plan, op) match
      case (Plan.Source(_, _), PhysicalOp.Scan(PhysicalOp.Kind.Longs, partitions)) =>
        ColumnReduce.sumInt64(SourceEncode.encodeLongs(partitions), 0)
      case (_, PhysicalOp.Filter(child, PhysicalOp.Slot.Element, _)) if isLong(child) =>
        val keep = PredicatePlan.int64Filter(op)
        foldMorsels(ColumnarInterpreter.batchesOf(ColumnarInterpreter.interpret(child))) {
          morsel =>
            val column = Int64Pipeline.single(morsel.batch)
            Int64Pipeline.sum(
              column,
              morsel.start,
              morsel.length,
              List(Int64Pipeline.Step.Filter(keep)),
            )
        }
      case (_, PhysicalOp.Pipeline(child, steps)) if isLong(child) =>
        foldMorsels(ColumnarInterpreter.batchesOf(ColumnarInterpreter.interpret(child))) {
          morsel =>
            ColumnarQuery.sumLongs(morsel, steps)
        }
      case _ =>
        ColumnReduce.sumInt64(
          ColumnarInterpreter.batchesOf(ColumnarInterpreter.interpret(op)),
          0,
        )

  private[execution] def sumDouble(plan: Plan[_], op: PhysicalOp): Double = (plan, op) match
    case (Plan.Source(_, _), PhysicalOp.Scan(PhysicalOp.Kind.Floats, partitions)) =>
      ColumnReduce.sumFloat64(SourceEncode.encodeFloats(partitions))
    case (_, PhysicalOp.Filter(child, PhysicalOp.Slot.Element, _)) if isFloat(child) =>
      val keep = PredicatePlan.float64Filter(op)
      foldDouble(ColumnarInterpreter.batchesOf(ColumnarInterpreter.interpret(child))) { batch =>
        Float64Pipeline.sumFiltered(batch, keep)
      }
    case (_, PhysicalOp.Pipeline(child, steps)) if isFloat(child) =>
      foldDouble(ColumnarInterpreter.batchesOf(ColumnarInterpreter.interpret(child))) { batch =>
        ColumnarQuery.sumFloats(batch, steps)
      }
    case _ =>
      ColumnReduce.sumFloat64(
        ColumnarInterpreter.batchesOf(ColumnarInterpreter.interpret(op)),
      )

  /**
   * Pair filters and pair maps above `base`, in source order. A filter prefix is
   * [[PredicatePlan.pairKeeps]]: one [[PredicatePlan.compile]], then [[PredicatePlan.pairSteps]].
   * The map arm is cast here and called later, during the aggregate scan. A function that is not
   * `(Int, Int)` throws [[ColumnarFallback]] when the scan unboxes it. [[lower]] does not use this
   * peel.
   */
  private[execution] def peelPairOps(plan: Plan[_]): (Plan[_], List[PairStep]) =
    @tailrec
    def collect(current: Plan[_], steps: List[PairStep]): (Plan[_], List[PairStep]) =
      current match
        case Plan.FilterOp(_, _) | Plan.FilterKeysOp(_, _) | Plan.FilterValuesOp(_, _) =>
          val (child, kept) = PredicatePlan.pairKeeps(current)
          collect(child, kept.toList ++ steps)
        case Plan.MapOp(source, mapper) =>
          val project = mapper.asInstanceOf[((Int, Int)) => (Int, Int)]
          val step = PairStep.MapPair((key, value) => project((key, value)))
          collect(source, step :: steps)
        case _ => (current, steps)

    collect(plan, Nil)

  private def runGroupedSum(source: Plan.Source[_], steps: List[PairStep]): Option[Long] =
    if (!groupedPairSource(source)) then None
    else
      // `steps` already names every filter. This copy runs none of them.
      val parts = SourceEncode.encodeGroupedPairs(source.partitions)
      val grouped = ColumnPipeline.sumByKey(
        parts,
        keyOrdinal = 0,
        valueOrdinal = 1,
        numPartitions = shuffleWidth,
        parallelism = parallelism,
        batchSize = batchSize,
        steps = steps.toVector,
      )
      Some(ColumnReduce.sumInt64(grouped, ordinal = 1))

  /**
   * Structural peel label of the pair steps above a grouped int-pair source. Not an action shape,
   * not a [[com.ewoodbury.scarlet.core.Plan]] node, and not a [[PhysicalOp]]. `None` means the
   * plan is not that peel: columnar execution is off, or the base is not a grouped pair source. An
   * int-pair source is `GroupedSum(Scan)`. Pair filters and a pair map wrap it, in source order,
   * as `FilterRow`, `FilterKey`, `FilterValue`, or `MapPair`. [[tryGroupedSum]] runs a map that
   * stays `(Int, Int)`. A type-changing pair map keeps this peel label, and its run returns
   * `None`.
   */
  def groupedSumPeel(plan: Plan[_]): Option[String] =
    groupedSumPeel(plan, QueryContext.compatibility)

  def groupedSumPeel(plan: Plan[_], query: QueryContext): Option[String] =
    GroupedSumPeel.of(plan, query)

  /**
   * True when grouped sum can read `source` as int pairs. [[PlanNarrow.classify]] requires two
   * `Int` cells, so a leading null is not a pair and the encode never runs. A 2-tuple whose cells
   * are `Int` or null is still a pair. The boxed scan keeps that null absent for grouped sum and
   * for the other actions that encode the same source.
   */
  private[execution] def groupedPairSource(source: Plan.Source[_]): Boolean =
    PlanNarrow.classify(source).contains(PhysicalOp.Kind.Pairs) || nullablePairWitness(source)

  private def nullablePairWitness(source: Plan.Source[_]): Boolean =
    val values = source.partitions.iterator.flatMap(_.data.iterator)
    source.descriptor match
      case Plan.SourceDescriptor.Unknown =>
        values.nextOption().exists(IntPairCells.isNullablePair)
      case Plan.SourceDescriptor.Pairs =>
        values.nextOption() match
          case None => false
          case Some(first) =>
            IntPairCells.isNullablePair(first) && values.forall(IntPairCells.isNullablePair)
      case Plan.SourceDescriptor.Ints | Plan.SourceDescriptor.Longs |
          Plan.SourceDescriptor.Doubles | Plan.SourceDescriptor.Bools |
          Plan.SourceDescriptor.Strings | Plan.SourceDescriptor.LongPairs |
          Plan.SourceDescriptor.Float32s | Plan.SourceDescriptor.Columns =>
        false

  private[execution] def isInt(op: PhysicalOp): Boolean = op.kind match
    case PhysicalOp.Kind.Ints => true
    case _ => false

  private[execution] def isFloat(op: PhysicalOp): Boolean = op.kind match
    case PhysicalOp.Kind.Floats => true
    case _ => false

  private[execution] def isLong(op: PhysicalOp): Boolean = op.kind match
    case PhysicalOp.Kind.Longs => true
    case _ => false

  /**
   * Sum one int column of a pair plan. `ordinal` is 0 for keys and 1 for values. A filter stack
   * over an int-pair scan adds in the pair fold and does not build a survivor index or a gathered
   * batch. The stack is the one [[countsFilteredPairs]] admits, and only when the encoded columns
   * include that ordinal. Any other shape still interprets and sums the projected column.
   */
  private def sumPairColumn(child: PhysicalOp, ordinal: Int): Long =
    sumFilteredPairs(child, ordinal).getOrElse(
      foldSliced(ColumnarInterpreter.pairsOf(ColumnarInterpreter.interpret(child))) { batch =>
        ColumnReduce.sumInt32At(batch, ordinal)
      },
    )

  /**
   * True when [[countsFilteredPairs]] admits `plan` and `ordinal` is the projected pair column.
   * Keys are ordinal 0 and values are ordinal 1.
   */
  private def sumsFilteredPairs(op: PhysicalOp, ordinal: Int): Boolean =
    (ordinal == 0 || ordinal == 1) &&
      countsFilteredPairs(op) &&
      ColumnUse.ordinals(op).contains(ordinal)

  /**
   * Sums the admitted stack over the source columns. The total is a `Long` and nothing downstream
   * reads a copied batch, so the scan is not encoded. A null component stays absent, so a null
   * measure adds nothing and a null filter slot still fails the row. Steps keep the logical
   * ordinals of the two source columns. A shape that admission rejects returns `None`, so the
   * caller falls back rather than throwing.
   */
  private def sumFilteredPairs(op: PhysicalOp, ordinal: Int): Option[Long] =
    if (!sumsFilteredPairs(op, ordinal)) then None
    else
      for
        compiled <- PredicatePlan.compile(op)
        steps <- PredicatePlan.selectionSteps(compiled).map(_.toList)
        partitions <- PredicatePlan.childOf(op) match
          case PhysicalOp.Scan(PhysicalOp.Kind.Pairs, scanned) => Some(scanned)
          case _ => None
      yield pairSum(partitions, steps, ordinal, batchSize, parallelism)

  /**
   * Fold `fn` over morsels of the batches `op` produces. Each batch is cut with [[Morsels.of]] and
   * those morsels run on the scheduler, one visit each. An empty batch is one zero-length morsel.
   * A kernel that must see the whole batch uses [[foldWholeBatches]].
   */
  private[execution] def foldInterpreted(op: PhysicalOp)(fn: Morsel => Long): Long =
    foldMorsels(batchesFor(op))(fn)

  /**
   * Fold `fn` over the batches `op` produces, on the caller. The kernel sees each whole batch and
   * must handle any length, including zero. Nothing is cut into morsels. `fn` runs once per batch,
   * including an empty batch.
   */
  private[execution] def foldWholeBatches(op: PhysicalOp)(fn: ColumnBatch => Long): Long =
    batchesFor(op).foldLeft(0L)((total, batch) => total + fn(batch))

  /**
   * The batches `op` produces. Both fold entry points interpret through here, so they cannot
   * drift.
   */
  private def batchesFor(op: PhysicalOp): Vector[ColumnBatch] =
    ColumnarInterpreter.batchesOf(ColumnarInterpreter.interpret(op))

  /** Int and long element folds. Each morsel shares its batch. */
  private def foldMorsels(parts: Vector[ColumnBatch])(fn: Morsel => Long): Long =
    if (parts.isEmpty) then 0L
    else
      val morsels = parts.flatMap(part => Morsels.of(part, batchSize))
      val partials = MorselScheduler.map(morsels, parallelism)((_, morsel) => fn(morsel))
      partials.foldLeft(0L)(_ + _)

  /**
   * Copied slices. Pair-column sums still use this, including [[ColumnReduce.sumMappedInt32]]. Int
   * and long element folds use [[foldMorsels]].
   */
  private def foldSliced(parts: Vector[ColumnBatch])(fn: ColumnBatch => Long): Long =
    if (parts.isEmpty) then 0L
    else
      val slices = parts.flatMap(part => ColumnBatches.slice(part, batchSize))
      val partials = MorselScheduler.map(slices, parallelism)((_, slice) => fn(slice))
      partials.foldLeft(0L)(_ + _)

  private def foldDouble(parts: Vector[ColumnBatch])(fn: ColumnBatch => Double): Double =
    if (parts.isEmpty) then 0.0
    else
      // One left fold per partition. Double addition is not associative, so morsel totals
      // would not match a scan of the whole column.
      val partials = MorselScheduler.map(parts, parallelism)((_, part) => fn(part))
      partials.foldLeft(0.0)(_ + _)

  private def accepted(
      plan: Plan[_],
      query: QueryContext,
  ): Option[PhysicalOp] =
    lower(plan, query).filter(op => PlanInfo.infoOf(op).invalidReason.isEmpty)

  /**
   * Partition count when `op` keeps input order and the input partition count. `None` is an
   * exchange, aggregate, join, or key sort. A sort's output width is the shuffle width, so take
   * runs the whole sort instead of reading one input partition. A `(Long, Long)` scan keeps its
   * partitions, and `take` decodes that prefix. `take` must not read one partition of a wide op
   * and present it as the result.
   */
  private def lowerPlan(plan: Plan[_]): Option[PhysicalOp] =
    val (peeled, steps) = PlanNarrow.elementSteps(plan, Int.MaxValue)
    // A map or filter peels off a typed aggregate or a typed sort and leaves the rel as the base.
    steps match
      case Nil => lowerPlanNode(peeled)
      case List(ElementStep.Filter(predicate)) =>
        filterOverKeySort(peeled, predicate).orElse(lowerSteps(peeled, steps))
      case List(ElementStep.Project(_)) =>
        GroupedDecode.lower(peeled, lowerPlanNode).orElse(lowerSteps(peeled, steps))
      case _ => lowerSteps(peeled, steps)

  /**
   * One row filter whose base is an int, long, or string key sort. The shape is admitted only for
   * a fully present key column, because the pair-row filter drops a null key while the row path
   * keeps it. The sort is [[PlanSort.lowerInt]], [[PlanSort.lowerLong]], or
   * [[PlanSort.lowerString]], not [[lowerChild]]. A null key, a stack of two, a slot filter, and
   * every non-sort base return `None` or use [[lowerSteps]].
   */
  private def filterOverKeySort(base: Plan[_], predicate: AnyRef): Option[PhysicalOp] = base match
    case Plan.RelOp(Rel.Sort(_, _, Some(kind)), Vector(source)) if keySortPresent(kind, source) =>
      PlanSort
        .lowerKind(kind, source, lowerPlan)
        .flatMap(PlanNarrow.fixedFilter(_, PhysicalOp.Slot.Row, predicate))
    case _ => None

  /** One row filter is admitted over an int, long, or string key sort with a present key. */
  private def keySortPresent(kind: SortKind, source: Plan[?]): Boolean = kind match
    case SortKind.IntKey => presentSortKey(source, PhysicalOp.Kind.Pairs)
    case SortKind.LongKey => presentSortKey(source, PhysicalOp.Kind.LongPairs)
    case SortKind.StringKey => presentSortKey(source, PhysicalOp.Kind.StringPairs)
    case SortKind.IntValueDesc | SortKind.LongValueDesc | SortKind.StringValueDesc |
        SortKind.IntLongKey | SortKind.IntLongValueDesc =>
      false

  /**
   * True when every pair under `plan` has a present key of `kind`. A filter does not invent a key,
   * so the scan is the witness. An owned int-pair or long-pair array has no null. An unknown scan
   * is checked row by row, the same walk as [[nullablePairWitness]] on the strict side. A string
   * pair has no owned descriptor. A null key is false. A map under the sort is false.
   */
  private def presentSortKey(plan: Plan[_], kind: PhysicalOp.Kind): Boolean = plan match
    case source: Plan.Source[_] =>
      if (!PlanNarrow.classify(source).contains(kind)) then false
      else presentSourceKey(source, kind)
    case Plan.FilterOp(child, _) => presentSortKey(child, kind)
    case Plan.FilterKeysOp(child, _) => presentSortKey(child, kind)
    case Plan.FilterValuesOp(child, _) => presentSortKey(child, kind)
    case _ => false

  private def presentSourceKey(source: Plan.Source[_], kind: PhysicalOp.Kind): Boolean =
    (kind, source.descriptor) match
      case (PhysicalOp.Kind.Pairs, Plan.SourceDescriptor.Pairs) => true
      case (PhysicalOp.Kind.LongPairs, Plan.SourceDescriptor.LongPairs) => true
      case (_, Plan.SourceDescriptor.Unknown) =>
        source.partitions.iterator.flatMap(_.data.iterator).forall(presentKeyRow(_, kind))
      case _ => false

  private def presentKeyRow(row: Any, kind: PhysicalOp.Kind): Boolean = kind match
    case PhysicalOp.Kind.Pairs => IntPairCells.presentKey(row)
    case PhysicalOp.Kind.LongPairs => presentLongKey(row)
    case PhysicalOp.Kind.StringPairs => StringPairPlan.presentKey(row)
    case _ => false

  /** True when the key cell is a `Long`. A null key, or a non-pair, is false. */
  private def presentLongKey(row: Any): Boolean = row match
    case pair: Tuple2[?, ?] =>
      pair.productElement(0) match
        case _: Long => true
        case _ => false
    case _ => false

  private def lowerSteps(base: Plan[_], steps: List[ElementStep]): Option[PhysicalOp] =
    lowerChild(base).flatMap(child => PlanNarrow.lowerElementSteps(child, steps))

  /** A source cut into the same ranges as [[Morsels]] for the pair fold. */
  private enum PairPiece:
    case Owned(keys: Array[Int], values: Array[Int], start: Int, length: Int)
    case Boxed(rows: Iterable[?])

  private def pairCount(
      partitions: Seq[Partition[_]],
      steps: List[Selection.Step],
      batchSize: Int,
      parallelism: Int,
  ): Long =
    pairFold(partitions, batchSize, parallelism) { (keys, values, start, length) =>
      PairSourceFold.count(keys, values, start, length, steps)
    } { rows =>
      boxedPair(rows, steps, counting = true, measureOrdinal = 0)
    }

  private def pairSum(
      partitions: Seq[Partition[_]],
      steps: List[Selection.Step],
      measureOrdinal: Int,
      batchSize: Int,
      parallelism: Int,
  ): Long =
    require(
      measureOrdinal == 0 || measureOrdinal == 1,
      s"sum ordinal $measureOrdinal is not a pair column",
    )
    pairFold(partitions, batchSize, parallelism) { (keys, values, start, length) =>
      PairSourceFold.sum(keys, values, start, length, steps, measureOrdinal)
    } { rows =>
      boxedPair(rows, steps, counting = false, measureOrdinal = measureOrdinal)
    }

  private def pairFold(
      partitions: Seq[Partition[_]],
      batchSize: Int,
      parallelism: Int,
  )(
      owned: (Array[Int], Array[Int], Int, Int) => Long,
  )(
      boxedRows: Iterable[?] => Long,
  ): Long =
    val pieces = pairCuts(partitions, batchSize)
    if (pieces.isEmpty) then 0L
    else
      val partials = MorselScheduler.map(pieces, parallelism) { (_, piece) =>
        piece match
          case PairPiece.Owned(keys, values, start, length) =>
            owned(keys, values, start, length)
          case PairPiece.Boxed(rows) => boxedRows(rows)
      }
      partials.foldLeft(0L)(_ + _)

  private def pairCuts(
      partitions: Seq[Partition[_]],
      batchSize: Int,
  ): Vector[PairPiece] =
    partitions.toVector.flatMap { partition =>
      partition.data match
        case owned: IntPairArrays =>
          ColumnBatches.cuts(owned.keys.length, batchSize).map { case (start, length) =>
            PairPiece.Owned(owned.keys, owned.values, start, length)
          }
        case other =>
          // Named erasure boundary. Classification already selected `(Int, Int)` elements.
          // `productElement` keeps a null component absent.
          Vector(PairPiece.Boxed(other))
    }

  /**
   * One pass over boxed pairs. `counting` adds one per survivor. Otherwise `measureOrdinal` is
   * widened before the add. A null component fails a step that reads it and is not passed to that
   * predicate. A null measure adds nothing.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Var",
    ),
  )
  private def boxedPair(
      rows: Iterable[?],
      steps: List[Selection.Step],
      counting: Boolean,
      measureOrdinal: Int,
  ): Long =
    require(steps.nonEmpty, "a filter stack needs a predicate")
    pairRequireSteps(steps)
    val iterator = PairRow.iterator(rows)
    var total = 0L
    while (iterator.hasNext) {
      val pair = PairRow.read(iterator.next())
      var keyPresent = false
      var key = 0
      var valuePresent = false
      var value = 0
      pair.productElement(0) match
        case null => keyPresent = false
        case found: Int =>
          keyPresent = true
          key = found
        case other =>
          pairReject(other, "key")
      pair.productElement(1) match
        case null => valuePresent = false
        case found: Int =>
          valuePresent = true
          value = found
        case other =>
          pairReject(other, "value")
      if (pairKeeps(steps, keyPresent, key, valuePresent, value)) then
        if (counting) then total += 1L
        else
          val present = if (measureOrdinal == 0) then keyPresent else valuePresent
          if (present) then
            val stored = if (measureOrdinal == 0) then key else value
            total += stored.toLong
    }
    total

  @tailrec
  private def pairRequireSteps(steps: List[Selection.Step]): Unit =
    steps match
      case Nil => ()
      case Selection.Step.Int32(column, _) :: rest =>
        require(column == 0 || column == 1, s"count ordinal $column is not a pair column")
        pairRequireSteps(rest)
      case Selection.Step.IntPair(_) :: rest =>
        pairRequireSteps(rest)
      case _ =>
        require(false, "count steps are int slots or int pairs")

  @tailrec
  private def pairKeeps(
      steps: List[Selection.Step],
      keyPresent: Boolean,
      key: Int,
      valuePresent: Boolean,
      value: Int,
  ): Boolean =
    steps match
      case Nil => true
      case step :: rest =>
        if (pairKeepsStep(step, keyPresent, key, valuePresent, value)) then
          pairKeeps(rest, keyPresent, key, valuePresent, value)
        else false

  private def pairKeepsStep(
      step: Selection.Step,
      keyPresent: Boolean,
      key: Int,
      valuePresent: Boolean,
      value: Int,
  ): Boolean =
    step match
      case Selection.Step.Int32(0, predicate) => keyPresent && predicate(key)
      case Selection.Step.Int32(1, predicate) => valuePresent && predicate(value)
      case Selection.Step.Int32(ordinal, _) =>
        require(false, s"count ordinal $ordinal is not a pair column")
        false
      case Selection.Step.IntPair(predicate) =>
        keyPresent && valuePresent && predicate(key, value)
      case Selection.Step.Int64(_, _) | Selection.Step.Float64(_, _) | Selection.Step.Bool(_, _) |
          Selection.Step.Utf8(_, _) | Selection.Step.IntTriple(_, _) | Selection.Step.LongPair(_) |
          Selection.Step.StringPair(_) =>
        require(false, "count steps are int slots or int pairs")
        false

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
    ),
  )
  private def pairReject(found: Any, role: String): Nothing =
    val name = found.asInstanceOf[AnyRef].getClass.getName
    throw new ColumnarFallback(s"pair component expected an Int $role, found $name")
