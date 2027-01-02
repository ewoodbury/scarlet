package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicInteger

import scala.annotation.tailrec

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Runs every wide physical tree: scan, filter, project, compute, limit, group, join, sort, union,
 * distinct, intersect, except, and window, as stages of column batches. This is the only wide
 * executor; a tree it does not accept is refused.
 *
 * Narrow steps between limits run on each partition's batch. A limit is the next stage:
 * [[WideOrder.limit]] gathers the already-local batches in memory to one partition, without a
 * [[com.ewoodbury.scarlet.runtime.api.ShuffleService]] write. The next narrow step sees that
 * partition. A group uses the [[com.ewoodbury.scarlet.columnar.internal.HashExchange]] bucket
 * rule, in memory. A keyed group emits one partition per shuffle bucket. A global group stays one
 * partition. Neither group writes through the shuffle. A hash join uses the [[WideJoin]] kernels
 * and the same bucket rule, in memory, and emits one partition per shuffle bucket. A broadcast
 * join probes the already-local build and gathers to one partition. Neither join writes through
 * the shuffle. A sort emits one partition without a range shuffle. Rows are decoded only at the
 * action boundary.
 */
private[execution] object Executor:

  export NarrowPipeline.Step
  export PairFold.PairOp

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
  def act[R](plan: Plan[?], query: QueryContext, action: TypedAction[R]): Option[R] =
    PhysicalPlanner.inQuery[Option[R]](query) {
      action match
        case TypedAction.GroupedSum => RunAction.groupedSum(plan, query)
        case TypedAction.Take(n) if n <= 0 => Some(Seq.empty[Any]).asInstanceOf[Option[R]]
        case other =>
          PhysicalPlanner.accepted(plan, query).flatMap(op => finish[R](plan, op, query, other))
    }

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def finish[R](
      plan: Plan[?],
      op: PhysicalOp,
      query: QueryContext,
      action: TypedAction[R],
  ): Option[R] =
    val done: Option[Any] = action match
      case TypedAction.Collect() => RunAction.runLowered(plan, op, query)
      case TypedAction.Count => count(plan, op)
      case TypedAction.SumInt => when(RunAction.isInt(op))(RunAction.sumInt(plan, op))
      case TypedAction.SumLong =>
        when(RunAction.isLong(op))(RunAction.sumLong(plan, op))
      case TypedAction.SumDouble =>
        when(RunAction.isFloat(op))(RunAction.sumDouble(plan, op))
      case TypedAction.SumFloat =>
        // A float32 total is a `Float`. Null slots are skipped.
        when(op.kind eq PhysicalOp.Kind.Float32s)(
          Float32Kernel.sum(RunNarrow.batchesOf(RunColumns.interpret(op))),
        )
      case TypedAction.Take(n) if JoinedSum.matches(plan) =>
        // The join sum decodes (key, sum) rows, not the wide rows the Columns arm publishes.
        enter()
        try Some(JoinedSum.take(op, query, n))
        catch case _: ColumnarFallback => None
      case TypedAction.Take(n)
          if CountByGroup.decodes(op) || ExtremumByGroup.decodes(op) ||
            CountSumByGroup.decodes(op) =>
        // A typed count, extremum, or count-sum over a pair stack takes row prefixes like any
        // typed plan: the rows are the prefix [[interpret]] already returns, not the wide rows
        // the Columns arm publishes.
        enter()
        try RunAction.takeAccepted(plan, op, n)
        catch case _: ColumnarFallback => None
      case TypedAction.Take(n) if op.kind eq PhysicalOp.Kind.Columns => take(op, n, query)
      case TypedAction.Take(n) =>
        // The rows are the prefix [[interpret]] already returns, not a second decoder.
        enter()
        try RunAction.takeAccepted(plan, op, n)
        catch case _: ColumnarFallback => None
      case TypedAction.GroupedSum => None
    done.asInstanceOf[Option[R]]

  private val runs = new AtomicInteger

  /** Typed count, sum, and take calls since [[resetForTest]]. */
  def runsForTest: Int = runs.get()

  def resetForTest(): Unit =
    runs.set(0)

  /** Count finished rows. One int filter publishes the batches it counts. */
  def count(plan: Plan[?], op: PhysicalOp): Option[Long] =
    enter()
    try
      RunNarrow
        .trailingCount(plan, op)
        .orElse(
          Option.when(RunAction.countsFilteredPairs(op))(
            RunAction.countFilteredPairs(op),
          ),
        )
        .orElse(RunAction.finishedCount(plan, op))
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

  /** Runs `op`, or refuses a tree with a node this stage does not accept. */
  def partitions(op: PhysicalOp, query: QueryContext): Seq[Partition[Row]] =
    run(op, query).getOrElse(refuse(op))

  def take(op: PhysicalOp, n: Int, query: QueryContext): Option[Seq[Row]] =
    if n <= 0 then Some(Seq.empty[Row])
    else
      val streamed = compiled(op).flatMap { tree =>
        tree match
          case Tree.Scan(scan) =>
            streamOf(scan.partitions).map(stream => (stream, Vector.empty[Piece]))
          case Tree.Chain(Tree.Scan(scan), pieces) if simpleStreamPieces(pieces) =>
            streamOf(scan.partitions).map(stream => (stream, pieces))
          case _ => None
      }
      streamed match
        case Some((stream, pieces)) =>
          val parts =
            ExecutorBounded.evalStreamingChain(stream, pieces :+ Piece.Limit(n, 0), query)
          Some(
            parts.iterator
              .flatMap(part =>
                WideColumnExchange
                  .slicesOf(part)
                  .flatMap(slice => ExecutorBounded.rowsOf((slice.fields, slice.batch))),
              )
              .toSeq,
          )
        case None =>
          ExecutorBounded
            .boundedTake(op, n, query)
            .orElse(
              Some(partitions(op, query).iterator.flatMap(_.data.iterator).take(n).toSeq),
            )

  def batches(op: PhysicalOp, query: QueryContext): Seq[ColumnBatch] =
    stagedTables(op, query).map(_.batch)

  def rowCount(op: PhysicalOp, query: QueryContext): Long =
    compiled(op)
      .flatMap { tree =>
        RunColumns
          .foldIntJoin(tree, None, query)
          .orElse(RunColumns.countIntDistinct(tree, query))
          .orElse(RunColumns.countNarrow(tree, query))
          .orElse(SpilledJoin.countRows(tree, query))
      }
      .getOrElse {
        stagedTables(op, query).foldLeft(0L)((total, slice) => total + slice.batch.length.toLong)
      }

  /** Sum of long column `ordinal` of narrow steps over a scan, by [[NarrowPipeline.sum]]. */
  def sumLong(op: PhysicalOp, ordinal: Int, query: QueryContext): Option[Long] =
    compiled(op).flatMap { tree =>
      RunColumns
        .foldIntJoin(tree, Some(ordinal), query)
        .orElse(
          RunColumns.overNarrow(tree, query)((fields, batch, steps, from, until) =>
            NarrowPipeline.sum(fields, batch, steps, ordinal, from, until),
          ),
        )
    }

  private def stagedTables(
      op: PhysicalOp,
      query: QueryContext,
  ): Seq[WideColumnExchange.ColumnSlice] =
    val tree = compiled(op).map(JoinLiveness.annotate).getOrElse(refuse(op))
    scoped(query) {
      RepeatedParts
        .once(tree, query)(eval(_, query))
        .iterator
        .flatMap(WideColumnExchange.slicesOf)
        .toVector
    }

  private def refuse(op: PhysicalOp): Nothing =
    throw new IllegalStateException(s"executor does not accept ${op.shape}")

  private[execution] enum Piece:
    case Narrow(steps: Vector[Step])
    case Limit(count: Int, skip: Int)
    case Unnest(column: Int, keep: Vector[Int], outer: Boolean)
    case Group(
        key: Int,
        measure: Int,
        key2: Option[Int],
        distinct: Option[Int],
        textMin: Option[Int],
    )
    case GroupList(keys: Vector[Int], measures: Vector[Measure])
    case Sort(keys: Vector[SortKey])

    /**
     * One opaque step of a typed pair stack over the two pair columns, in stack order. Built only
     * under a count [[Piece.Group]] by [[compiled]]; [[RunColumns.foldPairGroup]] folds it, the
     * generic stage loop refuses it.
     */
    case Pair(op: PairOp)

    /** A sort cut to its first `count` rows. Built only by [[topped]], never compiled. */
    case Top(keys: Vector[SortKey], count: Int)

  /**
   * The column names of a join's two inputs, and more pairs of keys, as input ordinals. An inner
   * join has those that filters above it compare. It may use them to match fewer rows, and does
   * not have to, because the filters stay. An outer join has to use its pairs.
   */
  private[execution] final case class JoinSides(
      names: Option[(Vector[String], Vector[String])],
      others: Vector[(Int, Int)],
  )

  private[execution] object JoinSides:
    val unknown: JoinSides = JoinSides(None, Vector.empty)

  private[execution] enum Tree:
    case Scan(scan: PhysicalOp.Scan)
    case Chain(input: Tree, pieces: Vector[Piece])
    case Join(
        left: Tree,
        right: Tree,
        leftKey: Int,
        rightKey: Int,
        broadcast: Boolean,
        outer: Boolean,
        keep: Option[Set[Int]] = None,
        sides: JoinSides = JoinSides.unknown,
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

  def run(op: PhysicalOp, query: QueryContext): Option[Seq[Partition[Row]]] =
    compiled(op).map(JoinLiveness.annotate).map { tree =>
      scoped(query) {
        val finished = RepeatedParts.once(tree, query)(eval(_, query))
        query.memory.holding(ExecutorBounded.batchesOf(finished)) {
          ResultRows.scoped(query.memory) { rows =>
            finished.map { part =>
              Partition(
                WideColumnExchange
                  .slicesOf(part)
                  .flatMap(slice => rows.of(slice.fields, slice.batch)),
              )
            }
          }
        }
      }
    }

  /**
   * Runs a wide physical tree into public columnar batches without decoding rows. The partition
   * count, row order, and schema match [[run]].
   */
  def columnarBatches(op: PhysicalOp, query: QueryContext): Option[Vector[ColumnarBatch]] =
    compiled(op).map(JoinLiveness.annotate).map { tree =>
      scoped(query) {
        val finished = RepeatedParts.once(tree, query)(eval(_, query))
        query.memory.holding(ExecutorBounded.batchesOf(finished)) {
          ColumnarResult.of(finished, WideLowering.fieldsOf(op), query)
        }
      }
    }

  /**
   * Runs a wide physical tree and gives its columns to `use`, in the order of [[run]]. A result
   * that is made row by row from a streamed scan is given as it is read, and is never all in
   * memory. Any other result is complete first.
   */
  def each(op: PhysicalOp, query: QueryContext)(
      use: WideColumnExchange.ColumnSlice => Unit,
  ): Option[Unit] =
    compiled(op).map(JoinLiveness.annotate).map { tree =>
      scoped(query)(RepeatedParts.once(tree, query)(each(_, query)(use)))
    }

  private def each(tree: Tree, query: QueryContext)(
      use: WideColumnExchange.ColumnSlice => Unit,
  ): Unit =
    val streamed = tree match
      case Tree.Scan(scan) => streamOf(scan.partitions).map((_, Vector.empty[Piece]))
      case Tree.Chain(Tree.Scan(scan), pieces) if pieces.forall {
            case _: Piece.Narrow | _: Piece.Unnest => true
            case _ => false
          } =>
        streamOf(scan.partitions).map((_, pieces))
      case _ => None
    (streamed, tree) match
      case (Some((stream, pieces)), _) =>
        ExecutorBounded.eachSlice(stream, pieces, query)(use)
      case (None, Tree.Union(left, right)) =>
        each(left, query)(use)
        each(right, query)(use)
      case _ =>
        val finished = eval(tree, query)
        query.memory.holding(ExecutorBounded.batchesOf(finished)) {
          finished.foreach(part => WideColumnExchange.slicesOf(part).foreach(use))
        }

  /**
   * Tag shuffle writes with the active job, or bind and release this query's job when the caller
   * has no scope (direct tests).
   */
  private[execution] def scoped[A](query: QueryContext)(body: => A): A =
    if JobScope.current.isDefined then body
    else QueryContext.run(query)(_ => body)

  private[execution] def compiled(op: PhysicalOp): Option[Tree] = op match
    case scan: PhysicalOp.Scan => Some(Tree.Scan(scan))
    case PhysicalOp.WideLimit(child, count, skip) =>
      compiled(child).map(tree => chain(tree, Piece.Limit(count, skip)))
    case PhysicalOp.WideUnnest(child, column, keep, outer, _) =>
      compiled(child).map(tree => chain(tree, Piece.Unnest(column, keep, outer)))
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
      pairTree(child, key, measure, key2, distinct, textMin)
        .map(tree => chain(tree, Piece.Group(key, measure, key2, distinct, textMin)))
        .orElse {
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
    case PhysicalOp.WideJoin(left, right, leftKey, rightKey, strategy, others) =>
      joinTree(left, right, leftKey, rightKey, strategy.broadcast, strategy.outer, others)
    case PhysicalOp.Union(left, right) =>
      compiled(left).flatMap(l => compiled(right).map(r => Tree.Union(l, r)))
    case PhysicalOp.WideDistinct(child) =>
      compiled(child).map(ColumnDistinct.tree(child, _))
    case PhysicalOp.WideSetOp(left, right, all, intersect) =>
      compiled(left).flatMap(l =>
        compiled(right).map(r =>
          if intersect then Tree.Intersect(l, r, all) else Tree.Except(l, r, all),
        ),
      )
    case PhysicalOp.WideWindow(child, partitions, keys, calls, frame) =>
      compiled(child).map(tree => Tree.Window(tree, partitions, keys, calls, frame))
    case _ => None

  /**
   * A typed count or count-sum over an int or long pair stack: the classic count bundle (`key ==
   * measure`) or the count-sum bundle (the key column with the classic bundle over the value
   * column), and nothing else asked, over a scan, slot filters, and key or value maps. The stack's
   * opaque functions stay opaque, as [[Piece.Pair]] steps over the two pair columns, in stack
   * order. Any other group, kind, or node is [[scala.None]], and the wide path or the staged count
   * path runs.
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def pairTree(
      child: PhysicalOp,
      key: Int,
      measure: Int,
      key2: Option[Int],
      distinct: Option[Int],
      textMin: Option[Int],
  ): Option[Tree] =
    val bundle = key == measure || (key == 0 && measure == 1)
    if !bundle || key2.isDefined || distinct.isDefined || textMin.isDefined then None
    else
      KindTable.pairArm(child) match
        case Some(KindTable.PairArm.IntPairs) => pairOps(child, long = false).map(pairChain)
        case Some(KindTable.PairArm.LongPairs) => pairOps(child, long = true).map(pairChain)
        case _ => None

  private def pairChain(found: (PhysicalOp.Scan, Vector[PairOp])): Tree =
    val (scan, ops) = found
    Tree.Chain(Tree.Scan(scan), ops.map(Piece.Pair.apply))

  /**
   * The pair scan under the stack and its steps in dataflow order. A named erasure boundary: the
   * plan node witnessed the declared shape, as [[PredicatePlan]] and [[MapIntKey.columns]] cast. A
   * whole-row filter, a project, a pipeline, an int-long map, or a key map over a long stack is
   * [[scala.None]].
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def pairOps(op: PhysicalOp, long: Boolean): Option[(PhysicalOp.Scan, Vector[PairOp])] =
    op match
      case scan: PhysicalOp.Scan
          if (if long then scan.sourceKind == PhysicalOp.Kind.LongPairs
              else scan.sourceKind == PhysicalOp.Kind.Pairs) =>
        Some((scan, Vector.empty[PairOp]))
      case PhysicalOp.Filter(child, slot, predicate) =>
        pairOps(child, long).flatMap { (scan, ops) =>
          slotColumn(slot).map { column =>
            val keep =
              if long then PairOp.KeepLong(column, predicate.asInstanceOf[Long => Boolean])
              else PairOp.Keep(column, predicate.asInstanceOf[Int => Boolean])
            (scan, ops :+ keep)
          }
        }
      case PhysicalOp.MapKey(child, fn) if !long =>
        pairOps(child, long).map((scan, ops) => (scan, ops :+ PairOp.Map(0, fn)))
      case PhysicalOp.MapValue(child, fn) =>
        pairOps(child, long).map { (scan, ops) =>
          val map =
            if long then PairOp.MapLong(1, fn.asInstanceOf[Long => Long])
            else PairOp.Map(1, fn.asInstanceOf[Int => Int])
          (scan, ops :+ map)
        }
      case _ => None

  private def slotColumn(slot: PhysicalOp.Slot): Option[Int] = slot match
    case PhysicalOp.Slot.Key => Some(0)
    case PhysicalOp.Slot.Value => Some(1)
    case _ => None

  private def joinTree(
      left: PhysicalOp,
      right: PhysicalOp,
      leftKey: Int,
      rightKey: Int,
      broadcast: Boolean,
      outer: Boolean,
      others: Vector[(Int, Int)],
  ): Option[Tree] =
    compiled(left).flatMap { l =>
      compiled(right).map { r =>
        val names = for
          leftFields <- WideLowering.fieldsOf(left)
          rightFields <- WideLowering.fieldsOf(right)
        yield (leftFields.map(_.name), rightFields.map(_.name))
        Tree.Join(l, r, leftKey, rightKey, broadcast, outer, None, JoinSides(names, others))
      }
    }

  /**
   * A group reads only its key and measure columns. When the tree already ends in a narrow pass,
   * or the tree is a bare scan, a project drops the other columns before the group, so the
   * exchange scatters only what the group reads.
   */
  private def narrowed(
      child: PhysicalOp,
      tree: Tree,
      used: Vector[Int],
  ): Option[(Tree, Int => Int)] =
    tree match
      case Tree.Chain(_, pieces) if pieces.lastOption.exists(_.isInstanceOf[Piece.Narrow]) =>
        prune(child, used).map((chosen, at) => (addStep(tree, Step.Project(chosen)), at))
      case Tree.Scan(_) if child.isInstanceOf[PhysicalOp.Scan] =>
        prune(child, used).map((chosen, at) => (addStep(tree, Step.Project(chosen)), at))
      case _ => None

  /** The kept `(ordinal, name)` pairs and the old-to-new ordinal map, or `None` to keep all. */
  private def prune(
      child: PhysicalOp,
      used: Vector[Int],
  ): Option[(Vector[(Int, String)], Int => Int)] =
    WideLowering.fieldsOf(child).flatMap { fields =>
      val kept = used.distinct.sorted
      val chosen = kept.flatMap(o => fields.lift(o).map(o -> _.name))
      val names = chosen.map(_._2)
      if kept.isEmpty || chosen.size != kept.size || kept.size == fields.size ||
        names.distinct.size != names.size
      then None
      else Some((chosen, kept.zipWithIndex.toMap))
    }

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
  private def appendSteps(
      fields: Vector[ColumnField],
      spec: Vector[(Expr, String)],
  ): Option[(Vector[Step], Vector[ColumnField])] =
    val width = fields.size
    val prefixMatches =
      spec.size > width &&
        spec.take(width).zip(fields).zipWithIndex.forall {
          case (((Expr.Col(from), name), field), at) => from == at && name.equals(field.name)
          case _ => false
        }
    if !prefixMatches then None
    else
      spec.drop(width).foldLeft(Option((Vector.empty[Step], fields))) {
        case (Some((steps, known)), (expr, name)) =>
          Expr
            .leaf(expr)
            .filter(_ => name.nonEmpty && !known.exists(_.name.equals(name)))
            .flatMap(compute =>
              ColumnExpr.resultKind(compute, known).map { kind =>
                (steps :+ Step.Compute(compute, name), known :+ ColumnField(name, kind))
              },
            )
        case (None, _) => None
      }

  private def flatSteps(
      fields: Vector[ColumnField],
      spec: Vector[(Expr, String)],
  ): Option[(Vector[Step], Vector[ColumnField])] =
    val width = fields.size
    val (computes, ats) = Expr.flatten(spec.map(_._1), width)
    val names = computes.indices.foldLeft(fields.map(_.name)) { (taken, k) =>
      val wanted = ats.zip(spec).collectFirst { case (at, (_, name)) if at == width + k => name }
      val free = Iterator.from(0).map(n => s"$$t$k" + "$" * n).find(!taken.contains(_))
      taken :+ wanted
        .filter(name => name.nonEmpty && !taken.contains(name))
        .orElse(free)
        .getOrElse("")
    }
    val computedNames = names.drop(width)
    val all = computes.zip(computedNames).foldLeft(Option(fields)) { case (acc, (compute, name)) =>
      acc.flatMap { known =>
        ColumnExpr
          .resultKind(compute, known)
          .map(kind => known :+ ColumnField(name, kind))
      }
    }
    val select = ats.zip(spec.map(_._2))
    val whole = ats == names.indices.toVector && spec.map(_._2) == names
    all.filter(known => whole || legal(select, known)).map { known =>
      val steps = computes.zip(computedNames).map((compute, name) => Step.Compute(compute, name))
      if whole then (steps, known)
      else
        (
          steps :+ Step.Project(select),
          select.flatMap((o, name) => known.lift(o).map(_.copy(name = name))),
        )
    }

  /** In-range ordinals. One can repeat, and so can a name, as those of two joined tables do. */
  private def legal(spec: Vector[(Int, String)], fields: Vector[ColumnField]): Boolean =
    spec.nonEmpty &&
      spec.forall((ordinal, name) => name.nonEmpty && ordinal >= 0 && ordinal < fields.size)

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

  /**
   * The comparisons that `pieces` start with. They only drop rows, so running them early as well
   * changes nothing.
   */
  private[execution] def leadingFilters(pieces: Vector[Piece]): Vector[Step] =
    pieces.headOption match
      case Some(Piece.Narrow(steps)) =>
        steps.takeWhile {
          case Step.Filter(_, _) => true
          case _ => false
        }
      case _ => Vector.empty[Step]

  /** Runs `pieces` over `done`, one stage each. */
  @tailrec
  private def runPieces(
      done: Seq[Partition[WideColumnExchange.ColumnSlice]],
      pieces: Vector[Piece],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val parts = SplitGroups.forPieces(done, pieces)
    val width = parts.iterator.flatMap(WideColumnExchange.slicesOf).nextOption().map(_.fields.size)
    width.flatMap(TopFirst.move(pieces, _)).getOrElse(pieces) match
      case piece +: after => runPieces(runPiece(parts, piece, query), after, query)
      case _ => parts

  private def runPiece(
      parts: Seq[Partition[WideColumnExchange.ColumnSlice]],
      piece: Piece,
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    query.memory.holding(ExecutorBounded.batchesOf(parts))(runHeld(parts, piece, query))

  private def runHeld(
      parts: Seq[Partition[WideColumnExchange.ColumnSlice]],
      piece: Piece,
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    piece match
      case Piece.Top(keys, count) =>
        ColumnSort.top(parts, keys, count, query)
      case Piece.Narrow(steps) =>
        ExecutorBounded.narrowSlices(parts, steps, query)
      case Piece.Limit(count, skip) =>
        Seq(ExecutorBounded.limitSlices(parts, count, skip))
      case unnest: Piece.Unnest =>
        ExecutorBounded.unnestSlices(parts, unnest, query)
      // Group and sort reserve what they add in ColumnSpill.
      case Piece.Group(key, measure, key2, distinct, textMin) =>
        ColumnGroup.classic(parts, key, measure, key2, distinct, textMin, query)
      case Piece.GroupList(keys, measures) =>
        ColumnGroup.list(parts, keys, measures, query)
      case Piece.Sort(keys) =>
        ColumnSort.run(parts, keys, query)
      case Piece.Pair(op) =>
        throw new IllegalStateException(
          s"a pair step $op runs only in a fused typed count, not the wide stage loop",
        )

  private[execution] def eval(
      tree: Tree,
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    tree match
      case Tree.Scan(scan) =>
        streamOf(scan.partitions) match
          case Some(stream) => ExecutorBounded.evalStreamingChain(stream, Vector.empty, query)
          case None => ExecutorBounded.narrowSlices(scan.partitions, Vector.empty, query)
      case Tree.Chain(input, pieces) =>
        input match
          case Tree.Scan(scan) =>
            streamOf(scan.partitions) match
              case Some(stream) if simpleStreamPieces(pieces) =>
                return ExecutorBounded.evalStreamingChain(stream, pieces, query)
              case _ => ()
            if ExecutorBounded.boundedColumns(scan.partitions, pieces) then
              return ExecutorBounded.evalBoundedColumns(scan.partitions, pieces, query)
          case _ => ()
        // A fold runs the scan's narrow pass and the pieces it names in one pass.
        val folded = (input, pieces) match
          case (
                Tree.Scan(scan),
                Piece.Narrow(steps) +: Piece.GroupList(keys, measures) +: after,
              ) =>
            (if keys.isEmpty then RunColumns.foldAffineSums(scan, steps, measures, query)
             else None)
              .orElse(
                FusedScanGroup
                  .foldGroupList(scan, steps, keys, measures, leadingFilters(after), query),
              )
              .map((2, _))
          case (
                Tree.Scan(scan),
                Piece.GroupList(keys, measures) +: after,
              ) =>
            FusedScanGroup
              .foldGroupList(scan, Vector.empty, keys, measures, leadingFilters(after), query)
              .map((1, _))
          case (
                Tree.Scan(scan),
                Piece.Narrow(steps) +: Piece.Group(k, m, k2, None, textMin) +: after,
              ) =>
            FusedScanGroup
              .foldClassicGroup(scan, steps, k, m, k2, textMin, leadingFilters(after), query)
              .orElse(
                if k2.isEmpty && textMin.isEmpty then
                  RunColumns.foldGroup(scan, steps, k, m, query)
                else None,
              )
              .map((2, _))
          case (
                Tree.Scan(scan),
                Piece.Group(k, m, k2, None, textMin) +: after,
              ) =>
            FusedScanGroup
              .foldClassicGroup(
                scan,
                Vector.empty,
                k,
                m,
                k2,
                textMin,
                leadingFilters(after),
                query,
              )
              .map((1, _))
          case (
                Tree.Scan(scan),
                Piece.Narrow(steps) +: Piece.Sort(
                  Vector(SortKey(value, true, false), SortKey(key, false, false)),
                ) +:
                Piece.Limit(count, skip) +: after,
              )
              if after.size <= 1 && count >= 0 && skip >= 0 &&
                count.toLong + skip < Int.MaxValue =>
            val select = after.headOption.map {
              case Piece.Narrow(Vector(Step.Project(spec))) => Some(spec)
              case _ => None
            }
            if select.contains(None) then None
            else
              // Keep the top `count + skip` pairs, then drop the first `skip`.
              RunColumns
                .foldTop(scan, steps, key, value, count + skip, select.flatten, query)
                .map(parts =>
                  (3 + after.size, Seq(ExecutorBounded.limitSlices(parts, count, skip))),
                )
          case _ =>
            StreamedJoin
              .fold(input, pieces, query)
              .orElse(StreamedSort.fold(input, topped(pieces), query))
        val (rest, started) = (input, pieces.headOption) match
          case _ if folded.isDefined =>
            folded.fold((pieces, Seq.empty[Partition[WideColumnExchange.ColumnSlice]]))(
              (used, parts) => (pieces.drop(used), parts),
            )
          case (Tree.Scan(scan), Some(Piece.Narrow(steps))) =>
            val rest = pieces.drop(1)
            val read = StreamedSort.decoding(scan.partitions, pieces) {
              ExecutorBounded.narrowSlices(scan.partitions, steps, query)
            }
            (rest, read)
          case (Tree.Scan(scan), _) =>
            val read = StreamedSort.decoding(scan.partitions, pieces) {
              ExecutorBounded.narrowSlices(scan.partitions, Vector.empty, query)
            }
            (pieces, read)
          case (other: Tree.Join, Some(first @ Piece.Narrow(_))) =>
            StreamedJoin
              .collect(Tree.Chain(other, Vector(first)), query)
              .map((pieces.drop(1), _))
              .getOrElse((pieces, eval(other, query)))
          case (window: Tree.Window, _) =>
            val (now, after) = pieces.span(StreamedSort.alone)
            (after, evalWindow(window, now, query))
          case (other, _) =>
            (pieces, eval(other, query))
        runPieces(started, topped(rest), query)
      case join: Tree.Join =>
        StreamedJoin.collect(join, query).getOrElse(evalJoin(join, query))
      case Tree.Union(left, right) =>
        val leftParts = eval(left, query)
        val rightParts = evalHolding(leftParts, right, query)
        query.memory.holding(
          ExecutorBounded.batchesOf(leftParts) ++ ExecutorBounded.batchesOf(rightParts),
        ) {
          leftParts ++ rightParts
        }
      case Tree.Distinct(input) =>
        val parts = eval(input, query)
        query.memory.holding(ExecutorBounded.batchesOf(parts)) {
          ColumnDistinct.run(parts, query)
        }
      case Tree.Intersect(left, right, all) =>
        val leftParts = eval(left, query)
        val rightParts = evalHolding(leftParts, right, query)
        query.memory.holding(
          ExecutorBounded.batchesOf(leftParts) ++ ExecutorBounded.batchesOf(rightParts),
        ) {
          ColumnSetOp.intersect(leftParts, rightParts, all, query)
        }
      case Tree.Except(left, right, all) =>
        val leftParts = eval(left, query)
        val rightParts = evalHolding(leftParts, right, query)
        query.memory.holding(
          ExecutorBounded.batchesOf(leftParts) ++ ExecutorBounded.batchesOf(rightParts),
        ) {
          ColumnSetOp.except(leftParts, rightParts, all, query)
        }
      case window: Tree.Window => evalWindow(window, Vector.empty, query)

  /** A window and then `after`, which takes each batch alone. */
  private def evalWindow(
      window: Tree.Window,
      after: Vector[Piece],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val Tree.Window(input, partitions, keys, calls, frame) = window
    def ranked(parts: Seq[Partition[WideColumnExchange.ColumnSlice]]) =
      val rows = query.memory.holding(ExecutorBounded.batchesOf(parts)) {
        ColumnWindow.rank(parts, partitions, keys, calls, frame, query)
      }
      runPieces(rows, after, query)
    val order = WindowSpill.orderOf(partitions, keys)
    StreamedSort.source(input, query).filter(_ => order.nonEmpty) match
      case Some((stream, pieces)) =>
        StreamedSort.read(stream, pieces, order, Int.MaxValue, query)(ranked) { rows =>
          ColumnWindow.overSorted(rows, partitions, keys, calls, frame, after, query)
        }
      case None => ranked(eval(input, query))

  /** [[eval]] while the finished `held` waits for it, so that both are reserved. */
  private def evalHolding(
      held: Seq[Partition[WideColumnExchange.ColumnSlice]],
      tree: Tree,
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    query.memory.holding(ExecutorBounded.batchesOf(held))(eval(tree, query))

  /** A join whose sides are both read before it starts. */
  private def evalJoin(
      join: Tree.Join,
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val Tree.Join(left, right, _, _, _, outer, _, _) = join
    val filters = new Reservation(Some(query.memory))
    val (probeParts, buildParts) =
      try
        JoinFilters.leftFirst(join, query) match
          case Some(target) =>
            val leftParts = eval(left, query)
            JoinFilters.intoRight(target, leftParts, join.leftKey, filters)
            (leftParts, evalHolding(leftParts, right, query))
          case None =>
            if outer then
              val leftParts = eval(left, query)
              (leftParts, evalHolding(leftParts, right, query))
            else
              val buildParts = eval(right, query)
              val filter =
                JoinFilters.intoLeft(join, buildParts, join.rightKey, query, filters)
              (filter(evalHolding(buildParts, left, query)), buildParts)
      finally filters.close()
    joined(join, probeParts, buildParts, query)

  /** The join of two sides that are in memory. */
  private[execution] def joined(
      join: Tree.Join,
      left: Seq[Partition[WideColumnExchange.ColumnSlice]],
      right: Seq[Partition[WideColumnExchange.ColumnSlice]],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    query.memory.holding(
      ExecutorBounded.batchesOf(left) ++ ExecutorBounded.batchesOf(right),
    ) {
      ColumnJoin.run(
        left,
        right,
        join.leftKey,
        join.rightKey,
        join.broadcast,
        join.outer,
        query,
        join.keep,
        join.sides.others,
      )
    }

  private[execution] def boundedInputRowsForTest: Long =
    ExecutorBounded.boundedInputRowsForTest

  private[execution] def resetBoundedInputRowsForTest(): Unit =
    ExecutorBounded.resetBoundedInputRowsForTest()

  private def streamOf(parts: Seq[Partition[?]]): Option[StreamedPartitions] = parts match
    case stream: StreamedPartitions => Some(stream)
    case _ => None

  /** Pieces that take each part of a scan alone. A limit stops the scan. */
  private[execution] def simpleStreamPieces(pieces: Vector[Piece]): Boolean =
    pieces.forall {
      case _: Piece.Narrow | _: Piece.Limit | _: Piece.Unnest => true
      case _ => false
    }
