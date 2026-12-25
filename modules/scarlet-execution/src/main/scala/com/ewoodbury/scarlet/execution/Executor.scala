package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}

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
          val parts = evalStreamingChain(stream, pieces :+ Piece.Limit(n, 0), query)
          Some(
            parts.iterator
              .flatMap(part =>
                WideColumnExchange
                  .slicesOf(part)
                  .flatMap(slice => rowsOf((slice.fields, slice.batch))),
              )
              .toSeq,
          )
        case None =>
          boundedTake(op, n, query).orElse(
            Some(partitions(op, query).iterator.flatMap(_.data.iterator).take(n).toSeq),
          )

  def batches(op: PhysicalOp, query: QueryContext): Seq[ColumnBatch] =
    stagedTables(op, query).map(_.batch)

  def rowCount(op: PhysicalOp, query: QueryContext): Long =
    compiled(op) match
      case Some(tree) if hasStream(tree) =>
        RunColumns.countNarrow(tree, query).getOrElse {
          stagedTables(op, query).foldLeft(0L)((total, slice) => total + slice.batch.length.toLong)
        }
      case compiledTree =>
        compiledTree
          .flatMap { tree =>
            RunColumns
              .foldIntJoin(tree, None, query)
              .orElse(RunColumns.countIntDistinct(tree, query))
              .orElse(RunColumns.countNarrow(tree, query))
          }
          .getOrElse {
            stagedTables(op, query).foldLeft(0L)((total, slice) =>
              total + slice.batch.length.toLong,
            )
          }

  private def hasStream(tree: Tree): Boolean = tree match
    case Tree.Scan(scan) => streamOf(scan.partitions).isDefined
    case Tree.Chain(input, _) => hasStream(input)
    case Tree.Join(left, right, _, _, _, _, _) => hasStream(left) || hasStream(right)
    case Tree.Union(left, right) => hasStream(left) || hasStream(right)
    case Tree.Distinct(input) => hasStream(input)
    case Tree.Intersect(left, right, _) => hasStream(left) || hasStream(right)
    case Tree.Except(left, right, _) => hasStream(left) || hasStream(right)
    case Tree.Window(input, _, _, _, _) => hasStream(input)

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
      eval(tree, query).iterator.flatMap(WideColumnExchange.slicesOf).toVector
    }

  private def refuse(op: PhysicalOp): Nothing =
    throw new IllegalStateException(s"executor does not accept ${op.shape}")

  private[execution] enum Piece:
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

    /**
     * One opaque step of a typed pair stack over the two pair columns, in stack order. Built only
     * under a count [[Piece.Group]] by [[compiled]]; [[RunColumns.foldPairGroup]] folds it, the
     * generic stage loop refuses it.
     */
    case Pair(op: PairOp)

    /** A sort cut to its first `count` rows. Built only by [[topped]], never compiled. */
    case Top(keys: Vector[SortKey], count: Int)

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

  private[execution] def compiled(op: PhysicalOp): Option[Tree] = op match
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
    // A select over a Top-N keeps only its columns and the keys through the selection, the same
    // narrowing as a select over a sort, then applies the limit.
    case PhysicalOp.WideProject(
          PhysicalOp.WideTopN(child, keys, count, skip),
          Vector(Step.Project(select)),
          _,
        ) =>
      compiled(child).map { tree =>
        narrowed(child, tree, select.map(_._1) ++ keys.map(_.ordinal)) match
          case Some((kept, at)) =>
            val topped =
              chain(
                chain(
                  kept,
                  Piece.Sort(keys.map(key => key.copy(ordinal = at(key.ordinal)))),
                ),
                Piece.Limit(count, skip),
              )
            addStep(topped, Step.Project(select.map((ordinal, name) => (at(ordinal), name))))
          case None =>
            val topped = chain(chain(tree, Piece.Sort(keys)), Piece.Limit(count, skip))
            addStep(topped, Step.Project(select))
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
    case PhysicalOp.WideTopN(child, keys, count, skip) =>
      // `topped` fuses the sort and limit into one bounded `Piece.Top` at eval time.
      compiled(child).map(tree => chain(chain(tree, Piece.Sort(keys)), Piece.Limit(count, skip)))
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
          case Some(fields) =>
            val kept = used.distinct.sorted
            val chosen = kept.flatMap(o => fields.lift(o).map(o -> _.name))
            val names = chosen.map(_._2)
            if chosen.size != kept.size || kept.size == fields.size || names.distinct.size != names.size
            then None
            else
              val at = kept.zipWithIndex.toMap
              Some((addStep(tree, Step.Project(chosen)), at))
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

  /** Distinct in-range ordinals; a repeated name is only one the input already repeats. */
  private def legal(spec: Vector[(Int, String)], fields: Vector[ColumnField]): Boolean =
    spec.nonEmpty &&
      spec.forall((ordinal, name) => name.nonEmpty && ordinal >= 0 && ordinal < fields.size) &&
      spec.map(_._1).distinct.size == spec.size &&
      spec.forall((ordinal, name) =>
        spec.count(_._2 == name) == 1 || fields.lift(ordinal).exists(_.name == name),
      )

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

  private[execution] def eval(
      tree: Tree,
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    tree match
      case Tree.Scan(scan) =>
        streamOf(scan.partitions) match
          case Some(stream) => evalStreamingChain(stream, Vector.empty, query)
          case None => narrowSlices(scan.partitions, Vector.empty, query)
      case Tree.Chain(input, pieces) =>
        input match
          case Tree.Scan(scan) =>
            streamOf(scan.partitions) match
              case Some(stream) if simpleStreamPieces(pieces) =>
                return evalStreamingChain(stream, pieces, query)
              case _ => ()
            if boundedColumns(scan.partitions, pieces) then
              return evalBoundedColumns(scan.partitions, pieces, query)
          case _ => ()
        // A fold runs the scan's narrow pass and the pieces it names in one pass.
        val folded = (input, pieces) match
          case (
                Tree.Scan(scan),
                Piece.Narrow(steps) +: Piece.Group(k, m, None, None, None) +: _,
              ) =>
            RunColumns.foldGroup(scan, steps, k, m, query).map((2, _))
          case (
                Tree.Scan(scan),
                Piece.Narrow(steps) +: Piece.GroupList(keys, measures) +: _,
              ) if keys.isEmpty =>
            RunColumns.foldAffineSums(scan, steps, measures, query).map((2, _))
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
              RunColumns
                .foldTop(scan, steps, key, value, count, select.flatten, query)
                .map(
                  (3 + after.size, _),
                )
          case _ => None
        val (rest, started) = (input, pieces.headOption) match
          case _ if folded.isDefined =>
            folded.fold((pieces, Seq.empty[Partition[WideColumnExchange.ColumnSlice]]))(
              (used, parts) => (pieces.drop(used), parts),
            )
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
            case Piece.Pair(op) =>
              throw new IllegalStateException(
                s"a pair step $op runs only in a fused typed count, not the wide stage loop",
              )
        }
      case Tree.Join(left, right, leftKey, rightKey, broadcast, outer, keep) =>
        val (probeParts, buildParts) =
          if outer then
            val leftParts = eval(left, query)
            val rightParts = eval(right, query)
            (leftParts, rightParts)
          else
            val buildParts = eval(right, query)
            val slices = buildParts.iterator.flatMap(_.data.iterator).toVector
            val buildFields = slices.headOption.map(_.fields)
            val built = buildFields.flatMap(fields =>
              fields.lift(rightKey).flatMap { field =>
                RuntimeFilter.build(slices.map(_.batch), rightKey, field.kind)
              },
            )
            val probeScan = JoinRuntimePushdown.probeScanInfo(left, leftKey)
            probeScan.foreach { (parts, field) =>
              built.foreach { found =>
                val _ = TableScanRun.installRuntimeFilter(parts, found, field.name)
              }
            }
            val leftParts = eval(left, query)
            val probeKind =
              probeScan
                .map(_._2.kind)
                .orElse(buildFields.flatMap(_.lift(rightKey)).map(_.kind))
            val filtered =
              (built, probeKind) match
                case (Some(found), Some(kind)) =>
                  JoinRuntimePushdown.filterProbeParts(leftParts, leftKey, kind, found)
                case _ => leftParts
            (filtered, buildParts)
        query.memory.withReservation(liveBytes(probeParts) + liveBytes(buildParts)) {
          ColumnJoin.run(
            probeParts,
            buildParts,
            leftKey,
            rightKey,
            broadcast,
            outer,
            query,
            keep,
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

  private def streamOf(parts: Seq[Partition[?]]): Option[StreamedPartitions] = parts match
    case stream: StreamedPartitions => Some(stream)
    case _ => None

  private def simpleStreamPieces(pieces: Vector[Piece]): Boolean =
    pieces.forall {
      case _: Piece.Narrow | _: Piece.Limit => true
      case _ => false
    }

  private val boundedInputRows = new AtomicLong(0L)

  /**
   * Input rows [[evalBoundedColumns]] fed to the narrow pipeline since the last reset. A sort,
   * aggregate, distinct, join, or window does not increment it.
   */
  private[execution] def boundedInputRowsForTest: Long = boundedInputRows.get

  private[execution] def resetBoundedInputRowsForTest(): Unit =
    val _ = boundedInputRows.set(0L)

  /**
   * `take` over an in-memory column scan. The scan stops after `n` surviving rows. A tree that
   * sorts, aggregates, or joins stays on the full collect.
   */
  private def boundedTake(op: PhysicalOp, n: Int, query: QueryContext): Option[Seq[Row]] =
    compiled(op).flatMap { tree =>
      val limited = tree match
        case Tree.Scan(scan) if boundedColumns(scan.partitions, Vector(Piece.Limit(n, 0))) =>
          Some((scan.partitions, Vector(Piece.Limit(n, 0))))
        case Tree.Chain(Tree.Scan(scan), pieces)
            if boundedColumns(scan.partitions, pieces :+ Piece.Limit(n, 0)) =>
          Some((scan.partitions, pieces :+ Piece.Limit(n, 0)))
        case _ => None
      limited.map { (parts, pieces) =>
        scoped(query) {
          evalBoundedColumns(parts, pieces, query).iterator.flatMap { part =>
            WideColumnExchange
              .slicesOf(part)
              .flatMap(slice => rowsOf((slice.fields, slice.batch)))
          }.toSeq
        }
      }
    }

  /** An in-memory column scan whose pieces cannot drop, add, or reorder rows except by limit. */
  private def boundedColumns(parts: Seq[Partition[?]], pieces: Vector[Piece]): Boolean =
    // A streamed scan is one-shot. `forall` would consume it, so this path never touches one.
    !parts.isInstanceOf[StreamedPartitions] &&
      parts.nonEmpty &&
      parts.forall(_.data.isInstanceOf[WideColumns]) &&
      simpleStreamPieces(pieces) &&
      pieces.exists(_.isInstanceOf[Piece.Limit])

  /**
   * Reads an in-memory column scan in order and stops once `skip + count` surviving rows are in
   * hand. A filter counts survivors. A project or compute keeps every row, so only the prefix is
   * read. Sort, aggregate, distinct, join, and window are not this path.
   */
  private def evalBoundedColumns(
      parts: Seq[Partition[?]],
      pieces: Vector[Piece],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val limitAt = pieces.indexWhere(_.isInstanceOf[Piece.Limit])
    val limitPiece =
      pieces.lift(limitAt).getOrElse(throw new IllegalStateException("expected a limit piece"))
    val (limitCount, limitSkip) = limitPiece match
      case Piece.Limit(count, skip) => (count, skip)
      case _ => throw new IllegalStateException("expected a limit piece")
    val before = pieces.take(limitAt).flatMap {
      case Piece.Narrow(steps) => steps
      case _ => Vector.empty[Step]
    }
    val after = pieces.drop(limitAt + 1)
    val cap = limitSkip.toLong + limitCount.toLong
    val got = new AtomicLong(0L)
    val acc = new java.util.ArrayList[Partition[WideColumnExchange.ColumnSlice]]()
    val drops = before.exists {
      case Step.Filter(_, _) => true
      case Step.Project(_) | Step.Compute(_, _) => false
    }
    val pending = parts.iterator
    while got.get() < cap && pending.hasNext do
      val slices = WideColumnExchange.slicesOf(pending.next()).iterator
      while got.get() < cap && slices.hasNext do
        pullBounded(slices.next(), before, drops, cap, got, acc)
    val collected = (0 until acc.size).map(index => acc.get(index)).toVector
    val bounded = limitSlices(
      if collected.isEmpty then Seq(Partition(Seq(emptyBounded(parts, before))))
      else collected,
      limitCount,
      limitSkip,
    )
    applySimplePieces(Vector(bounded), after, query)

  private def pullBounded(
      slice: WideColumnExchange.ColumnSlice,
      steps: Vector[Step],
      drops: Boolean,
      cap: Long,
      got: AtomicLong,
      acc: java.util.ArrayList[Partition[WideColumnExchange.ColumnSlice]],
  ): Unit =
    val spans =
      if drops then
        Range(0, slice.batch.length, NarrowPipeline.ChunkRows).iterator.map { from =>
          (from, math.min(slice.batch.length, from + NarrowPipeline.ChunkRows))
        }
      else
        val need = cap - got.get()
        val until =
          if need <= 0L then 0
          else math.min(slice.batch.length.toLong, need).toInt
        Iterator.single((0, until))
    while got.get() < cap && spans.hasNext do
      CancellationToken.checkCurrent()
      val (from, until) = spans.next()
      if until > from then
        val (fields, batch) = NarrowPipeline.run(slice.fields, slice.batch, steps, from, until)
        val _ = boundedInputRows.addAndGet((until - from).toLong)
        if batch.length > 0 then
          val _ = acc.add(Partition(Seq(WideColumnExchange.ColumnSlice(fields, batch))))
        val _ = got.addAndGet(batch.length.toLong)

  private def emptyBounded(
      parts: Seq[Partition[?]],
      steps: Vector[Step],
  ): WideColumnExchange.ColumnSlice =
    val schema = parts.headOption
      .map(part => WideColumnExchange.slicesOf(part).headOption.map(_.fields))
      .flatten
      .getOrElse(Vector.empty[ColumnField])
    val (fields, batch) =
      NarrowPipeline.run(schema, ColumnSlices.empty(schema), steps, 0, 0)
    WideColumnExchange.ColumnSlice(fields, batch)

  private def sliceOf(part: Partition[?]): WideColumnExchange.ColumnSlice =
    part.data match
      case columns: WideColumns =>
        WideColumnExchange.ColumnSlice(columns.fields, WideBatch.encode(columns))
      case _ => throw new IllegalStateException("a streamed scan batch must be wide columns")

  private def emptySlice(schema: Vector[ColumnField]): WideColumnExchange.ColumnSlice =
    WideColumnExchange.ColumnSlice(schema, ColumnSlices.empty(schema))

  private def applyNarrowPieces(
      slice: WideColumnExchange.ColumnSlice,
      pieces: Vector[Piece],
  ): WideColumnExchange.ColumnSlice =
    pieces.foldLeft(slice) { (current, piece) =>
      piece match
        case Piece.Narrow(steps) =>
          val (fields, batch) =
            NarrowPipeline.run(current.fields, current.batch, steps, 0, current.batch.length)
          WideColumnExchange.ColumnSlice(fields, batch)
        case _ => current
    }

  private def applySimplePieces(
      parts: Seq[Partition[WideColumnExchange.ColumnSlice]],
      pieces: Vector[Piece],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    pieces.foldLeft(parts) { (current, piece) =>
      piece match
        case Piece.Narrow(steps) =>
          query.memory.withReservation(liveBytes(current)) {
            narrowSlices(current, steps, query)
          }
        case Piece.Limit(count, skip) =>
          query.memory.withReservation(liveBytes(current)) {
            Seq(limitSlices(current, count, skip))
          }
        case _ => current
    }

  private def evalStreamingChain(
      stream: StreamedPartitions,
      pieces: Vector[Piece],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val limitAt = pieces.indexWhere(_.isInstanceOf[Piece.Limit])
    if limitAt < 0 then
      val parts = stream.iterator
        .map(part => Partition(Seq(applyNarrowPieces(sliceOf(part), pieces))))
        .toVector
      if parts.isEmpty then
        Seq(Partition(Seq(applyNarrowPieces(emptySlice(stream.schema), pieces))))
      else parts
    else
      val limitPiece =
        pieces.lift(limitAt).getOrElse(throw new IllegalStateException("expected a limit piece"))
      val (limitCount, limitSkip) = limitPiece match
        case Piece.Limit(count, skip) => (count, skip)
        case _ => throw new IllegalStateException("expected a limit piece")
      val before = pieces.take(limitAt)
      val after = pieces.drop(limitAt + 1)
      val cap = limitSkip.toLong + limitCount.toLong
      val pulled = new AtomicLong(0L)
      val acc = new java.util.ArrayList[Partition[WideColumnExchange.ColumnSlice]]()
      val it = stream.iterator
      while pulled.get() < cap && it.hasNext do
        val slice = applyNarrowPieces(sliceOf(it.next()), before)
        val _ = acc.add(Partition(Seq(slice)))
        val _ = pulled.addAndGet(slice.batch.length.toLong)
      stream.close()
      val collected = (0 until acc.size).map(index => acc.get(index)).toVector
      val bounded = limitSlices(
        if collected.isEmpty then
          Seq(Partition(Seq(applyNarrowPieces(emptySlice(stream.schema), before))))
        else collected,
        limitCount,
        limitSkip,
      )
      applySimplePieces(Vector(bounded), after, query)

  private def liveBytes(parts: Seq[Partition[?]]): Long =
    parts.iterator
      .flatMap(WideColumnExchange.slicesOf)
      .map(slice => WideOrderSpill.retainedBytes(slice.batch.length, slice.fields.size))
      .foldLeft(0L)(_ + _)

  /**
   * One task of a narrow stage: rows `[from, until)` of a scan table, or every slice of `part`
   * when `until` is negative. The task encodes its own input, so encoding stays parallel.
   */
  private final case class Rows(part: Partition[?], from: Int, until: Int)

  /** A narrow stage splits a scan table into pieces of at least this many rows. */
  /** The span floor of [[inPieces]]' piece policy; the pair fold cuts its stripes by it too. */
  private[execution] val PieceRows = 1 << 17

  /**
   * Runs `steps` as row-range tasks on the one scheduler. Each input partition's pieces come back
   * as that partition's slices, in row order, so the partition count does not change.
   */
  private def narrowSlices(
      inputs: Seq[Partition[?]],
      steps: Vector[Step],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val parts = inPieces(inputs, query) { (slice, from, until) =>
      val (fields, batch) = NarrowPipeline.run(slice.fields, slice.batch, steps, from, until)
      WideColumnExchange.ColumnSlice(fields, batch)
    }.map(Partition(_))
    if parts.nonEmpty then parts
    else
      inputs match
        case stream: StreamedPartitions =>
          val (fields, batch) =
            NarrowPipeline.run(stream.schema, ColumnSlices.empty(stream.schema), steps, 0, 0)
          Vector(Partition(Seq(WideColumnExchange.ColumnSlice(fields, batch))))
        case _ => parts

  /**
   * Applies `f` to row ranges of every input slice as tasks on the one scheduler. A scan table
   * splits so that the stage has about one piece per worker; other partitions are one task each.
   * Results come back grouped by input partition, in row order.
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Any"))
  private[execution] def inPieces[B](inputs: Seq[Partition[?]], query: QueryContext)(
      f: (WideColumnExchange.ColumnSlice, Int, Int) => B,
  ): Seq[Vector[B]] =
    inputs match
      case stream: StreamedPartitions =>
        stream.iterator.map { part =>
          WideColumnExchange.slicesOf(part).map(slice => f(slice, 0, slice.batch.length)).toVector
        }.toVector
      case _ =>
        inPiecesBatch(inputs, query)(f)

  private def inPiecesBatch[B](inputs: Seq[Partition[?]], query: QueryContext)(
      f: (WideColumnExchange.ColumnSlice, Int, Int) => B,
  ): Seq[Vector[B]] =
    val rows = inputs.iterator
      .map(_.data match
        case table: WideColumns => table.length.toLong
        case _ => 0L)
      .sum
    val span = math.max(PieceRows.toLong, rows / math.max(query.conf.threadPoolSize, 1) + 1)
    def whole(part: Partition[?]) =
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
  private def onScheduler[B](tasks: Seq[Partition[?]], query: QueryContext)(
      g: Partition[?] => Seq[B],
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
      parts: Seq[Partition[?]],
      count: Int,
      skip: Int,
  ): Partition[WideColumnExchange.ColumnSlice] =
    val slices = parts.iterator.flatMap(WideColumnExchange.slicesOf).toVector
    val fields = slices.headOption.map(_.fields).getOrElse(Vector.empty[ColumnField])
    val batch =
      if slices.isEmpty then new ColumnBatch(IndexedSeq.empty, IndexedSeq.empty, 0)
      else WideOrder.limit(slices.map(_.batch), count, skip)
    Partition(Seq(WideColumnExchange.ColumnSlice(fields, batch)))

  private def rowsOf(table: (Vector[ColumnField], ColumnBatch)): Vector[Row] =
    val (fields, batch) = table
    if fields.isEmpty || batch.length == 0 then Vector.empty
    else WideBatch.decode(batch, fields)
