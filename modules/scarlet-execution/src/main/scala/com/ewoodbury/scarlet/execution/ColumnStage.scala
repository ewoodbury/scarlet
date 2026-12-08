package com.ewoodbury.scarlet.execution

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
private[execution] object ColumnStage:

  export NarrowPipeline.Step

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
        countIntJoin(tree, query)
          .orElse(countIntDistinct(tree, query))
          .orElse(countNarrow(tree, query))
      }
      .getOrElse {
        stagedTables(op, query).foldLeft(0L)((total, slice) => total + slice.batch.length.toLong)
      }

  /** Sum of long column `ordinal` of narrow steps over a scan, by [[NarrowPipeline.sum]]. */
  def sumLong(op: PhysicalOp, ordinal: Int, query: QueryContext): Option[Long] =
    compiled(op).flatMap { tree =>
      overNarrow(tree, query)((fields, batch, steps, from, until) =>
        NarrowPipeline.sum(fields, batch, steps, ordinal, from, until),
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
   * Row count of an int inner join without writing the match columns.
   *
   * A project above the join does not change the count. A filter or compute above it is replayed
   * on the left input when every ordinal is a left column or a value computed from one. A divide
   * is replayed only when its divisor is a non-zero literal, so a zero column is still evaluated
   * only on rows the join keeps. That is the same multiset for an inner join. Any other tree,
   * including an outer join, is counted from the staged batches.
   */
  private def countIntJoin(tree: Tree, query: QueryContext): Option[Long] = tree match
    case Tree.Join(left, right, leftKey, rightKey, _, false) =>
      countKeys(left, right, leftKey, rightKey, Vector.empty, query)
    case Tree.Chain(Tree.Join(left, right, leftKey, rightKey, _, false), pieces) =>
      joinSteps(pieces).flatMap { steps =>
        countKeys(left, right, leftKey, rightKey, steps, query)
      }
    case Tree.Chain(input, pieces) if keepsRows(pieces) =>
      countIntJoin(input, query)
    case _ => None

  /**
   * Distinct count of one int column.
   *
   * [[DistinctKernel.ints]] keeps one null and collapses repeats, which is the same cardinality as
   * [[WideUnique]] on that column. A wider row stays on the staged batches. A project or sort
   * above the distinct does not change the count.
   */
  private def countIntDistinct(tree: Tree, query: QueryContext): Option[Long] = tree match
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

  private def countKeys(
      left: Tree,
      right: Tree,
      leftKey: Int,
      rightKey: Int,
      steps: Vector[Step],
      query: QueryContext,
  ): Option[Long] =
    val leftParts = eval(left, query)
    val rightParts = eval(right, query)
    val leftFields = ColumnSlices.fieldsOption(leftParts)
    val rightFields = ColumnSlices.fieldsOption(rightParts)
    (leftFields, rightFields) match
      case (Some(leftSchema), Some(rightSchema))
          if intKey(leftSchema, leftKey) && intKey(rightSchema, rightKey) &&
            rightSchema.nonEmpty =>
        val outputWidth = leftSchema.size + rightSchema.size - 1
        // A left compute runs on every left row here, and only on matches in the staged join.
        // Divide by zero and divide overflow throw. Those counts use the staged batches.
        val replayed =
          try replayLeft(ColumnSlices.batches(leftParts), leftSchema, outputWidth, steps)
          catch case _: IllegalArgumentException | _: ArithmeticException => None
        replayed.map { leftBatches =>
          val rightBatches = ColumnSlices.batches(rightParts)
          if leftBatches.forall(_.length == 0) || rightBatches.forall(_.length == 0) then 0L
          else
            JoinKeyCount.multiply(
              keyCounts(rightBatches, rightKey, query),
              keyCounts(leftBatches, leftKey, query),
            )
        }
      case (None, None) => Some(0L)
      case _ => None

  /**
   * Per-key row counts of int column `key`, one table per batch as tasks on the one scheduler,
   * then merged. A null key is not counted, as in an inner join. The count of an inner join is the
   * sum over keys of the two sides' products, so no side is exchanged.
   */
  private def keyCounts(
      batches: Seq[ColumnBatch],
      key: Int,
      query: QueryContext,
  ): JoinKeyCount.Table =
    val live = batches.filter(_.length > 0)
    // A small side is one table on this thread: tasks and the merge would cost more.
    if live.iterator.map(_.length.toLong).sum <= PieceRows then
      JoinKeyCount.ofPresent(live.map(keyColumn(_, key)))
    else
      val tasks = live.map(batch => Partition(Seq(batch)))
      val tables = onScheduler(tasks, query) { task =>
        task.data.iterator.collect { case batch: ColumnBatch =>
          JoinKeyCount.ofPresent(Seq(keyColumn(batch, key)))
        }.toSeq
      }
      JoinKeyCount.merge(tables.flatMap(_.data).toVector)

  private def keyColumn(batch: ColumnBatch, key: Int): Int32Column =
    batch.columns.lift(key) match
      case Some(column: Int32Column) => column
      case _ => throw new IllegalArgumentException(s"join key $key is not an int column")

  private def intKey(fields: Vector[ColumnField], ordinal: Int): Boolean =
    fields.lift(ordinal).exists { field =>
      field.kind match
        case ColumnKind.Int32 => true
        case _ => false
    }

  /**
   * Replays join-output filters and computes on the left batches.
   *
   * Appended columns land at the end of the left batch. A project ends the walk. A later filter,
   * or a column from the right side, returns [[None]].
   */
  private def replayLeft(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      outputWidth: Int,
      steps: Vector[Step],
  ): Option[Seq[ColumnBatch]] =
    val start = (batches, fields, 0, false, Set.empty[Int])
    steps
      .foldLeft(Option(start)) { (acc, step) =>
        acc.flatMap { (current, localFields, appended, projected, literals) =>
          step match
            case Step.Project(_) =>
              Some((current, localFields, appended, true, literals))
            case _ if projected => None
            case Step.Filter(ordinal, compare) =>
              localOrdinal(ordinal, fields.size, outputWidth, appended).map { at =>
                (
                  current.map(batch => WideBatch.filter(batch, at, compare)),
                  localFields,
                  appended,
                  false,
                  literals,
                )
              }
            case Step.Compute(expr, name) =>
              moved(expr, fields.size, outputWidth, appended, literals).flatMap { local =>
                ColumnExpr.resultKind(local, localFields).map { kind =>
                  val next = current.map { batch =>
                    WideExpr.append(batch, localFields, local, name)._2
                  }
                  val at = fields.size + appended
                  val safe = if nonZeroLiteral(expr) then literals + at else literals
                  (
                    next,
                    localFields :+ ColumnField(name, kind),
                    appended + 1,
                    false,
                    safe,
                  )
                }
              }
        }
      }
      .map { (current, _, _, _, _) => current }

  private def localOrdinal(
      ordinal: Int,
      leftWidth: Int,
      outputWidth: Int,
      appended: Int,
  ): Option[Int] =
    if ordinal >= 0 && ordinal < leftWidth then Some(ordinal)
    else if ordinal >= outputWidth && ordinal < outputWidth + appended then
      Some(leftWidth + (ordinal - outputWidth))
    else None

  private def moved(
      expr: ColumnExpr,
      leftWidth: Int,
      outputWidth: Int,
      appended: Int,
      literals: Set[Int],
  ): Option[ColumnExpr] =
    def at(ordinal: Int): Option[Int] = localOrdinal(ordinal, leftWidth, outputWidth, appended)
    expr match
      case ColumnExpr.Add(left, right) =>
        for { one <- at(left); other <- at(right) } yield ColumnExpr.Add(one, other)
      case ColumnExpr.Sub(left, right) =>
        for { one <- at(left); other <- at(right) } yield ColumnExpr.Sub(one, other)
      case ColumnExpr.Mul(left, right) =>
        for { one <- at(left); other <- at(right) } yield ColumnExpr.Mul(one, other)
      case ColumnExpr.Div(left, right) =>
        for {
          one <- at(left)
          other <- at(right)
          if literals.contains(other)
        } yield ColumnExpr.Div(one, other)
      case ColumnExpr.Compare(op, left, right) =>
        for { one <- at(left); other <- at(right) } yield ColumnExpr.Compare(op, one, other)
      case ColumnExpr.And(left, right) =>
        for { one <- at(left); other <- at(right) } yield ColumnExpr.And(one, other)
      case ColumnExpr.Or(left, right) =>
        for { one <- at(left); other <- at(right) } yield ColumnExpr.Or(one, other)
      case ColumnExpr.Not(input) => at(input).map(ColumnExpr.Not.apply)
      case lit: ColumnExpr.Lit => Some(lit)
      case _ => None

  /** A constant divisor that cannot be zero. A column divisor stays on the staged count. */
  private def nonZeroLiteral(expr: ColumnExpr): Boolean = expr match
    case ColumnExpr.Lit(ColumnLiteral.Int32(value)) => value != 0
    case ColumnExpr.Lit(ColumnLiteral.Int64(value)) => value != 0L
    case ColumnExpr.Lit(ColumnLiteral.Float64(value)) => value != 0.0
    case _ => false

  private def stagedTables(
      op: PhysicalOp,
      query: QueryContext,
  ): Seq[WideColumnExchange.ColumnSlice] =
    val tree = compiled(op).getOrElse(refuse(op))
    scoped(query) {
      eval(tree, query).iterator.flatMap(WideColumnExchange.slicesOf).toVector
    }

  private def refuse(op: PhysicalOp): Nothing =
    throw new IllegalStateException(s"column stage does not accept ${op.shape}")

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
    case PhysicalOp.WideHashJoin(left, right, leftKey, rightKey) =>
      joinTree(left, right, leftKey, rightKey, broadcast = false, outer = false)
    case PhysicalOp.WideBroadcastJoin(left, right, leftKey, rightKey) =>
      joinTree(left, right, leftKey, rightKey, broadcast = true, outer = false)
    case PhysicalOp.WideHashLeftJoin(left, right, leftKey, rightKey) =>
      joinTree(left, right, leftKey, rightKey, broadcast = false, outer = true)
    case PhysicalOp.WideBroadcastLeftJoin(left, right, leftKey, rightKey) =>
      joinTree(left, right, leftKey, rightKey, broadcast = true, outer = true)
    case PhysicalOp.Union(left, right) =>
      compiled(left).flatMap(l => compiled(right).map(r => Tree.Union(l, r)))
    case PhysicalOp.WideDistinct(child) =>
      compiled(child).map(tree => Tree.Distinct(tree))
    case PhysicalOp.WideIntersect(left, right, all) =>
      compiled(left).flatMap(l => compiled(right).map(r => Tree.Intersect(l, r, all)))
    case PhysicalOp.WideExcept(left, right, all) =>
      compiled(left).flatMap(l => compiled(right).map(r => Tree.Except(l, r, all)))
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
        val folded = (input, pieces.take(2)) match
          case (
                Tree.Scan(scan),
                Vector(Piece.Narrow(steps), Piece.Group(k, m, None, None, None)),
              ) =>
            foldGroup(scan, steps, k, m, query)
          case _ => None
        val fusedTop = (input, topped(pieces)) match
          case (Tree.Scan(scan), Piece.Narrow(steps) +: Piece.Top(keys, count) +: after)
              if count <= FusedTopRows =>
            // A project right above the limit that keeps every sort key runs before the top.
            val (narrow, moved, tail) = after match
              case (limit: Piece.Limit) +: Piece.Narrow(
                    Vector(project @ Step.Project(spec)),
                  ) +: rest if keys.forall(key => spec.exists(_._1 == key.ordinal)) =>
                val local =
                  keys.map(key => key.copy(ordinal = spec.indexWhere(_._1 == key.ordinal)))
                (steps :+ project, local, limit +: rest)
              case _ => (steps, keys, after)
            Option.when(inPlaceKeys(scan, narrow, moved))(
              (
                Piece.Top(moved, count) +: tail,
                topNarrowed(scan.partitions, narrow, moved, count, query),
              ),
            )
          case _ => None
        val (rest, started) = (input, pieces.headOption) match
          case _ if folded.isDefined => (pieces.drop(2), folded.getOrElse(Seq.empty))
          case _ if fusedTop.isDefined => fusedTop.getOrElse((Vector.empty, Seq.empty))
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
  /**
   * Largest top kept per piece by [[topNarrowed]]; a larger one runs the narrow steps as usual.
   */
  private val FusedTopRows = 1 << 16

  /**
   * The narrow run on a scan under a top whose keys are all int or long ([[inPlaceKeys]]); text
   * and other keys keep the staged path. A piece whose steps run as one pass over batch columns
   * offers its survivors' row ids to a bounded heap and copies out only its winners. Any other
   * piece runs its steps as usual. The top above still cuts every piece, so the winners are the
   * same either way.
   */
  /** Every sort key is an int or long column after the scan's narrow `steps`. */
  private def inPlaceKeys(scan: PhysicalOp.Scan, steps: Vector[Step], keys: Vector[SortKey]) =
    scanFields(scan).exists { fields =>
      val (out, _) = NarrowPipeline.run(fields, emptyOf(fields), steps, 0, 0)
      keys.forall(key =>
        out
          .lift(key.ordinal)
          .exists(_.kind match
            case ColumnKind.Int32 | ColumnKind.Int64 => true
            case _ => false),
      )
    }

  private def topNarrowed(
      inputs: Seq[Partition[_]],
      steps: Vector[Step],
      keys: Vector[SortKey],
      count: Int,
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    inPieces(inputs, query) { (slice, from, until) =>
      NarrowPipeline.select(
        slice.fields,
        slice.batch,
        steps,
        from,
        until,
        WideOrder.direct(_, keys),
      ) match
        case Some((fields, batch, rows, n)) =>
          WideColumnExchange.ColumnSlice(fields, WideOrder.topRows(batch, rows, n, keys, count))
        case None =>
          val (fields, batch) = NarrowPipeline.run(slice.fields, slice.batch, steps, from, until)
          WideColumnExchange.ColumnSlice(fields, batch)
    }.map(Partition(_))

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
