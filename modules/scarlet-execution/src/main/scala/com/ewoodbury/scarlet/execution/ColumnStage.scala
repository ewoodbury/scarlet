package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{ColumnBatch, WideBatch, WideExpr, WideOrder}
import com.ewoodbury.scarlet.core.*

/**
 * Runs a scan, filter, project, compute, limit, group, join, sort, union, and distinct as stages
 * of column batches.
 *
 * Narrow steps between limits run on each partition's batch. A limit is the next stage:
 * [[WideOrder.limit]] gathers the already-local batches in memory to one partition, matching
 * [[WideRun]], without a [[com.ewoodbury.scarlet.runtime.api.ShuffleService]] write. The next
 * narrow step sees that partition. A group uses the same [[WideRun]] group kernels and
 * [[com.ewoodbury.scarlet.columnar.HashExchange]] bucket rule, in memory. A keyed group emits one
 * partition per shuffle bucket. A global group stays one partition. Neither group writes through
 * the shuffle. A hash join uses the same [[WideJoin]] kernels and bucket rule as [[WideRun]], in
 * memory, and emits one partition per shuffle bucket. A broadcast join probes the already-local
 * build and gathers to one partition. Neither join writes through the shuffle. A sort uses the
 * [[WideRun]] sort kernels on the staged batches and emits one partition, matching [[WideRun]],
 * without a range shuffle. Rows are decoded only at the action boundary. Order and partition
 * counts match [[WideRun]]. The default planner calls this only when
 * [[com.ewoodbury.scarlet.core.ScarletConf.columnStage]] is on (the default).
 */
private[execution] object ColumnStage:

  enum Step:
    case Filter(column: Int, compare: ColumnCompare)
    case Project(spec: Vector[(Int, String)])
    case Compute(expr: ColumnExpr, name: String)

  /**
   * The stage path when [[ScarletConf.columnStage]] is on and this tree is narrow, a group, a
   * join, a sort, a union, or a distinct. Otherwise the [[WideRun]] test oracle, which remains the
   * path when the flag is off.
   */
  def orWide(op: PhysicalOp, query: QueryContext): Seq[Partition[WideRow]] =
    val staged = if query.conf.columnStage then run(op, query) else None
    staged.getOrElse(WideRun.partitions(op, query))

  def take(op: PhysicalOp, n: Int, query: QueryContext): Option[Seq[WideRow]] =
    Some(orWide(op, query).iterator.flatMap(_.data.iterator).take(n).toSeq)

  def batches(op: PhysicalOp, query: QueryContext): Seq[ColumnBatch] =
    stagedTables(op, query).map(_.map(_.batch)).getOrElse(WideRun.batches(op, query))

  def rowCount(op: PhysicalOp, query: QueryContext): Long =
    stagedTables(op, query)
      .map(_.foldLeft(0L)((total, slice) => total + slice.batch.length.toLong))
      .getOrElse(WideRun.rowCount(op, query))

  private def stagedTables(
      op: PhysicalOp,
      query: QueryContext,
  ): Option[Seq[WideColumnExchange.ColumnSlice]] =
    if query.conf.columnStage then
      compiled(op).map { tree =>
        scoped(query) {
          eval(tree, query).iterator.flatMap(WideColumnExchange.slicesOf).toVector
        }
      }
    else None

  private enum Piece:
    case Narrow(steps: Vector[Step])
    case Limit(count: Int, skip: Int)
    case Group(
        key: Int,
        measure: Int,
        key2: Option[Int],
        distinct: Option[Int],
        textMin: Option[Int],
        sum2: Option[Int],
    )
    case GroupList(keys: Vector[Int], measures: Vector[Measure])
    case Sort(
        column: Int,
        descending: Boolean,
        second: Option[Int],
        secondDescending: Boolean,
    )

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
    case Intersect(left: Tree, right: Tree)
    case Except(left: Tree, right: Tree)
    case Window(
        input: Tree,
        partitions: Vector[Int],
        keys: Vector[SortKey],
        calls: Vector[WindowCall],
    )

  def run(op: PhysicalOp, query: QueryContext): Option[Seq[Partition[WideRow]]] =
    compiled(op).map { tree =>
      scoped(query) {
        val finished = eval(tree, query)
        finished.map(part => Partition(rowsOf(encode(part))))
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
    case PhysicalOp.WideProject(child, spec) =>
      compiled(child).map(tree => addStep(tree, Step.Project(spec)))
    case PhysicalOp.WideCompute(child, expr, name) =>
      compiled(child).map(tree => addStep(tree, Step.Compute(expr, name)))
    case PhysicalOp.WideGroup(child, key, measure, key2, distinct, textMin, sum2) =>
      compiled(child).map(tree =>
        chain(tree, Piece.Group(key, measure, key2, distinct, textMin, sum2)),
      )
    case PhysicalOp.WideGroupList(child, keys, measures) =>
      compiled(child).map(tree => chain(tree, Piece.GroupList(keys, measures)))
    case PhysicalOp.WideSort(child, ordinal, descending, second, secondDescending) =>
      compiled(child).map(tree =>
        chain(tree, Piece.Sort(ordinal, descending, second, secondDescending)),
      )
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
    case PhysicalOp.WideIntersect(left, right) =>
      compiled(left).flatMap(l => compiled(right).map(r => Tree.Intersect(l, r)))
    case PhysicalOp.WideExcept(left, right) =>
      compiled(left).flatMap(l => compiled(right).map(r => Tree.Except(l, r)))
    case PhysicalOp.WideWindow(child, partitions, keys, calls) =>
      compiled(child).map(tree => Tree.Window(tree, partitions, keys, calls))
    // Not the default plan. Do not fall through a later catch-all change.
    case PhysicalOp.Columns(_) => None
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

  private def chain(tree: Tree, piece: Piece): Tree = tree match
    case Tree.Chain(input, pieces) => Tree.Chain(input, pieces :+ piece)
    case other => Tree.Chain(other, Vector(piece))

  private def addStep(tree: Tree, step: Step): Tree = tree match
    case Tree.Chain(input, pieces) => Tree.Chain(input, fuse(pieces, step))
    case other => Tree.Chain(other, Vector(Piece.Narrow(Vector(step))))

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
        val (rest, started) = (input, pieces.headOption) match
          case (Tree.Scan(scan), Some(Piece.Narrow(steps))) =>
            (pieces.drop(1), narrowSlices(scan.partitions, steps, query))
          case (Tree.Scan(scan), _) =>
            (pieces, narrowSlices(scan.partitions, Vector.empty, query))
          case (other, _) =>
            (pieces, eval(other, query))
        rest.foldLeft(started) { (parts, piece) =>
          piece match
            case Piece.Narrow(steps) =>
              query.memory.withReservation(liveBytes(parts)) {
                narrowSlices(parts, steps, query)
              }
            case Piece.Limit(count, skip) =>
              query.memory.withReservation(liveBytes(parts)) {
                Seq(limitSlices(parts, count, skip))
              }
            // Group and sort already reserve their working set in WideRunSpill.
            case Piece.Group(key, measure, key2, distinct, textMin, sum2) =>
              ColumnGroup.classic(parts, key, measure, key2, distinct, textMin, sum2, query)
            case Piece.GroupList(keys, measures) =>
              ColumnGroup.list(parts, keys, measures, query)
            case Piece.Sort(column, descending, second, secondDescending) =>
              ColumnSort.run(parts, column, descending, second, secondDescending, query)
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
          ColumnDistinct.run(parts, query)
        }
      case Tree.Intersect(left, right) =>
        val leftParts = eval(left, query)
        val rightParts = eval(right, query)
        query.memory.withReservation(liveBytes(leftParts) + liveBytes(rightParts)) {
          ColumnSetOp.intersect(leftParts, rightParts, query)
        }
      case Tree.Except(left, right) =>
        val leftParts = eval(left, query)
        val rightParts = eval(right, query)
        query.memory.withReservation(liveBytes(leftParts) + liveBytes(rightParts)) {
          ColumnSetOp.except(leftParts, rightParts, query)
        }
      case Tree.Window(input, partitions, keys, calls) =>
        val parts = eval(input, query)
        query.memory.withReservation(liveBytes(parts)) {
          ColumnWindow.rank(parts, partitions, keys, calls, query)
        }

  private def liveBytes(parts: Seq[Partition[_]]): Long =
    parts.iterator
      .flatMap(WideColumnExchange.slicesOf)
      .map(slice => WideOrderSpill.retainedBytes(slice.batch.length, slice.fields.size))
      .foldLeft(0L)(_ + _)

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def narrowSlices(
      inputs: Seq[Partition[_]],
      steps: Vector[Step],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val stage =
      Stage.SingleOpStage[Any, WideColumnExchange.ColumnSlice] { part =>
        val (fields, batch) = applySteps(part, steps)
        Partition(Seq(WideColumnExchange.ColumnSlice(fields, batch)))
      }
    val info = StageBuilder.StageInfo(
      StageId(0),
      stage,
      Seq(StageBuilder.SourceInput(inputs)),
      isShuffleStage = false,
      wideOp = None,
      outputPartitioning = None,
    )
    val executor = new StageExecutor(query, new JoinExecutor(query))
    // Named erasure boundary: the stage above returns column-batch partitions.
    executor.executeStage(info, inputs, Map.empty).map { part =>
      part.asInstanceOf[Partition[WideColumnExchange.ColumnSlice]]
    }

  private def applySteps(
      part: Partition[_],
      steps: Vector[Step],
  ): (Vector[ColumnField], ColumnBatch) =
    val encoded = encode(part)
    steps.foldLeft(encoded) { (table, step) =>
      val (fields, batch) = table
      step match
        case Step.Filter(column, compare) =>
          (fields, WideBatch.filter(batch, column, compare))
        case Step.Project(spec) =>
          val projected = spec.map { (ordinal, name) =>
            fields
              .lift(ordinal)
              .getOrElse(
                throw new IllegalArgumentException(
                  s"project column $ordinal outside width ${fields.size}",
                ),
              )
              .copy(name = name)
          }
          (projected, WideBatch.project(batch, spec.map((ordinal, _) => ordinal)))
        case Step.Compute(expr, name) =>
          WideExpr.append(batch, fields, expr, name)
    }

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

  private def encode(part: Partition[_]): (Vector[ColumnField], ColumnBatch) =
    WideColumnExchange.slicesOf(part) match
      case Seq(slice) => (slice.fields, slice.batch)
      case Seq() =>
        (Vector.empty[ColumnField], new ColumnBatch(IndexedSeq.empty, IndexedSeq.empty, 0))
      case other =>
        throw new IllegalStateException(s"expected one column slice, found ${other.size}")

  private def rowsOf(table: (Vector[ColumnField], ColumnBatch)): Vector[WideRow] =
    val (fields, batch) = table
    if fields.isEmpty || batch.length == 0 then Vector.empty
    else WideBatch.decode(batch, fields)
