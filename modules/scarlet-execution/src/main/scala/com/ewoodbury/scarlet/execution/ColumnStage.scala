package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{ColumnBatch, WideBatch, WideExpr, WideOrder}
import com.ewoodbury.scarlet.core.*

/**
 * Runs a scan, filter, project, compute, limit, and group as stages of column batches.
 *
 * Narrow steps between limits run on each partition's batch. A limit is the next stage: the narrow
 * batches are written through the job-scoped [[com.ewoodbury.scarlet.runtime.api.ShuffleService]]
 * as column batches, read back without decoding to [[WideRow]], then [[WideOrder.limit]] gathers
 * to one partition. The next narrow step sees that partition. A group hash-partitions those
 * batches through the same shuffle, then folds each bucket with the [[WideRun]] group kernels. A
 * keyed group emits one partition per shuffle bucket. A global group stays one partition. Rows are
 * decoded only at the action boundary. Order and partition counts match [[WideRun]]. Join and sort
 * stay on [[WideRun]]. The default planner calls this only when
 * [[com.ewoodbury.scarlet.core.ScarletConf.columnStage]] is on.
 */
private[execution] object ColumnStage:

  enum Step:
    case Filter(column: Int, compare: ColumnCompare)
    case Project(spec: Vector[(Int, String)])
    case Compute(expr: ColumnExpr, name: String)

  /**
   * The stage path when [[ScarletConf.columnStage]] is on and this tree is narrow. Otherwise
   * `WideRun`.
   */
  def orWide(op: PhysicalOp, query: QueryContext): Seq[Partition[WideRow]] =
    val staged = if query.conf.columnStage then run(op, query) else None
    staged.getOrElse(WideRun.partitions(op, query))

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

  def run(op: PhysicalOp, query: QueryContext): Option[Seq[Partition[WideRow]]] =
    compiled(op).map { (scan, pieces) =>
      scoped(query) {
        val (rest, started) = pieces.headOption match
          case Some(Piece.Narrow(steps)) =>
            (pieces.drop(1), narrowSlices(scan.partitions, steps, query))
          case _ =>
            (pieces, narrowSlices(scan.partitions, Vector.empty, query))
        val finished = rest.foldLeft(started) { (parts, piece) =>
          piece match
            case Piece.Narrow(steps) => narrowSlices(parts, steps, query)
            case Piece.Limit(count, skip) => Seq(limitSlices(parts, count, skip, query))
            case Piece.Group(key, measure, key2, distinct, textMin, sum2) =>
              ColumnGroup.classic(parts, key, measure, key2, distinct, textMin, sum2, query)
            case Piece.GroupList(keys, measures) =>
              ColumnGroup.list(parts, keys, measures, query)
        }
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

  private def compiled(op: PhysicalOp): Option[(PhysicalOp.Scan, Vector[Piece])] = op match
    case scan: PhysicalOp.Scan => Some((scan, Vector.empty[Piece]))
    case PhysicalOp.WideLimit(child, count, skip) =>
      compiled(child).map((scan, pieces) => (scan, pieces :+ Piece.Limit(count, skip)))
    case PhysicalOp.WideFilter(child, ordinal, compare) =>
      compiled(child).map((scan, pieces) => (scan, addStep(pieces, Step.Filter(ordinal, compare))))
    case PhysicalOp.WideProject(child, spec) =>
      compiled(child).map((scan, pieces) => (scan, addStep(pieces, Step.Project(spec))))
    case PhysicalOp.WideCompute(child, expr, name) =>
      compiled(child).map((scan, pieces) => (scan, addStep(pieces, Step.Compute(expr, name))))
    case PhysicalOp.WideGroup(child, key, measure, key2, distinct, textMin, sum2) =>
      compiled(child).map { (scan, pieces) =>
        (scan, pieces :+ Piece.Group(key, measure, key2, distinct, textMin, sum2))
      }
    case PhysicalOp.WideGroupList(child, keys, measures) =>
      compiled(child).map((scan, pieces) => (scan, pieces :+ Piece.GroupList(keys, measures)))
    // Not the default plan. Do not fall through a later catch-all change.
    case PhysicalOp.Columns(_) => None
    case _ => None

  private def addStep(pieces: Vector[Piece], step: Step): Vector[Piece] = pieces.lastOption match
    case Some(Piece.Narrow(steps)) => pieces.dropRight(1) :+ Piece.Narrow(steps :+ step)
    case _ => pieces :+ Piece.Narrow(Vector(step))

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
      query: QueryContext,
  ): Partition[WideColumnExchange.ColumnSlice] =
    val id = WideColumnExchange.writeAll(query.shuffle, parts)
    val slices = WideColumnExchange.readAll(query.shuffle, id)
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
