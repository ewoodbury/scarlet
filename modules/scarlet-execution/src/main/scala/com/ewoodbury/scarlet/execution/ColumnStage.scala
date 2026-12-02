package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{ColumnBatch, WideBatch, WideExpr, WideOrder}
import com.ewoodbury.scarlet.core.*

/**
 * Runs a scan, filter, project, compute, and limit as stages of column batches.
 *
 * Narrow steps between limits run on each partition's batch. A limit gathers those batches,
 * applies [[WideOrder.limit]], and the next narrow step sees that one partition. Order matches
 * [[WideRun]]. Join, group, and sort stay on [[WideRun]]. The default planner calls this only when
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

  def run(op: PhysicalOp, query: QueryContext): Option[Seq[Partition[WideRow]]] =
    compiled(op).map { (scan, pieces) =>
      val (rest, started) = pieces.headOption match
        case Some(Piece.Narrow(steps)) =>
          (pieces.drop(1), narrowPartitions(scan.partitions, steps, query))
        case _ =>
          (pieces, narrowPartitions(scan.partitions, Vector.empty, query))
      rest.foldLeft(started) { (parts, piece) =>
        piece match
          case Piece.Narrow(steps) => narrowPartitions(parts, steps, query)
          case Piece.Limit(count, skip) => Seq(gather(parts, count, skip))
      }
    }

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
    // Not the default plan. Do not fall through a later catch-all change.
    case PhysicalOp.Columns(_) => None
    case _ => None

  private def addStep(pieces: Vector[Piece], step: Step): Vector[Piece] = pieces.lastOption match
    case Some(Piece.Narrow(steps)) => pieces.dropRight(1) :+ Piece.Narrow(steps :+ step)
    case _ => pieces :+ Piece.Narrow(Vector(step))

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def narrowPartitions(
      inputs: Seq[Partition[_]],
      steps: Vector[Step],
      query: QueryContext,
  ): Seq[Partition[WideRow]] =
    val stage =
      Stage.SingleOpStage[Any, WideRow](part => Partition(rowsOf(applySteps(part, steps))))
    val info = StageBuilder.StageInfo(
      StageId(0),
      stage,
      Seq(StageBuilder.SourceInput(inputs)),
      isShuffleStage = false,
      wideOp = None,
      outputPartitioning = None,
    )
    val executor = new StageExecutor(query, new JoinExecutor(query))
    // Named erasure boundary: the stage above returns WideRow partitions.
    executor.executeStage(info, inputs, Map.empty).map { part =>
      part.asInstanceOf[Partition[WideRow]]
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

  private def gather(parts: Seq[Partition[WideRow]], count: Int, skip: Int): Partition[WideRow] =
    val tables = parts.map(part => encode(part))
    val fields = tables.headOption.map((fields, _) => fields).getOrElse(Vector.empty[ColumnField])
    val batch = WideOrder.limit(tables.map((_, batch) => batch), count, skip)
    Partition(rowsOf((fields, batch)))

  private def encode(part: Partition[_]): (Vector[ColumnField], ColumnBatch) =
    part.data match
      case columns: WideColumns => (columns.fields, WideBatch.encode(columns))
      case other =>
        val rows = WidePack.rowsOf(other).toVector
        val fields = rows.headOption.map(_.fields).getOrElse(Vector.empty[ColumnField])
        (fields, WideBatch.encode(WidePack.columns(rows, fields)))

  private def rowsOf(table: (Vector[ColumnField], ColumnBatch)): Vector[WideRow] =
    val (fields, batch) = table
    if fields.isEmpty || batch.length == 0 then Vector.empty
    else WideBatch.decode(batch, fields)
