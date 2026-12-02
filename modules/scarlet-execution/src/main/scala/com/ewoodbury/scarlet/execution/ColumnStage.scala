package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{ColumnBatch, WideBatch, WideExpr, WideOrder}
import com.ewoodbury.scarlet.core.*

/**
 * Runs a scan, filter, project, compute, and limit as stages of column batches.
 *
 * Each source partition is encoded once. The narrow kernels run on that batch. The stage decodes
 * once. Limit is the next stage: it concatenates those batches, applies [[WideOrder.limit]], and
 * returns one partition. Join, group, and sort stay on [[WideRun]]. The default planner does not
 * call this.
 */
object ColumnStage:

  enum Step:
    case Filter(column: Int, compare: ColumnCompare)
    case Project(spec: Vector[(Int, String)])
    case Compute(expr: ColumnExpr, name: String)

  def run(op: PhysicalOp, query: QueryContext): Option[Seq[Partition[WideRow]]] =
    peeled(op, Vector.empty, None).map { (scan, steps, limit) =>
      val narrow = narrowPartitions(scan.partitions, steps, query)
      limit match
        case None => narrow
        case Some((count, skip)) => Seq(gather(narrow, count, skip))
    }

  private def peeled(
      op: PhysicalOp,
      steps: Vector[Step],
      limit: Option[(Int, Int)],
  ): Option[(PhysicalOp.Scan, Vector[Step], Option[(Int, Int)])] = op match
    case PhysicalOp.WideLimit(child, count, skip) if limit.isEmpty =>
      peeled(child, steps, Some((count, skip)))
    case PhysicalOp.WideFilter(child, ordinal, compare) =>
      peeled(child, Step.Filter(ordinal, compare) +: steps, limit)
    case PhysicalOp.WideProject(child, spec) =>
      peeled(child, Step.Project(spec) +: steps, limit)
    case PhysicalOp.WideCompute(child, expr, name) =>
      peeled(child, Step.Compute(expr, name) +: steps, limit)
    case scan: PhysicalOp.Scan => Some((scan, steps, limit))
    case _ => None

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
