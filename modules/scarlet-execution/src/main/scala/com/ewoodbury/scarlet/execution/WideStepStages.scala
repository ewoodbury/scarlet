package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*

/**
 * Miss path for a wide filter, compute, or project above a join, group, sort, or limit. Reuses a
 * lowered child in the same job; otherwise a stageable tree goes through [[DAGScheduler]] as a new
 * narrow stage after the child's shuffle or gather. Unstageable trees (a colliding output name,
 * for example) still use the [[WideStepRows]] / [[WideProjectRows]] oracles. Each partition step
 * is a [[Task.StageTask]] submitted with `submitWithRetry`.
 */
@SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.AsInstanceOf"))
private[execution] object WideStepStages:

  def filterAfterMiss[A](
      plan: Plan[A],
      filter: Plan.WideFilterOp,
      query: QueryContext,
  )(staged: => Seq[Partition[A]]): Seq[Partition[A]] =
    WideFields.known(filter.source) match
      case Some(fields) =>
        refuseDisallowed(filter, fields)
        WideAfterMiss.one(
          plan,
          filter.source,
          query,
          (parts, _) => applyFilter(query, filter, parts),
          staged,
          WideStepRows.filter(filter).asInstanceOf[Seq[Partition[A]]],
        )
      case None =>
        WideStepRows.filter(filter).asInstanceOf[Seq[Partition[A]]]

  def computeAfterMiss[A](
      plan: Plan[A],
      compute: Plan.WideComputeOp,
      query: QueryContext,
  )(staged: => Seq[Partition[A]]): Seq[Partition[A]] =
    WideAfterMiss.one(
      plan,
      compute.source,
      query,
      (parts, _) => applyCompute(query, compute, parts),
      staged,
      WideStepRows.compute(compute).asInstanceOf[Seq[Partition[A]]],
    )

  def projectAfterMiss[A](
      plan: Plan[A],
      project: Plan.WideProjectOp,
      query: QueryContext,
  )(staged: => Seq[Partition[A]]): Seq[Partition[A]] =
    WideAfterMiss.one(
      plan,
      project.source,
      query,
      (parts, _) => applyProject(query, project.spec, parts),
      staged,
      WideProjectRows.over(project.source, project.spec).asInstanceOf[Seq[Partition[A]]],
    )

  /** Same IAE as [[WideStepRows.filter]]. Unknown schema is the caller's oracle path. */
  private def refuseDisallowed(filter: Plan.WideFilterOp, fields: Vector[ColumnField]): Unit =
    val kind = fields.lift(filter.ordinal).map(_.kind).getOrElse {
      throw new IllegalArgumentException(
        s"column ${filter.ordinal} outside width ${fields.size}",
      )
    }
    if (!filter.compare.allows(kind)) then
      val name = fields.lift(filter.ordinal).map(_.name).getOrElse(String.valueOf(filter.ordinal))
      throw new IllegalArgumentException(
        s"${filter.compare} does not apply to $kind column $name",
      )

  private def applyFilter(
      query: QueryContext,
      filter: Plan.WideFilterOp,
      parts: Seq[Partition[WideRow]],
  ): Seq[Partition[WideRow]] =
    val fields = schemaOf(parts, WideFields.known(filter.source), "wide filter")
    val kind = fields.lift(filter.ordinal).map(_.kind).getOrElse {
      throw new IllegalArgumentException(
        s"column ${filter.ordinal} outside width ${fields.size}",
      )
    }
    if (!filter.compare.allows(kind)) then
      throw new IllegalArgumentException(
        s"${filter.compare} does not apply to $kind column ${fields.lift(filter.ordinal).map(_.name).getOrElse(String.valueOf(filter.ordinal))}",
      )
    runStep(
      query,
      parts,
      fields,
      fields,
      columns => columns.filter(filter.ordinal, filter.compare),
    )

  private def applyCompute(
      query: QueryContext,
      compute: Plan.WideComputeOp,
      parts: Seq[Partition[WideRow]],
  ): Seq[Partition[WideRow]] =
    val fields = schemaOf(parts, WideFields.known(compute.source), "wide compute")
    val kind = ColumnExpr.checked(compute.expr, fields, compute.name)
    runStep(
      query,
      parts,
      fields,
      fields :+ ColumnField(compute.name, kind),
      columns => columns.compute(compute.expr, compute.name),
    )

  private def applyProject(
      query: QueryContext,
      spec: Vector[(Int, String)],
      parts: Seq[Partition[WideRow]],
  ): Seq[Partition[WideRow]] =
    WideProjectRows.checked(spec)
    val stage = Stage.SingleOpStage[WideRow, WideRow](part => WideProjectRows.keep(part, spec))
    runTasks(query, parts, stage)

  private def runStep(
      query: QueryContext,
      parts: Seq[Partition[WideRow]],
      sourceFields: Vector[ColumnField],
      outFields: Vector[ColumnField],
      step: WideColumns => WideColumns,
  ): Seq[Partition[WideRow]] =
    val stage = Stage.SingleOpStage[WideRow, WideRow] { part =>
      WideStepRows.stepPartition(part, sourceFields, outFields, step)
    }
    runTasks(query, parts, stage)

  private def runTasks(
      query: QueryContext,
      parts: Seq[Partition[WideRow]],
      stage: Stage[WideRow, WideRow],
  ): Seq[Partition[WideRow]] =
    val tasks = parts.map(part => Task.StageTask(part, stage))
    query.scheduler.submitWithRetry(tasks, query.retryPolicy)

  private def schemaOf(
      parts: Seq[Partition[WideRow]],
      known: Option[Vector[ColumnField]],
      what: String,
  ): Vector[ColumnField] =
    known.filter(_.nonEmpty).orElse(fieldsOf(parts)).getOrElse {
      throw new IllegalArgumentException(s"$what has no schema")
    }

  private def fieldsOf(parts: Seq[Partition[WideRow]]): Option[Vector[ColumnField]] =
    parts.iterator
      .map(_.data)
      .collectFirst {
        case columns: WideColumns if columns.fields.nonEmpty => columns.fields
      }
      .orElse {
        parts.iterator
          .flatMap(_.data.iterator)
          .collectFirst {
            case row: WideRow if row.fields.nonEmpty => row.fields
          }
      }
