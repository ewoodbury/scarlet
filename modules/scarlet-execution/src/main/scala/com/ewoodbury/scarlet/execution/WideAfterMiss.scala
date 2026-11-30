package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*

/**
 * Shared miss path for Option B wide operators: reuse a lowered child in the same job, otherwise a
 * stageable tree goes through [[DAGScheduler]]. An unstageable tree runs each child as rows in the
 * same job and then applies the production kernel; there is no row-oracle fallback.
 */
@SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.AsInstanceOf"))
private[execution] object WideAfterMiss:

  def one[A](
      plan: Plan[A],
      source: Plan[WideRow],
      query: QueryContext,
      apply: (Seq[Partition[WideRow]], Vector[ColumnField]) => Seq[Partition[WideRow]],
      staged: => Seq[Partition[A]],
  ): Seq[Partition[A]] =
    run(source, query) match
      case Some(parts) =>
        apply(parts, WideFields.known(source).getOrElse(Vector.empty[ColumnField]))
          .asInstanceOf[Seq[Partition[A]]]
      case None =>
        requireStaged(
          plan,
          staged,
          apply(
            rowsInJob(plan, source, query),
            WideFields.known(source).getOrElse(Vector.empty[ColumnField]),
          )
            .asInstanceOf[Seq[Partition[A]]],
        )

  def two[A](
      plan: Plan[A],
      left: Plan[WideRow],
      right: Plan[WideRow],
      query: QueryContext,
      apply: (
          Seq[Partition[WideRow]],
          Seq[Partition[WideRow]],
          Vector[ColumnField],
          Vector[ColumnField],
      ) => Seq[Partition[WideRow]],
      staged: => Seq[Partition[A]],
  ): Seq[Partition[A]] =
    (run(left, query), run(right, query)) match
      case (Some(leftOut), Some(rightOut)) =>
        apply(
          leftOut,
          rightOut,
          WideFields.known(left).getOrElse(Vector.empty[ColumnField]),
          WideFields.known(right).getOrElse(Vector.empty[ColumnField]),
        ).asInstanceOf[Seq[Partition[A]]]
      case (leftOut, rightOut) =>
        requireStaged(
          plan,
          staged,
          apply(
            leftOut.getOrElse(rowsInJob(plan, left, query)),
            rightOut.getOrElse(rowsInJob(plan, right, query)),
            WideFields.known(left).getOrElse(Vector.empty[ColumnField]),
            WideFields.known(right).getOrElse(Vector.empty[ColumnField]),
          ).asInstanceOf[Seq[Partition[A]]],
        )

  private def run(
      source: Plan[WideRow],
      query: QueryContext,
  ): Option[Seq[Partition[WideRow]]] =
    if ColumnarPlanner.lower(source, query).isDefined then ColumnarPlanner.tryRun(source, query)
    else None

  private def requireStaged[A](
      plan: Plan[A],
      staged: => Seq[Partition[A]],
      rows: => Seq[Partition[A]],
  ): Seq[Partition[A]] =
    if StageBuilderWide.stageable(plan) then staged else rows

  /** Same job as the caller; not the public action that opens a new job. */
  private def rowsInJob(
      plan: Plan[_],
      source: Plan[WideRow],
      query: QueryContext,
  ): Seq[Partition[WideRow]] =
    ExecutionService.get match
      case svc: DefaultExecutionService => svc.executePartitions(source, query)
      case other =>
        throw new IllegalStateException(
          s"${unstageableLabel(plan)}: wide miss path requires DefaultExecutionService, found ${other.getClass.getSimpleName}",
        )

  private[execution] def unstageableLabel(plan: Plan[_]): String =
    firstUnstageable(plan)
      .map(child => s"${planName(child)} under ${planName(plan)}")
      .getOrElse(planName(plan))

  private def firstUnstageable(plan: Plan[_]): Option[Plan[_]] =
    plan match
      case _: Plan.Source[_] => None
      case Plan.WideFilterOp(source, _, _) => firstUnstageable(source)
      case Plan.WideProjectOp(source, _) => firstUnstageable(source)
      case Plan.WideComputeOp(source, _, _) => firstUnstageable(source)
      case Plan.WideSortOp(source, _) => firstUnstageable(source)
      case Plan.WideLimitOp(source, _, _) => firstUnstageable(source)
      case Plan.WideGroupOp(source, _, _) => firstUnstageable(source)
      case Plan.WideJoinOp(left, right, _, _, _) =>
        firstUnstageable(left).orElse(firstUnstageable(right))
      case Plan.WideLeftJoinOp(left, right, _, _, _) =>
        firstUnstageable(left).orElse(firstUnstageable(right))
      case other => Some(other)

  private def planName(plan: Plan[_]): String =
    plan.getClass.getSimpleName.stripSuffix("$")
