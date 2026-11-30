package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.{ColumnField, Partition, Plan, WideFields, WideRow}

/**
 * Shared miss path for Option B wide operators: reuse a lowered child in the same job, otherwise a
 * stageable tree goes through [[DAGScheduler]]. A tree that cannot stage throws; no row-oracle
 * fallback.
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
      case None => requireStaged(plan, staged)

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
      case _ => requireStaged(plan, staged)

  private def run(
      source: Plan[WideRow],
      query: QueryContext,
  ): Option[Seq[Partition[WideRow]]] =
    if ColumnarPlanner.lower(source, query).isDefined then ColumnarPlanner.tryRun(source, query)
    else None

  private def requireStaged[A](plan: Plan[A], staged: => Seq[Partition[A]]): Seq[Partition[A]] =
    if StageBuilderWide.stageable(plan) then staged
    else
      throw new IllegalStateException(
        s"wide tree is not stageable and has no row-oracle fallback: ${plan.getClass.getSimpleName}",
      )
