package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*

/**
 * Test oracle for a wide filter or compute. Production stages pack with `c$ordinal` through
 * [[WidePack]] and restore the original names; this walk uses the same per-partition step after
 * running the child.
 */
private[execution] object WideStepRows:

  def filter(plan: Plan.WideFilterOp): Seq[Partition[WideRow]] =
    val fields = schema(plan.source, "wide filter")
    val kind = fields.lift(plan.ordinal).map(_.kind).getOrElse {
      throw new IllegalArgumentException(
        s"column ${plan.ordinal} outside width ${fields.size}",
      )
    }
    if (!plan.compare.allows(kind)) then
      throw new IllegalArgumentException(
        s"${plan.compare} does not apply to $kind column ${fields.lift(plan.ordinal).map(_.name).getOrElse(String.valueOf(plan.ordinal))}",
      )
    mapParts(plan.source, fields, fields, columns => columns.filter(plan.ordinal, plan.compare))

  def compute(plan: Plan.WideComputeOp): Seq[Partition[WideRow]] =
    val fields = schema(plan.source, "wide compute")
    val kind = ColumnExpr.checked(plan.expr, fields, plan.name)
    mapParts(
      plan.source,
      fields,
      fields :+ ColumnField(plan.name, kind),
      columns => columns.compute(plan.expr, plan.name),
    )

  private def mapParts(
      source: Plan[WideRow],
      sourceFields: Vector[ColumnField],
      outFields: Vector[ColumnField],
      step: WideColumns => WideColumns,
  ): Seq[Partition[WideRow]] =
    ExecutionService.get.executePartitions(source).map { part =>
      WidePack.stepPartition(part, sourceFields, outFields, step)
    }

  private def schema(plan: Plan[WideRow], what: String): Vector[ColumnField] =
    WideFields.known(plan).getOrElse {
      throw new IllegalArgumentException(s"$what has no schema")
    }
