package com.ewoodbury.scarlet.io.internal

import com.ewoodbury.scarlet.core.ColumnField
import com.ewoodbury.scarlet.core.internal.{ScarletFailure, WideInput}

/**
 * The validated NDJSON read plan: one builder per schema column (`None` where the projection drops
 * it) for the parser's ordinal lookup, plus the projection's own column order for the final input.
 */
private[io] object NdjsonSchema:

  final class Plan private[io] (
      val builders: Array[Option[ColumnBuilder]],
      val order: Vector[Int],
  )

  /** The column inputs for a finished chunk, in the plan's projection order. */
  def inputsOf(plan: Plan): Vector[WideInput] =
    plan.order.map { index =>
      plan.builders(index) match
        case Some(builder) => builder.input
        case None => throw new IllegalStateException("a projected column has no builder")
    }

  def plan(
      schema: Vector[ColumnField],
      projection: Option[Vector[String]],
  ): Plan =
    if schema.isEmpty then
      throw ScarletFailure.user("requirement failed: a schema needs at least one column")
    val names = schema.map(_.name)
    if names.distinct.size != names.size then
      throw ScarletFailure.user("requirement failed: schema column names must be unique")
    val order = Projection.order(schema, projection)
    val projected = order.toSet
    val fields = schema.toArray
    val builders = schema.indices.map { index =>
      if projected(index) then Some(FieldConverter.projected(fields(index))._1)
      else None
    }.toArray
    new Plan(builders, order)
