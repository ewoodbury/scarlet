package com.ewoodbury.scarlet.io

import com.ewoodbury.scarlet.core.ColumnField

/**
 * The validated NDJSON read plan: one builder per schema column (`None` where the projection drops
 * it) for the parser's ordinal lookup, plus the projection's own column order for the final input.
 */
private[io] object NdjsonSchema:

  final class Plan private[io] (
      val builders: Array[Option[ColumnBuilder]],
      val order: Vector[Int],
  )

  def plan(
      schema: Vector[ColumnField],
      projection: Option[Vector[String]],
  ): Plan =
    require(schema.nonEmpty, "a schema needs at least one column")
    val names = schema.map(_.name)
    require(names.distinct.size == names.size, "schema column names must be unique")
    val order = projection match
      case None => schema.indices.toVector
      case Some(selected) =>
        require(selected.nonEmpty, "a projection needs a column")
        require(selected.distinct.size == selected.size, "projection names must be unique")
        selected.map { name =>
          names.indexOf(name) match
            case -1 =>
              throw new IllegalArgumentException(s"projection column '$name' is not in the schema")
            case index => index
        }
    val projected = order.toSet
    val fields = schema.toArray
    val builders = schema.indices.map { index =>
      if projected(index) then Some(FieldConverter.projected(fields(index))._1)
      else None
    }.toArray
    new Plan(builders, order)
