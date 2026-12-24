package com.ewoodbury.scarlet.api.internal

import com.ewoodbury.scarlet.core.ColumnField

/** Shared projection-name validation for table sources and their adapters. */
private[scarlet] object SchemaProjection:

  /** The schema fields named by `names`, in the requested order. */
  def pick(fields: Vector[ColumnField], names: Seq[String]): Vector[ColumnField] =
    val listed = names.toVector
    require(listed.nonEmpty, "projection must name a column")
    require(listed.distinct.size == listed.size, "projection names must be unique")
    listed.map { name =>
      fields
        .find(_.name == name)
        .getOrElse(throw new IllegalArgumentException(s"column $name is not in the table"))
    }

  /** The projection names when `projection` is set, validated against `schema`. */
  def names(schema: Vector[ColumnField], projection: Option[Seq[String]]): Option[Vector[String]] =
    projection.map(listed => pick(schema, listed).map(_.name))
