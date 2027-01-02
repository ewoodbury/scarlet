package com.ewoodbury.scarlet.sql.internal

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.ScarletFailure

/**
 * A table reference with an alias column list, such as `v x(a, b)`.
 *
 * A view reference may rename a prefix of its columns this way; a plain table keeps refusing the
 * list by name. More names than the relation has columns is refused.
 */
private[sql] object SqlAliasColumns:

  private[sql] def resolved(
      tables: Map[String, Dataset[Row]],
      relation: SqlConvert.Relation,
  ): Dataset[Row] =
    val rows = SqlConvert.resolve(tables, relation.stored)
    relation.columns match
      case None => rows
      case Some(names) =>
        if !SqlCatalog.isViewResolution(tables, relation.stored) then
          throw ScarletFailure.unsupported("an alias column list is not supported")
        val fields = SqlConvert.fieldsOf(rows)
        if names.size > fields.size then
          throw ScarletFailure.user(
            s"""table "${relation.name}" has ${fields.size} columns available but ${names.size} columns specified""",
          )
        else
          val spec = names.zipWithIndex.map((name, at) => (at, name)) ++
            fields.drop(names.size).zipWithIndex.map { case (field, offset) =>
              (names.size + offset, field.name)
            }
          rows.projectColumns(spec)
