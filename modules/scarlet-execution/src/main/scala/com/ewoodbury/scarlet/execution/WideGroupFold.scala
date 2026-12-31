package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{GroupShape, Measure}

/** Refuses groups that no kernel takes. */
private[execution] object WideGroupFold:

  def refuseIllegal(
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Unit =
    if GroupShape.kernel(fields, keys, measures).isDefined ||
      GroupShape.output(fields, keys, measures).isDefined
    then ()
    else
      throw new IllegalArgumentException(
        s"columns $keys of ${fields.map(_.kind)} do not group",
      )
