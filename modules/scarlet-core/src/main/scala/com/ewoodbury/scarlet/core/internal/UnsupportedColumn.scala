package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.ColumnKind

/** The failure of a query that uses a column which Scarlet cannot read. */
private[scarlet] object UnsupportedColumn:

  def refuse(reason: String): Nothing = throw ScarletFailure.unsupported(reason)

  /** Fails when `kind` is [[ColumnKind.Unsupported]]. */
  def check(kind: ColumnKind): Unit = kind match
    case ColumnKind.Unsupported(reason) => refuse(reason)
    case _ => ()
