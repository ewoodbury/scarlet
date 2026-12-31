package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.ColumnKind

/** The failure of a query that uses a column which Scarlet cannot read. */
private[scarlet] object UnsupportedColumn:

  def refuse(reason: String): Nothing = throw ScarletFailure.unsupported(reason)

  /** The failure of an operator that does not take structs, lists and maps yet. */
  def nested(kind: ColumnKind.Nested): Nothing =
    throw ScarletFailure.unsupported(s"a column of kind ${kind.label} is not supported here")

  /** The failure of a query that has to move structs, lists or maps to disk. */
  def nestedOnDisk(kind: ColumnKind.Nested): Nothing =
    throw ScarletFailure.unsupported(
      s"a column of kind ${kind.label} cannot be written to disk yet, and this query needs more " +
        "memory than it may use without spilling",
    )

  /** Fails when `kind` is [[ColumnKind.Unsupported]]. */
  def check(kind: ColumnKind): Unit = kind match
    case ColumnKind.Unsupported(reason) => refuse(reason)
    case _ => ()
