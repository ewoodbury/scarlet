package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.ColumnKind

/**
 * One wide join key. The ordinal is a column of that side's schema. A null key is dropped.
 *
 * `more` are further key columns, each paired with the one at the same place of the other side. A
 * row matches when all of them are equal. Only a left join has them: an inner join filters its
 * rows instead, which is the same.
 */
private[scarlet] final case class JoinKey(ordinal: Int, more: Vector[Int] = Vector.empty):
  def moved(at: Int => Int): JoinKey = JoinKey(at(ordinal), more.map(at))

private[scarlet] object JoinKey:

  /** True when two columns can be keys beside other ones: equal values are stored alike. */
  def together(left: ColumnKind, right: ColumnKind): Boolean =
    (left, right) match
      case (ColumnKind.Decimal(_, a), ColumnKind.Decimal(_, b)) => a == b
      case (ColumnKind.Int32 | ColumnKind.Int64, ColumnKind.Int32 | ColumnKind.Int64) => true
      case (
            ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Utf8,
            other,
          ) =>
        left == other
      case _ => false
