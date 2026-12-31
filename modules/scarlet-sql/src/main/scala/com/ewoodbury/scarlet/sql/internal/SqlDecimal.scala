package com.ewoodbury.scarlet.sql.internal

import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, Decimal38, DecimalRules}

/** Puts decimals and ints beside a decimal of more than 18 digits, as a sum is, on one kind. */
private[sql] object SqlDecimal:

  /** Digits before the point and after it. A long has 19 digits. */
  private def digits(kind: ColumnKind): Option[(Int, Int)] = kind match
    case ColumnKind.Int32 => Some((DecimalRules.Int32Precision, 0))
    case ColumnKind.Int64 => Some((DecimalRules.MaxPrecision + 1, 0))
    case ColumnKind.Decimal(precision, scale) => Some((precision - scale, scale))
    case _ => None

  private def long(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Decimal(precision, _) => precision > DecimalRules.MaxPrecision
    case _ => false

  /**
   * The kind that DuckDB gives such columns together. It keeps every digit before the point, so
   * the scale is smaller when the two parts would pass 38 digits. None when no kind has more than
   * 18 digits, or when one is not a decimal or an int.
   */
  def common(kinds: Seq[ColumnKind]): Option[ColumnKind.Decimal] =
    val parts = kinds.flatMap(digits)
    Option.when(kinds.exists(long) && parts.sizeIs == kinds.size) {
      val whole = parts.map(_._1).foldLeft(0)(math.max)
      val scale = parts.map(_._2).foldLeft(0)(math.max)
      ColumnKind.Decimal(Decimal38.MaxPrecision, math.min(scale, Decimal38.MaxPrecision - whole))
    }

  /** Casts each of `ordinals` to `target`. The map has the new ordinal of each that changed. */
  def cast(
      frame: SqlConvert.Frame,
      ordinals: Seq[Int],
      target: ColumnKind.Decimal,
  ): (SqlConvert.Frame, Map[Int, Int]) =
    ordinals.distinct.foldLeft((frame, Map.empty[Int, Int])) { case ((current, done), ordinal) =>
      if SqlConvert.kindAt(current, ordinal) == target then (current, done)
      else
        val (next, cast) = current.bind(ColumnExpr.Cast(ordinal, target))
        (next, done.updated(ordinal, cast))
    }
