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

  /**
   * A decimal in another size, rounded, and refused when a value does not fit. The cast between
   * two decimals is one to or from more than 18 digits, so two short ones go through 38 digits.
   */
  def resize(
      frame: SqlConvert.Frame,
      ordinal: Int,
      from: ColumnKind.Decimal,
      target: ColumnKind.Decimal,
  ): (SqlConvert.Frame, Int) =
    if from == target then (frame, ordinal)
    else if long(from) || long(target) then frame.bind(ColumnExpr.Cast(ordinal, target))
    else
      val (wide, at) =
        frame.bind(
          ColumnExpr.Cast(ordinal, ColumnKind.Decimal(Decimal38.MaxPrecision, from.scale)),
        )
      wide.bind(ColumnExpr.Cast(at, target))

  /** The decimal that holds every digit of both. */
  def both(left: ColumnKind.Decimal, right: ColumnKind.Decimal): ColumnKind.Decimal =
    val scale = math.max(left.scale, right.scale)
    val whole = math.max(left.precision - left.scale, right.precision - right.scale)
    val most = Decimal38.MaxPrecision
    if whole + scale > most then ColumnKind.Decimal(most, most - whole)
    else ColumnKind.Decimal(whole + scale, scale)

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
