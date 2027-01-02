package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * Which group kernel a key list and a measure list lower to.
 *
 * A one-key or two-key plan stays on its kernel when that kernel emits the same columns the list
 * would, or when the list cannot type the bundle. A string sum is the second case: the kernel
 * drops the sum. Anything else is the list fold: count, then one column per measure, in first-seen
 * key order.
 */
private[scarlet] object GroupShape:

  /**
   * The arguments the existing kernels already take. `measure` is the column whose bundle is
   * count, sum, min, and max, or count, min, and max when that column is a string.
   */
  final case class Classic(
      key: Int,
      measure: Int,
      key2: Option[Int],
      distinct: Option[Int],
      textMin: Option[Int],
  )

  def output(
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Option[Vector[ColumnField]] =
    kernel(fields, keys, measures)
      .flatMap(shape => aggregate(fields, shape))
      .orElse(listed(fields, keys, measures))

  /**
   * The existing kernel when its columns match the list, or the list cannot type the bundle.
   *
   * Min and max of an int are not a kernel: that kernel would insert a sum the list does not ask
   * for. A string sum stays a kernel, because the list refuses the sum and the kernel omits it.
   */
  def kernel(
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Option[Classic] =
    classic(keys, measures).filter { shape =>
      aggregate(fields, shape).exists { fromKernel =>
        listed(fields, keys, measures).forall(fromList => fromList == fromKernel)
      }
    }

  /** None when this list is not one of the kernels that already exist. */
  def classic(keys: Vector[Int], measures: Vector[Measure]): Option[Classic] =
    keys.headOption match
      case Some(k0) if keys.size <= 2 && keys.distinct.size == keys.size =>
        val (body, distinct) = peel(measures)
        body match
          case Vector(Measure.Sum(measure), Measure.Min(min), Measure.Max(max))
              if measure == min && measure == max =>
            Some(Classic(k0, measure, keys.lift(1), distinct, None))
          case Vector(Measure.Min(measure), Measure.Max(max)) if measure == max =>
            Some(Classic(k0, measure, keys.lift(1), distinct, None))
          case Vector(Measure.Min(measure), Measure.Max(max), Measure.Min(extra))
              if measure == max && extra != measure && keys.size == 1 =>
            Some(Classic(k0, measure, None, distinct, Some(extra)))
          case _ => None
      case _ => None

  private def aggregate(
      fields: Vector[ColumnField],
      shape: Classic,
  ): Option[Vector[ColumnField]] =
    WideAggregate.output(
      fields,
      shape.key,
      shape.measure,
      shape.key2,
      shape.distinct,
      shape.textMin,
    )

  private def peel(measures: Vector[Measure]): (Vector[Measure], Option[Int]) =
    measures.lastOption match
      case Some(Measure.Distinct(ordinal)) if !earlierDistinct(measures) =>
        (measures.dropRight(1), Some(ordinal))
      case _ => (measures, None)

  private def earlierDistinct(measures: Vector[Measure]): Boolean =
    measures.dropRight(1).exists {
      case Measure.Distinct(_) => true
      case Measure.Sum(_) | Measure.Min(_) | Measure.Max(_) | Measure.Present(_) |
          Measure.StdDev(_, _) | Measure.Variance(_, _) | Measure.Pick(_, _, _) | Measure.StringAgg(_, _, _) | Measure.Quantile(_, _, _, _, _) =>
        false
    }

  private def listed(
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Option[Vector[ColumnField]] =
    if keys.distinct.size != keys.size then None
    else
      keys
        .foldLeft(Option(Vector.empty[ColumnField])) { (acc, ordinal) =>
          acc.flatMap(found => keyField(fields, ordinal).map(field => found :+ field))
        }
        .flatMap { keyFields =>
          measureFields(fields, measures).map(rest => (keyFields :+ countColumn) ++ rest)
        }

  private val countColumn: ColumnField = ColumnField("count", ColumnKind.Int64)

  private def keyField(fields: Vector[ColumnField], ordinal: Int): Option[ColumnField] =
    fieldAt(fields, ordinal).filter(field => groupKey(field.kind))

  private def measureFields(
      fields: Vector[ColumnField],
      measures: Vector[Measure],
  ): Option[Vector[ColumnField]] =
    val named = measures.zipWithIndex.foldLeft(Option(Vector.empty[ColumnField])) {
      case (acc, (measure, index)) =>
        acc.flatMap { found =>
          measureKind(fields, measure).map { kind =>
            found :+ ColumnField(columnName(measures, measure, index), kind)
          }
        }
    }
    named

  private def columnName(measures: Vector[Measure], measure: Measure, index: Int): String =
    val base = stem(measure)
    val earlier = measures.take(index).count(other => stem(other) == base)
    if earlier == 0 then base else s"$base${earlier + 1}"

  private def stem(measure: Measure): String = measure match
    case Measure.Sum(_) => "sum"
    case Measure.Min(_) => "min"
    case Measure.Max(_) => "max"
    case Measure.Distinct(_) => "distinct"
    case Measure.Present(_) => "present"
    case Measure.StdDev(_, sample) => if sample then "stddev_samp" else "stddev_pop"
    case Measure.Variance(_, sample) => if sample then "var_samp" else "var_pop"
    case Measure.Pick(_, how, _) =>
      how match
        case PickKind.AnyValue => "any_value"
        case PickKind.First => "first"
        case PickKind.Last => "last"
    case Measure.StringAgg(_, _, _) => "string_agg"
    case Measure.Quantile(_, _, _, _, label) => label

  private def measureKind(fields: Vector[ColumnField], measure: Measure): Option[ColumnKind] =
    fieldAt(fields, ordinalOf(measure)).flatMap { field =>
      measure match
        case Measure.Sum(_) => summed(field.kind)
        case Measure.Min(_) | Measure.Max(_) =>
          if comparable(field.kind) then Some(field.kind) else None
        case Measure.Distinct(_) =>
          if distinctKind(field.kind) then Some(ColumnKind.Int64) else None
        case Measure.Present(_) =>
          if presentKind(field.kind) then Some(ColumnKind.Int64) else None
        case Measure.StdDev(_, _) | Measure.Variance(_, _) =>
          if numericKind(field.kind) then Some(ColumnKind.Float64) else None
        case Measure.Pick(_, _, _) =>
          if comparable(field.kind) then Some(field.kind) else None
        case Measure.StringAgg(_, _, _) =>
          if field.kind == ColumnKind.Utf8 then Some(ColumnKind.Utf8) else None
        case Measure.Quantile(_, _, discrete, _, _) =>
          quantileKind(field.kind, discrete)
    }

  private def quantileKind(kind: ColumnKind, discrete: Boolean): Option[ColumnKind] = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 =>
      if discrete then Some(kind) else Some(ColumnKind.Float64)
    case ColumnKind.Date | ColumnKind.Timestamp =>
      if discrete then Some(kind) else Some(ColumnKind.Timestamp)
    case ColumnKind.Time =>
      Some(ColumnKind.Time)
    case ColumnKind.Decimal(precision, scale) =>
      if precision <= 18 then Some(ColumnKind.Decimal(precision, scale)) else None
    case _ => None

  private def ordinalOf(measure: Measure): Int = measure match
    case Measure.Sum(ordinal) => ordinal
    case Measure.Min(ordinal) => ordinal
    case Measure.Max(ordinal) => ordinal
    case Measure.Distinct(ordinal) => ordinal
    case Measure.Present(ordinal) => ordinal
    case Measure.StdDev(ordinal, _) => ordinal
    case Measure.Variance(ordinal, _) => ordinal
    case Measure.Pick(ordinal, _, _) => ordinal
    case Measure.StringAgg(ordinal, _, _) => ordinal
    case Measure.Quantile(ordinal, _, _, _, _) => ordinal

  private def fieldAt(fields: Vector[ColumnField], ordinal: Int): Option[ColumnField] =
    fields.lift(ordinal)

  private def groupKey(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Unsupported(_) | _: ColumnKind.Nested => false
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Decimal(_, _) |
        ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary |
        ColumnKind.Uuid | ColumnKind.Bool =>
      true
    case ColumnKind.Float64 | ColumnKind.Float32 => false

  private def summed(kind: ColumnKind): Option[ColumnKind] = kind match
    case ColumnKind.Unsupported(_) | _: ColumnKind.Nested => None
    case ColumnKind.Int32 | ColumnKind.Int64 => Some(ColumnKind.Int64)
    case ColumnKind.Float64 | ColumnKind.Float32 => Some(ColumnKind.Float64)
    case ColumnKind.Decimal(_, scale) =>
      Some(ColumnKind.Decimal(Decimal38.MaxPrecision, scale))
    case ColumnKind.Bool | ColumnKind.Utf8 | ColumnKind.Date | ColumnKind.Timestamp |
        ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
      None

  private def comparable(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Unsupported(_) | _: ColumnKind.Nested => false
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Float32 |
        ColumnKind.Utf8 | ColumnKind.Decimal(_, _) | ColumnKind.Date | ColumnKind.Timestamp |
        ColumnKind.Time =>
      true
    case ColumnKind.Bool | ColumnKind.Binary | ColumnKind.Uuid => false

  private def presentKind(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Unsupported(_) | _: ColumnKind.Nested => false
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Float32 |
        ColumnKind.Utf8 | ColumnKind.Decimal(_, _) | ColumnKind.Date | ColumnKind.Timestamp |
        ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
      true
    case ColumnKind.Bool => false

  private def numericKind(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Float32 |
        ColumnKind.Decimal(_, _) =>
      true
    case _ => false

  private def distinctKind(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Unsupported(_) | _: ColumnKind.Nested => false
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Decimal(_, _) |
        ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary |
        ColumnKind.Uuid =>
      true
    case ColumnKind.Float64 | ColumnKind.Bool | ColumnKind.Float32 => false
