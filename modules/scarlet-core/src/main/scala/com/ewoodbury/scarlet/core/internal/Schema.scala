package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * Ordered wide-row schema.
 *
 * Kernels address columns by ordinal. A name is for the job and for error text. A join payload may
 * repeat a name, so names are not required to be unique. Two schemas agree only when every ordinal
 * has the same name and the same [[ColumnKind]], including decimal precision and scale. Agreement
 * is not a coercion. A caller that declines on disagreement uses [[Schema.same]].
 */
private[scarlet] final case class Schema(fields: Vector[ColumnField]):

  def width: Int = fields.size

private[scarlet] object Schema:

  val empty: Schema = Schema(Vector.empty)

  def same(left: Schema, right: Schema): Boolean = same(left.fields, right.fields)

  def same(left: Vector[ColumnField], right: Vector[ColumnField]): Boolean =
    left.size == right.size && left.zip(right).forall { (leftField, rightField) =>
      leftField.name.equals(rightField.name) && sameKind(leftField.kind, rightField.kind)
    }

  def sameKind(left: ColumnKind, right: ColumnKind): Boolean = (left, right) match
    case (ColumnKind.Int32, ColumnKind.Int32) => true
    case (ColumnKind.Int64, ColumnKind.Int64) => true
    case (ColumnKind.Float64, ColumnKind.Float64) => true
    case (ColumnKind.Bool, ColumnKind.Bool) => true
    case (ColumnKind.Utf8, ColumnKind.Utf8) => true
    case (ColumnKind.Float32, ColumnKind.Float32) => true
    case (ColumnKind.Date, ColumnKind.Date) => true
    case (ColumnKind.Timestamp, ColumnKind.Timestamp) => true
    case (ColumnKind.Time, ColumnKind.Time) => true
    case (ColumnKind.Binary, ColumnKind.Binary) => true
    case (ColumnKind.Uuid, ColumnKind.Uuid) => true
    case (
          ColumnKind.Decimal(leftPrecision, leftScale),
          ColumnKind.Decimal(rightPrecision, rightScale),
        ) =>
      leftPrecision == rightPrecision && leftScale == rightScale
    case (ColumnKind.Unsupported(leftReason), ColumnKind.Unsupported(rightReason)) =>
      leftReason.equals(rightReason)
    case (ColumnKind.Struct(leftFields), ColumnKind.Struct(rightFields)) =>
      same(leftFields, rightFields)
    case (ColumnKind.List(leftElement), ColumnKind.List(rightElement)) =>
      sameKind(leftElement, rightElement)
    case (ColumnKind.Map(leftKey, leftValue), ColumnKind.Map(rightKey, rightValue)) =>
      sameKind(leftKey, rightKey) && sameKind(leftValue, rightValue)
    case _ => false
