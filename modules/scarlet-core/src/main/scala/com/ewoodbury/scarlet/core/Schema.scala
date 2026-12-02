package com.ewoodbury.scarlet.core

/**
 * Ordered wide-row schema.
 *
 * Kernels address columns by ordinal. A name is for the job and for error text. A join payload may
 * repeat a name, so names are not required to be unique. Two schemas agree only when every ordinal
 * has the same name and the same [[ColumnKind]], including decimal precision and scale. Agreement
 * is not a coercion. A caller that declines on disagreement uses [[Schema.same]].
 * [[Schema.requireSame]] is for a caller that has already decided the lists must agree.
 */
final case class Schema(fields: Vector[ColumnField]):

  def width: Int = fields.size

object Schema:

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
    case (
          ColumnKind.Decimal(leftPrecision, leftScale),
          ColumnKind.Decimal(rightPrecision, rightScale),
        ) =>
      leftPrecision == rightPrecision && leftScale == rightScale
    case _ => false

  def requireSame(left: Vector[ColumnField], right: Vector[ColumnField]): Unit =
    if !same(left, right) then
      throw new IllegalArgumentException(
        s"schema mismatch: ${show(left)} versus ${show(right)}",
      )

  private def show(fields: Vector[ColumnField]): String =
    fields.map(field => s"${field.name}:${field.kind}").mkString("[", ", ", "]")
