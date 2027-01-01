package com.ewoodbury.scarlet.api.internal

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Builds a relational group from the key list and the measure list.
 *
 * The one-column and two-column helpers encode the bundle those kernels already emit, so existing
 * plans keep their columns. The list form is what a new shape uses.
 */
private[api] object GroupPlan:

  def one(plan: Plan[Row], key: Int, measure: Int): Plan[Row] =
    grouped(plan, Vector(key), bundle(measure))

  def two(plan: Plan[Row], key: Int, key2: Int, measure: Int): Plan[Row] =
    require(key != key2, "group keys must be different columns")
    grouped(plan, Vector(key, key2), bundle(measure))

  def distinct(
      plan: Plan[Row],
      key: Int,
      key2: Option[Int],
      measure: Int,
      column: Int,
  ): Plan[Row] =
    key2.foreach { second =>
      require(key != second, "group keys must be different columns")
    }
    acceptDistinct(plan, key, measure, key2, column)
    val keys = key2.fold(Vector(key))(second => Vector(key, second))
    grouped(plan, keys, bundle(measure) :+ Measure.Distinct(column))

  def stringMin(
      plan: Plan[Row],
      key: Int,
      measure: Int,
      textMin: Int,
      distinct: Option[Int],
  ): Plan[Row] =
    distinct.foreach(column => acceptDistinct(plan, key, measure, None, column))
    acceptStringMin(plan, key, measure, textMin, distinct)
    val measures = Vector(Measure.Min(measure), Measure.Max(measure), Measure.Min(textMin))
    grouped(
      plan,
      Vector(key),
      distinct.fold(measures)(column => measures :+ Measure.Distinct(column)),
    )

  def sum(plan: Plan[Row], key: Int, measure: Int, sum2: Int, distinct: Int): Plan[Row] =
    require(sum2 != measure, "a second sum needs another column")
    WideFields.known(plan).foreach { fields =>
      val whole = Set(ColumnKind.Int32, ColumnKind.Int64)
      if !Vector(key, measure, sum2).forall(at => fields.lift(at).exists(f => whole(f.kind))) then
        throw new IllegalArgumentException("a second sum needs an int or long key and columns")
    }
    acceptDistinct(plan, key, measure, None, distinct)
    grouped(
      plan,
      Vector(key),
      Vector(
        Measure.Sum(measure),
        Measure.Min(measure),
        Measure.Max(measure),
        Measure.Sum(sum2),
        Measure.Distinct(distinct),
      ),
    )

  def listed(plan: Plan[Row], keys: Vector[Int], measures: Vector[Measure]): Plan[Row] =
    if keys.distinct.size != keys.size then
      throw new IllegalArgumentException("group keys must be different columns")
    WideFields.known(plan).foreach { fields =>
      if GroupShape.output(fields, keys, measures).isEmpty then
        throw new IllegalArgumentException(s"columns $keys of ${fields.map(_.kind)} do not group")
    }
    grouped(plan, keys, measures)

  private def grouped(
      plan: Plan[Row],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Plan[Row] =
    WideRel.map(plan)(rel => Rel.Aggregate(rel, keys, measures))

  private def bundle(measure: Int): Vector[Measure] =
    Vector(Measure.Sum(measure), Measure.Min(measure), Measure.Max(measure))

  private def acceptStringMin(
      plan: Plan[Row],
      key: Int,
      measure: Int,
      textMin: Int,
      distinct: Option[Int],
  ): Unit =
    require(textMin != measure, "a second string min needs another column")
    WideFields.known(plan).foreach { fields =>
      if WideAggregate.output(fields, key, measure, None, distinct, Some(textMin)).isEmpty then
        refuseStringMin(fields, key, measure, textMin)
    }

  private def refuseStringMin(
      fields: Vector[ColumnField],
      key: Int,
      measure: Int,
      textMin: Int,
  ): Unit =
    if !stringColumn(fields, measure) then
      throw new IllegalArgumentException("a second string min needs a string measure")
    else if !stringColumn(fields, textMin) then
      throw new IllegalArgumentException("a second string min needs a string column")
    else
      throw new IllegalArgumentException(
        s"columns $key and $textMin of ${fields.map(_.kind)} do not group",
      )

  private def stringColumn(fields: Vector[ColumnField], ordinal: Int): Boolean =
    fields.lift(ordinal).exists(field => field.kind == ColumnKind.Utf8)

  private def acceptDistinct(
      plan: Plan[Row],
      key: Int,
      measure: Int,
      key2: Option[Int],
      distinct: Int,
  ): Unit =
    WideFields.known(plan).foreach { fields =>
      val keys = key2.fold(Vector(key))(second => Vector(key, second))
      val measures = bundle(measure) :+ Measure.Distinct(distinct)
      if GroupShape.output(fields, keys, measures).isEmpty then
        fields.lift(distinct).map(_.kind) match
          case Some(other) if !distinctKind(other) =>
            throw new IllegalArgumentException(s"distinct of $other is not supported")
          case _ =>
            throw new IllegalArgumentException(
              s"column $distinct of ${fields.map(_.kind)} is not a distinct count",
            )
    }

  private def distinctKind(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Float32 |
        ColumnKind.Utf8 | ColumnKind.Binary | ColumnKind.Uuid =>
      true
    case _ => false
