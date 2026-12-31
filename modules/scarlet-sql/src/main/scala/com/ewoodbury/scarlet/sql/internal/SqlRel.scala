package com.ewoodbury.scarlet.sql.internal

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * The SQL binder's steps, built as [[Rel]] nodes without the per-step simplify [[WideRel.map]]
 * runs for Dataset builder plans. [[SqlBind]] simplifies the finished tree once, so the SQL path
 * pays that cost once instead of once per filter, project, compute, group, sort, or limit. Each
 * step mirrors the DatasetPlans method it replaces, including its validation.
 */
private[sql] object SqlRel:

  private def wrap(plan: Plan[Row])(build: Rel => Rel): Dataset[Row] =
    val (rel, sources) = WideRel.of(plan)
    DatasetPlans(Plan.RelOp(build(rel), sources))

  def filter(rows: Dataset[Row], ordinal: Int, compare: ColumnCompare): Dataset[Row] =
    wrap(DatasetPlans.plan(rows))(rel => Rel.Filter(rel, ordinal, compare))

  def project(rows: Dataset[Row], spec: Vector[(Int, String)]): Dataset[Row] =
    wrap(DatasetPlans.plan(rows))(rel =>
      Rel.Project(rel, spec.map((ordinal, name) => Expr.Col(ordinal) -> name)),
    )

  /** Left join on one pair of keys or more. The first right key is not in the result. */
  def leftJoin(
      left: Dataset[Row],
      right: Dataset[Row],
      leftKeys: Vector[Int],
      rightKeys: Vector[Int],
  ): Dataset[Row] =
    (leftKeys, rightKeys) match
      case (l +: leftMore, r +: rightMore) if leftMore.size == rightMore.size =>
        DatasetPlans(
          WideRel.join(DatasetPlans.plan(left), DatasetPlans.plan(right)) { (leftRel, rightRel) =>
            val (own, other) = (JoinKey(l, leftMore), JoinKey(r, rightMore))
            Rel.Join(leftRel, rightRel, own, other, None, outer = true)
          },
        )
      case _ => throw new IllegalArgumentException("a join needs pairs of keys")

  def compute(rows: Dataset[Row], expr: ColumnExpr, name: String): Dataset[Row] =
    val plan = DatasetPlans.plan(rows)
    val fields = WideFields.known(plan).getOrElse {
      throw ScarletFailure.user("a computed column needs known input columns")
    }
    val kind = ColumnExpr.checked(expr, fields, name)
    val kept = fields.zipWithIndex.map((field, ordinal) => Expr.Col(ordinal) -> field.name)
    val (rel, sources) = WideRel.of(plan)
    val built = Rel.Project(rel, kept :+ (Expr.of(expr) -> name))
    WideFields.remember(built, fields :+ ColumnField(name, kind))
    DatasetPlans(Plan.RelOp(built, sources))

  def group(rows: Dataset[Row], keys: Vector[Int], measures: Vector[Measure]): Dataset[Row] =
    val plan = DatasetPlans.plan(rows)
    if keys.distinct.size != keys.size then
      throw ScarletFailure.user("group keys must be different columns")
    WideFields.known(plan).foreach { fields =>
      if GroupShape.output(fields, keys, measures).isEmpty then
        throw ScarletFailure.user(s"columns $keys of ${fields.map(_.kind)} do not group")
    }
    wrap(plan)(rel => Rel.Aggregate(rel, keys, measures))

  def groupOne(rows: Dataset[Row], key: Int, measure: Int): Dataset[Row] =
    group(rows, Vector(key), bundle(measure))

  private def bundle(measure: Int): Vector[Measure] =
    Vector(Measure.Sum(measure), Measure.Min(measure), Measure.Max(measure))

  def sort(
      rows: Dataset[Row],
      ordinal: Int,
      descending: Boolean,
      second: Option[Int] = None,
  ): Dataset[Row] =
    val plan = DatasetPlans.plan(rows)
    val fields = WideFields.known(plan).getOrElse {
      throw ScarletFailure.user("sort needs a wide schema")
    }
    acceptSort(fields, ordinal)
    second.foreach(next => acceptSort(fields, next))
    val keys = second match
      case Some(next) => Vector(SortKey(ordinal, descending), SortKey(next, descending = false))
      case None => Vector(SortKey(ordinal, descending))
    wrap(plan)(rel => Rel.Sort(rel, keys))

  private def acceptSort(fields: Vector[ColumnField], ordinal: Int): Unit =
    val field = fields.lift(ordinal).getOrElse {
      throw ScarletFailure.user(s"column $ordinal outside width ${fields.size}")
    }
    field.kind match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Date |
          ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
        ()
      case other =>
        throw ScarletFailure.user(s"sort column ${field.name} is $other")

  def limit(rows: Dataset[Row], count: Int): Dataset[Row] =
    limit(rows, count, 0)

  def limit(rows: Dataset[Row], count: Int, skip: Int): Dataset[Row] =
    if count < 0 then throw ScarletFailure.user("requirement failed: limit must not be negative")
    if skip < 0 then throw ScarletFailure.user("requirement failed: offset must not be negative")
    wrap(DatasetPlans.plan(rows))(rel => Rel.Limit(rel, count, skip))
