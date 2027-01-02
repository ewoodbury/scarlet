package com.ewoodbury.scarlet.sql.internal

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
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

  /** Inner join on one pair of keys. The right key is not in the result. */
  def join(left: Dataset[Row], right: Dataset[Row], leftKey: Int, rightKey: Int): Dataset[Row] =
    alike(left, right, leftKey, rightKey)((l, r, own, other) => l.joinColumns(r, own, other))

  /** Left join on one pair of keys or more. The first right key is not in the result. */
  def leftJoin(
      left: Dataset[Row],
      right: Dataset[Row],
      leftKeys: Vector[Int],
      rightKeys: Vector[Int],
  ): Dataset[Row] =
    (leftKeys, rightKeys) match
      case (l +: leftMore, r +: rightMore) if leftMore.size == rightMore.size =>
        alike(left, right, l, r) { (leftRows, rightRows, first, last) =>
          DatasetPlans(
            WideRel.join(DatasetPlans.plan(leftRows), DatasetPlans.plan(rightRows)) {
              (leftRel, rightRel) =>
                val (own, other) = (JoinKey(first, leftMore), JoinKey(last, rightMore))
                Rel.Join(leftRel, rightRel, own, other, None, outer = true)
            },
          )
        }
      case _ => throw new IllegalArgumentException("a join needs pairs of keys")

  /** Inner join on one pair of keys or more. The first right key is not in the result. */
  def joinMore(
      left: Dataset[Row],
      right: Dataset[Row],
      leftKeys: Vector[Int],
      rightKeys: Vector[Int],
  ): Dataset[Row] =
    (leftKeys, rightKeys) match
      case (l +: leftMore, r +: rightMore) if leftMore.size == rightMore.size =>
        alike(left, right, l, r) { (leftRows, rightRows, first, last) =>
          DatasetPlans(
            WideRel.join(DatasetPlans.plan(leftRows), DatasetPlans.plan(rightRows)) {
              (leftRel, rightRel) =>
                val (own, other) = (JoinKey(first, leftMore), JoinKey(last, rightMore))
                Rel.Join(leftRel, rightRel, own, other, None, outer = false)
            },
          )
        }
      case _ => throw new IllegalArgumentException("a join needs pairs of keys")

  /**
   * Joins on keys that are stored alike. An int beside a long is cast to a long, and an int or a
   * long beside a decimal to a decimal. The cast key is not in the result, and the columns keep
   * their kinds.
   */
  private def alike(left: Dataset[Row], right: Dataset[Row], leftKey: Int, rightKey: Int)(
      join: (Dataset[Row], Dataset[Row], Int, Int) => Dataset[Row],
  ): Dataset[Row] =
    val (leftFields, rightFields) = (SqlConvert.fieldsOf(left), SqlConvert.fieldsOf(right))
    val kinds = (leftFields.lift(leftKey).map(_.kind), rightFields.lift(rightKey).map(_.kind))
    val (leftCast, rightCast) = kinds match
      case (Some(a), Some(b)) => (castFor(a, b), castFor(b, a))
      case _ => (None, None)
    if leftCast.isEmpty && rightCast.isEmpty then join(left, right, leftKey, rightKey)
    else
      def side(rows: Dataset[Row], key: Int, width: Int, cast: Option[ColumnKind]) =
        cast.fold((rows, key)) { kind =>
          (compute(rows, ColumnExpr.Cast(key, kind), "key#cast"), width)
        }
      val (leftRows, own) = side(left, leftKey, leftFields.size, leftCast)
      val (rightRows, other) = side(right, rightKey, rightFields.size, rightCast)
      val joined = join(leftRows, rightRows, own, other)
      val start = leftFields.size + leftCast.size
      // The join drops the cast key when the right one was cast, and else the key itself.
      val rightKept =
        if rightCast.isEmpty then Vector.range(0, rightFields.size - 1)
        else rightFields.indices.toVector.filter(_ != rightKey)
      val names = SqlConvert.fieldsOf(joined).map(_.name)
      val kept = leftFields.indices.toVector ++ rightKept.map(start + _)
      project(joined, kept.map(at => (at, names.lift(at).getOrElse(""))))

  /** The kind that a key of kind `own` is cast to beside one of kind `other`. */
  private def castFor(own: ColumnKind, other: ColumnKind): Option[ColumnKind] =
    (own, other) match
      case (ColumnKind.Int32, ColumnKind.Int64) => Some(ColumnKind.Int64)
      case (ColumnKind.Int32, ColumnKind.Decimal(_, _)) =>
        Some(ColumnKind.Decimal(DecimalRules.Int32Precision, 0))
      case (ColumnKind.Int64, ColumnKind.Decimal(_, _)) =>
        Some(ColumnKind.Decimal(DecimalRules.MaxPrecision, 0))
      case _ => None

  def compute(rows: Dataset[Row], expr: ColumnExpr, name: String): Dataset[Row] =
    val plan = DatasetPlans.plan(rows)
    val fields = WideFields.known(plan).getOrElse {
      throw ScarletFailure.user("a computed column needs known input columns")
    }
    val kinds = Expr.columns(Expr.of(expr)).toVector.sorted.flatMap(fields.lift).map(_.kind)
    val nested = kinds.exists {
      case _: ColumnKind.Nested => true
      case _ => false
    }
    if !nested && ColumnExpr.resultKind(expr, fields).isEmpty then
      throw ScarletFailure.unsupported(
        s"${expr.productPrefix} does not apply to ${kinds.mkString(" and ")}",
      )
    val kind = ColumnExpr.checked(expr, fields, name)
    val kept = fields.zipWithIndex.map((field, ordinal) => Expr.Col(ordinal) -> field.name)
    val (rel, sources) = WideRel.of(plan)
    val built = Rel.Project(rel, kept :+ (Expr.of(expr) -> name))
    WideFields.remember(built, fields :+ ColumnField(name, kind))
    DatasetPlans(Plan.RelOp(built, sources))

  /** Every column of each row beside each element of its list `column`, as column `name`. */
  def unnest(rows: Dataset[Row], column: Int, name: String, outer: Boolean): Dataset[Row] =
    val fields = SqlConvert.fieldsOf(rows)
    val keep = fields.indices.toVector
    val opened =
      wrap(DatasetPlans.plan(rows))(rel => Rel.Unnest(rel, column, keep, outer))
    project(opened, fields.map(_.name).zipWithIndex.map(_.swap) :+ (fields.size -> name))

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
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Float32 |
          ColumnKind.Utf8 | ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time |
          ColumnKind.Binary | ColumnKind.Uuid | ColumnKind.Bool =>
        ()
      case other =>
        throw ScarletFailure.user(s"sort column ${field.name} is $other")

  def limit(rows: Dataset[Row], count: Int): Dataset[Row] =
    limit(rows, count, 0)

  def limit(rows: Dataset[Row], count: Int, skip: Int): Dataset[Row] =
    if count < 0 then throw ScarletFailure.user("requirement failed: limit must not be negative")
    if skip < 0 then throw ScarletFailure.user("requirement failed: offset must not be negative")
    wrap(DatasetPlans.plan(rows))(rel => Rel.Limit(rel, count, skip))
