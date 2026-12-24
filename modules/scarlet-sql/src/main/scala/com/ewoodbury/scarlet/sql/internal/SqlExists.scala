package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.Expression
import net.sf.jsqlparser.expression.operators.relational.NotEqualsTo
import net.sf.jsqlparser.schema.Column

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Exists with one equi-join key and one outer inequality.
 *
 * Nulls are skipped by distinct and min, so a null inner value does not satisfy `<>`. More than
 * one distinct value matches every present outer value. A null outer value matches nothing,
 * because `<>` of null is not true. One distinct value matches only when it differs. The group has
 * one row per key, so a repeated inner match does not multiply the outer row. Not exists keeps
 * every other outer row, including a null outer value.
 */
private[sql] object SqlExists:

  private val oneName: String = "scarletExistsOne"
  private val manyName: String = "scarletExistsMany"
  private val singleName: String = "scarletExistsSingle"
  private val diffName: String = "scarletExistsDiff"
  private val selfName: String = "scarletExistsSelf"
  private val liveName: String = "scarletExistsLive"
  private val otherName: String = "scarletExistsOther"
  private val hitName: String = "scarletExistsHit"
  private val markName: String = "scarletExistsMark"

  def split(
      where: Expression,
      frame: SqlConvert.Frame,
      inner: SqlConvert.Frame,
  ): (Vector[(Int, Int)], Vector[Expression], Option[(Int, Int)]) =
    SqlFrom
      .conjuncts(where)
      .foldLeft(
        (Vector.empty[(Int, Int)], Vector.empty[Expression], Option.empty[(Int, Int)]),
      ) { case ((found, rest, extra), part) =>
        SqlFrom.equiLink(part, frame, inner) match
          case Some(pair) => (found :+ pair, rest, extra)
          case None =>
            sides(part, frame, inner) match
              case Some(pair) =>
                extra match
                  case Some(_) =>
                    throw ScarletFailure.user("exists needs one outer column")
                  case None => (found, rest, Some(pair))
              case None =>
                if SqlFrom.mentionsOuter(part, frame) then
                  throw ScarletFailure.user("exists needs one outer column")
                else (found, rest :+ part, extra)
      }

  def keep(
      frame: SqlConvert.Frame,
      filtered: SqlConvert.Frame,
      outerKey: Int,
      innerKey: Int,
      outerValue: Int,
      innerValue: Int,
      reject: Boolean,
  ): SqlConvert.Frame =
    val outerKind = SqlConvert.kindAt(frame, outerValue)
    val innerKind = SqlConvert.kindAt(filtered, innerValue)
    if !sameKind(outerKind, innerKind) then
      throw ScarletFailure.user(
        "exists inequality needs the same int, long, or string kind",
      )
    val grouped = filtered.rows.groupColumns(
      Vector(innerKey),
      Vector(Measure.Distinct(innerValue), Measure.Min(innerValue)),
    )
    val joined =
      if reject then frame.rows.leftJoinColumns(grouped, outerKey, 0)
      else frame.rows.joinColumns(grouped, outerKey, 0)
    val width = SqlConvert.schema(frame).size
    val decided = decide(joined, width, outerValue)
    val hitAt = width + 10
    val kept =
      if reject then absent(decided, hitAt, width + 3)
      else decided.filterColumn(hitAt, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
    val restored = restore(kept, frame)
    val rows =
      if reject then restored.union(SqlSubquery.nullOuterRows(frame, outerKey))
      else restored
    frame.copy(rows = rows)

  /** Outer ordinal, then inner ordinal, for one `<>` across the exists boundary. */
  private def sides(
      expr: Expression,
      outer: SqlConvert.Frame,
      inner: SqlConvert.Frame,
  ): Option[(Int, Int)] =
    SqlConvert.unwrap(expr) match
      case ne: NotEqualsTo =>
        (SqlConvert.unwrap(ne.getLeftExpression), SqlConvert.unwrap(ne.getRightExpression)) match
          case (left: Column, right: Column) => pair(left, right, outer, inner)
          case _ => None
      case _ => None

  private def pair(
      left: Column,
      right: Column,
      outer: SqlConvert.Frame,
      inner: SqlConvert.Frame,
  ): Option[(Int, Int)] =
    val leftOuter = SqlFrom.owned(outer, left)
    val rightOuter = SqlFrom.owned(outer, right)
    val leftInner = SqlFrom.owned(inner, left)
    val rightInner = SqlFrom.owned(inner, right)
    (leftOuter, rightInner, rightOuter, leftInner) match
      case (Some(outerCol), Some(innerCol), None, None) => Some((outerCol, innerCol))
      case (None, None, Some(outerCol), Some(innerCol)) => Some((outerCol, innerCol))
      case _ =>
        val shared = (leftOuter.isDefined && leftInner.isDefined) ||
          (rightOuter.isDefined && rightInner.isDefined)
        if shared then
          val name = Option(left.getColumnName).getOrElse(right.getColumnName)
          throw ScarletFailure.user(s"column $name is on both sides of the exists")
        else None

  private def sameKind(left: ColumnKind, right: ColumnKind): Boolean = (left, right) match
    case (ColumnKind.Int32, ColumnKind.Int32) => true
    case (ColumnKind.Int64, ColumnKind.Int64) => true
    case (ColumnKind.Utf8, ColumnKind.Utf8) => true
    case _ => false

  /**
   * Appends a bool that is true when another inner value exists. Grouped columns are the count,
   * the distinct count, and the min. `outer = outer` is true when that value is present and null
   * when it is not. The many-distinct arm is that test AND `many`, so a null outer value stays
   * unknown instead of becoming true.
   */
  private def decide(
      joined: Dataset[Row],
      width: Int,
      outerValue: Int,
  ): Dataset[Row] =
    val distinctAt = width + 1
    val minAt = width + 2
    val oneAt = width + 3
    val manyAt = width + 4
    val singleAt = width + 5
    val diffAt = width + 6
    val selfAt = width + 7
    val liveAt = width + 8
    val otherAt = width + 9
    val withOne = joined.compute(ColumnExpr.Lit(ColumnLiteral.Int64(1L)), oneName)
    val withMany = withOne.compute(ColumnExpr.Compare(CompareOp.Gt, distinctAt, oneAt), manyName)
    val withSingle =
      withMany.compute(ColumnExpr.Compare(CompareOp.Eq, distinctAt, oneAt), singleName)
    val withDiff =
      withSingle.compute(ColumnExpr.Compare(CompareOp.Ne, outerValue, minAt), diffName)
    val withSelf =
      withDiff.compute(ColumnExpr.Compare(CompareOp.Eq, outerValue, outerValue), selfName)
    val withLive = withSelf.compute(ColumnExpr.And(manyAt, selfAt), liveName)
    val withOther = withLive.compute(ColumnExpr.And(singleAt, diffAt), otherName)
    withOther.compute(ColumnExpr.Or(liveAt, otherAt), hitName)

  /**
   * A true hit becomes a present mark. False and null stay null, and the absence compare keeps
   * those rows.
   */
  private def absent(
      decided: Dataset[Row],
      hitAt: Int,
      oneAt: Int,
  ): Dataset[Row] =
    val marked = decided.compute(ColumnExpr.Case(hitAt, Some(oneAt), None), markName)
    marked.filterColumn(hitAt + 1, ColumnCompare(CompareOp.Ne, ColumnLiteral.Bool(false)))

  private def restore(
      rows: Dataset[Row],
      frame: SqlConvert.Frame,
  ): Dataset[Row] =
    val fields = SqlConvert.schema(frame)
    val names = fields.map(_.name)
    if names.distinct.size != names.size then
      throw ScarletFailure.user("exists inequality needs unique column names")
    val spec = SqlConvert.identitySpec(fields)
    rows.projectColumns(spec)
