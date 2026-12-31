package com.ewoodbury.scarlet.sql.internal

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.Expression
import net.sf.jsqlparser.expression.operators.relational.{ExistsExpression, NotEqualsTo}
import net.sf.jsqlparser.schema.Column
import net.sf.jsqlparser.statement.select.*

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

  /**
   * Exists keeps each outer row whose key is in the inner rows. The inner key is one group, so a
   * repeated match does not multiply the outer row. One `<>` of another outer column uses the
   * distinct inner values and still emits each outer row once. An exists with no outer reference
   * is a constant, decided by [[constant]].
   */
  def existsFrame(
      exists: ExistsExpression,
      frame: SqlConvert.Frame,
      negated: Boolean,
  ): SqlConvert.Frame =
    val reject = exists.isNot != negated
    val right = exists.getRightExpression
    if right == null then SqlConvert.unsupported(exists)
    val plain = SqlConvert.unwrap(right) match
      case select: ParenthesedSelect =>
        val body = select.getPlainSelect
        if body == null then SqlConvert.unsupported(select) else body
      case other => SqlConvert.unsupported(other)
    if plain.getDistinct != null then SqlConvert.unsupported(plain.getDistinct)
    val joins = plain.getJoins
    val joined = joins != null && !joins.isEmpty && joins.asScala.forall(SqlCommaLink.commaJoin)
    if joins != null && !joins.isEmpty && !joined then SqlConvert.unsupported(joins.get(0))
    if plain.getGroupBy != null then SqlConvert.unsupported(plain.getGroupBy)
    if plain.getHaving != null then SqlConvert.unsupported(plain.getHaving)
    val ordering = plain.getOrderByElements
    if ordering != null && !ordering.isEmpty then SqlConvert.unsupported(ordering.get(0))
    if plain.getLimit != null then SqlConvert.unsupported(plain.getLimit)
    SqlClauses.refuseTail(plain)
    val from = plain.getFromItem
    if from == null then SqlConvert.unsupported(plain)
    val inner =
      if joined then SqlSubquery.joinedExists(plain, frame)
      else SqlConvert.bind(frame.tables, from)
    if SqlConvert.itemsOf(plain).exists(item => SqlConvert.aggregate(item).isDefined) then
      throw ScarletFailure.user("exists does not aggregate")
    val (links, local, extra) =
      if plain.getWhere == null then
        (Vector.empty[(Int, Int)], Vector.empty[Expression], Option.empty[(Int, Int)])
      else split(plain.getWhere, frame, inner)
    val filtered =
      if joined then inner
      else
        local.foldLeft(inner) { (current, part) =>
          if SqlSubquery.nested(part) then
            throw ScarletFailure.unsupported("a nested subquery is not supported")
          SqlPred.predicate(part, current)
        }
    if links.isEmpty && extra.isEmpty then constant(frame, filtered, reject)
    else
      val (outerKey, innerKey) = links match
        case Vector((outerOrdinal, innerOrdinal)) => (outerOrdinal, innerOrdinal)
        case _ => throw ScarletFailure.user("exists needs one outer column")
      SqlFrom.requireJoinKey(
        SqlConvert.kindAt(frame, outerKey),
        SqlConvert.kindAt(inner, innerKey),
      )
      extra match
        case Some((outerValue, innerValue)) =>
          keep(frame, filtered, outerKey, innerKey, outerValue, innerValue, reject)
        case None =>
          val keyName = SqlConvert.schema(inner).lift(innerKey).map(_.name).getOrElse("k")
          val grouped = SqlRel.groupOne(filtered.rows, innerKey, innerKey)
          if reject then
            val countName = if keyName.equalsIgnoreCase("partner") then "matched" else "partner"
            val built = SqlRel.project(grouped, Vector((0, keyName), (1, countName)))
            SqlSubquery.unmatched(frame, built, outerKey, keepNullOuter = true)
          else
            val built = SqlRel.project(grouped, Vector((0, keyName)))
            frame.copy(rows = SqlRel.join(frame.rows, built, outerKey, 0))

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
      if reject then SqlRel.leftJoin(frame.rows, grouped, Vector(outerKey), Vector(0))
      else SqlRel.join(frame.rows, grouped, outerKey, 0)
    val width = SqlConvert.schema(frame).size
    val decided = decide(joined, width, outerValue)
    val hitAt = width + 10
    val kept =
      if reject then absent(decided, hitAt, width + 3)
      else decided.filterColumn(hitAt, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
    // A left join keeps null-key outer rows as unmatched, so reject needs no extra union.
    frame.copy(rows = restore(kept, frame))

  /**
   * An exists with no outer reference is a constant: it is true for every outer row when the
   * filtered inner result is not empty, and false for every outer row when it is empty. A constant
   * key groups the inner result to one row exactly when it is not empty. An inner join on that key
   * keeps every outer row in the first case and none in the second; a left join with a null test
   * keeps the outer rows only when the marker is absent.
   */
  def constant(
      frame: SqlConvert.Frame,
      filtered: SqlConvert.Frame,
      reject: Boolean,
  ): SqlConvert.Frame =
    val width = SqlConvert.schema(frame).size
    val innerWidth = SqlConvert.fieldsOf(filtered.rows).size
    val withConst =
      SqlRel.compute(
        frame.rows,
        ColumnExpr.Lit(ColumnLiteral.Int64(1L)),
        "scarletExistsConst",
      )
    val innerConst =
      SqlRel.compute(
        filtered.rows,
        ColumnExpr.Lit(ColumnLiteral.Int64(1L)),
        "scarletExistsConst",
      )
    val grouped = SqlRel.groupOne(innerConst, innerWidth, innerWidth)
    val hit =
      SqlRel.project(grouped, Vector((0, "scarletExistsHitKey"), (1, "scarletExistsHit")))
    val kept =
      if reject then
        val joined = SqlRel.leftJoin(withConst, hit, Vector(width), Vector(0))
        val flagged =
          SqlRel.compute(joined, ColumnExpr.IsNull(width + 1), "scarletExistsAbsent")
        SqlRel.filter(
          flagged,
          SqlConvert.fieldsOf(joined).size,
          ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)),
        )
      else SqlRel.join(withConst, hit, width, 0)
    frame.copy(rows = SqlRel.project(kept, SqlConvert.identitySpec(SqlConvert.schema(frame))))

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
