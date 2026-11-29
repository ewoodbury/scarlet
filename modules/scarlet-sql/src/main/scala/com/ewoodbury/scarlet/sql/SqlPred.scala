package com.ewoodbury.scarlet.sql

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.conditional.{AndExpression, OrExpression}
import net.sf.jsqlparser.expression.operators.relational.*
import net.sf.jsqlparser.statement.select.*

import com.ewoodbury.scarlet.core.*

/**
 * A WHERE clause. Comparisons, `BETWEEN`, and `LIKE` combine with AND, OR, and NOT.
 *
 * A scalar subquery becomes the one value it returns. A correlated sum, min, max, or average is
 * the grouped inner side joined back. Anything else names its node. A lone `LIKE` stays a column
 * filter. `BETWEEN` is the two inclusive compares.
 */
private object SqlPred:

  private[sql] def predicate(expr: Expression, frame: SqlConvert.Frame): SqlConvert.Frame =
    SqlConvert.unwrap(expr) match
      case and: AndExpression =>
        predicate(and.getRightExpression, predicate(and.getLeftExpression, frame))
      case or: OrExpression =>
        val (built, ordinal) = boolExpr(or, frame)
        built.filter(ordinal, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
      case not: NotExpression => negate(not.getExpression, frame)
      case exists: ExistsExpression => SqlFrom.existsFrame(exists, frame, negated = false)
      case other => compare(other, frame)

  private def negate(expr: Expression, frame: SqlConvert.Frame): SqlConvert.Frame =
    SqlConvert.unwrap(expr) match
      case eq: EqualsTo =>
        wideOrBool(CompareOp.Ne, eq.getLeftExpression, eq.getRightExpression, frame)
      case ne: NotEqualsTo =>
        wideOrBool(CompareOp.Eq, ne.getLeftExpression, ne.getRightExpression, frame)
      case gt: GreaterThan =>
        wideOrBool(CompareOp.Le, gt.getLeftExpression, gt.getRightExpression, frame)
      case ge: GreaterThanEquals =>
        wideOrBool(CompareOp.Lt, ge.getLeftExpression, ge.getRightExpression, frame)
      case lt: MinorThan =>
        wideOrBool(CompareOp.Ge, lt.getLeftExpression, lt.getRightExpression, frame)
      case le: MinorThanEquals =>
        wideOrBool(CompareOp.Gt, le.getLeftExpression, le.getRightExpression, frame)
      case like: LikeExpression =>
        val flipped = if like.isNot then CompareOp.Like else CompareOp.Unlike
        likeFrame(flipped, like, frame)
      case between: Between => SqlBetween.predicate(between, frame, outerNot = true)
      case exists: ExistsExpression => SqlFrom.existsFrame(exists, frame, negated = true)
      case other =>
        val (built, ordinal) = boolExpr(other, frame)
        val (negated, column) = built.bind(ColumnExpr.Not(ordinal))
        negated.filter(column, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))

  private def compare(expr: Expression, frame: SqlConvert.Frame): SqlConvert.Frame =
    SqlConvert.unwrap(expr) match
      case eq: EqualsTo =>
        wideOrBool(CompareOp.Eq, eq.getLeftExpression, eq.getRightExpression, frame)
      case ne: NotEqualsTo =>
        wideOrBool(CompareOp.Ne, ne.getLeftExpression, ne.getRightExpression, frame)
      case gt: GreaterThan =>
        wideOrBool(CompareOp.Gt, gt.getLeftExpression, gt.getRightExpression, frame)
      case ge: GreaterThanEquals =>
        wideOrBool(CompareOp.Ge, ge.getLeftExpression, ge.getRightExpression, frame)
      case lt: MinorThan =>
        wideOrBool(CompareOp.Lt, lt.getLeftExpression, lt.getRightExpression, frame)
      case le: MinorThanEquals =>
        wideOrBool(CompareOp.Le, le.getLeftExpression, le.getRightExpression, frame)
      case like: LikeExpression =>
        val op = if like.isNot then CompareOp.Unlike else CompareOp.Like
        likeFrame(op, like, frame)
      case in: InExpression => SqlIn.predicate(in, frame)
      case between: Between => SqlBetween.predicate(between, frame, outerNot = false)
      case other => SqlConvert.unsupported(other)

  private def likeFrame(
      op: CompareOp,
      like: LikeExpression,
      frame: SqlConvert.Frame,
  ): SqlConvert.Frame =
    refuseLike(like)
    wideOrBool(op, like.getLeftExpression, like.getRightExpression, frame)

  /** A boolean `LIKE`. AND, OR, NOT, and a searched case share this compare. */
  private def likeBool(
      like: LikeExpression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    compareBool(likeOp(like), like.getLeftExpression, like.getRightExpression, frame)

  private def likeOp(like: LikeExpression): CompareOp =
    refuseLike(like)
    if like.isNot then CompareOp.Unlike else CompareOp.Like

  private def refuseLike(like: LikeExpression): Unit =
    if like.getEscape != null || like.isCaseInsensitive || like.isUseBinary then
      SqlConvert.unsupported(like)
    if like.getLikeKeyWord != LikeExpression.KeyWord.LIKE then SqlConvert.unsupported(like)

  private def wideOrBool(
      op: CompareOp,
      left: Expression,
      right: Expression,
      frame: SqlConvert.Frame,
  ): SqlConvert.Frame =
    wideCompare(op, left, right, frame).getOrElse {
      val (built, ordinal) = compareBool(op, left, right, frame)
      built.filter(ordinal, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
    }

  private def wideCompare(
      op: CompareOp,
      left: Expression,
      right: Expression,
      frame: SqlConvert.Frame,
  ): Option[SqlConvert.Frame] =
    SqlConvert.plainColumn(left, frame) match
      case Some(ordinal) =>
        minOn(op, right, frame, ordinal).orElse {
          comparedLiteral(right, SqlConvert.kindAt(frame, ordinal), frame).map { literal =>
            frame.filter(ordinal, ColumnCompare(op, literal))
          }
        }
      case None =>
        SqlConvert.plainColumn(right, frame).flatMap { ordinal =>
          minOn(reflect(op), left, frame, ordinal).orElse {
            comparedLiteral(left, SqlConvert.kindAt(frame, ordinal), frame).map { literal =>
              frame.filter(ordinal, ColumnCompare(reflect(op), literal))
            }
          }
        }

  /** A correlated sum, min, max, or average. Every other shape stays a literal. */
  private def minOn(
      op: CompareOp,
      expr: Expression,
      frame: SqlConvert.Frame,
      ordinal: Int,
  ): Option[SqlConvert.Frame] =
    MinMatch(expr, frame, ordinal, op)

  /** A literal, or the one value of an uncorrelated scalar subquery. */
  private def comparedLiteral(
      expr: Expression,
      kind: ColumnKind,
      frame: SqlConvert.Frame,
  ): Option[ColumnLiteral] =
    SqlExpr.typedLiteral(expr, kind).orElse(scalarLiteral(expr, kind, frame))

  private def scalarLiteral(
      expr: Expression,
      kind: ColumnKind,
      frame: SqlConvert.Frame,
  ): Option[ColumnLiteral] = SqlConvert.unwrap(expr) match
    case select: ParenthesedSelect => Some(SqlExpr.literalFor(scalarValue(select, frame), kind))
    case _ => None

  private def scalarValue(select: ParenthesedSelect, outer: SqlConvert.Frame): Long =
    val plain = select.getPlainSelect
    if plain == null then SqlConvert.unsupported(select)
    else if correlated(plain, outer) then
      throw new IllegalArgumentException("a correlated subquery is not supported")
    else
      SqlConvert.convert(plain, outer.tables) match
        case SqlResult.Value(result, _) => result
        case SqlResult.Rows(_) =>
          throw new IllegalArgumentException("a scalar subquery must be one aggregate")

  /**
   * An outer column that the inner query does not own. A join is that pattern too. A derived from
   * cannot see the outer row, so it is not correlated.
   */
  private def correlated(plain: PlainSelect, outer: SqlConvert.Frame): Boolean =
    val from = plain.getFromItem
    val joins = plain.getJoins
    if from == null then false
    else if joins != null && !joins.isEmpty then true
    else if derivedFrom(from) then false
    else
      val inner = SqlConvert.bind(outer.tables, from)
      val selected = SqlConvert.itemsOf(plain).flatMap { item =>
        val expression = item.getExpression
        if expression == null then Nil else SqlFrom.columnsIn(expression)
      }
      val columns =
        SqlFrom.columnsIn(plain.getWhere) ++ SqlFrom.columnsIn(plain.getHaving) ++ selected
      columns.exists(column =>
        SqlFrom.owned(outer, column).isDefined && SqlFrom.owned(inner, column).isEmpty,
      )

  private def derivedFrom(from: FromItem): Boolean = from match
    case _: ParenthesedSelect => true
    case _ => false

  /** A constant on the left is the same compare with the column on the left. */
  private def reflect(op: CompareOp): CompareOp = op match
    case CompareOp.Gt => CompareOp.Lt
    case CompareOp.Ge => CompareOp.Le
    case CompareOp.Lt => CompareOp.Gt
    case CompareOp.Le => CompareOp.Ge
    case CompareOp.Eq => CompareOp.Eq
    case CompareOp.Ne => CompareOp.Ne
    case CompareOp.Like | CompareOp.Unlike =>
      throw new IllegalArgumentException("a pattern is not ordered")

  /** A boolean column. Comparisons, `BETWEEN`, `LIKE`, AND, OR, and NOT. */
  private[sql] def condition(expr: Expression, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.unwrap(expr) match
      case like: LikeExpression => likeBool(like, frame)
      case other => boolExpr(other, frame)

  private def boolExpr(expr: Expression, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.unwrap(expr) match
      case and: AndExpression =>
        val (leftFrame, left) = boolExpr(and.getLeftExpression, frame)
        val (rightFrame, right) = boolExpr(and.getRightExpression, leftFrame)
        rightFrame.bind(ColumnExpr.And(left, right))
      case or: OrExpression =>
        val (leftFrame, left) = boolExpr(or.getLeftExpression, frame)
        val (rightFrame, right) = boolExpr(or.getRightExpression, leftFrame)
        rightFrame.bind(ColumnExpr.Or(left, right))
      case not: NotExpression =>
        SqlConvert.unwrap(not.getExpression) match
          case between: Between => SqlBetween.asBool(between, frame, outerNot = true)
          case _ =>
            val (inner, ordinal) = boolExpr(not.getExpression, frame)
            inner.bind(ColumnExpr.Not(ordinal))
      case like: LikeExpression => likeBool(like, frame)
      case eq: EqualsTo =>
        compareBool(CompareOp.Eq, eq.getLeftExpression, eq.getRightExpression, frame)
      case ne: NotEqualsTo =>
        compareBool(CompareOp.Ne, ne.getLeftExpression, ne.getRightExpression, frame)
      case gt: GreaterThan =>
        compareBool(CompareOp.Gt, gt.getLeftExpression, gt.getRightExpression, frame)
      case ge: GreaterThanEquals =>
        compareBool(CompareOp.Ge, ge.getLeftExpression, ge.getRightExpression, frame)
      case lt: MinorThan =>
        compareBool(CompareOp.Lt, lt.getLeftExpression, lt.getRightExpression, frame)
      case le: MinorThanEquals =>
        compareBool(CompareOp.Le, le.getLeftExpression, le.getRightExpression, frame)
      case in: InExpression => SqlIn.asBool(in, frame)
      case between: Between => SqlBetween.asBool(between, frame, outerNot = false)
      case other => SqlConvert.unsupported(other)

  private def compareBool(
      op: CompareOp,
      left: Expression,
      right: Expression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    val (leftFrame, leftOrdinal) = compareSide(left, right, frame)
    val (rightFrame, rightOrdinal) = compareSide(right, left, leftFrame)
    rightFrame.bind(ColumnExpr.Compare(op, leftOrdinal, rightOrdinal))

  /**
   * A string beside a string column stays text, including a date-shaped literal. Any other string
   * keeps the date literal path, so a non-date still names its node.
   */
  private def compareSide(
      expr: Expression,
      peer: Expression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    SqlConvert.unwrap(expr) match
      case value: StringValue if textPeer(peer, frame) =>
        val text = value.getValue
        if text == null then SqlConvert.unsupported(value)
        frame.bind(ColumnExpr.Lit(ColumnLiteral.Utf8(text)))
      case _ => SqlExpr.side(expr, frame)

  private def textPeer(peer: Expression, frame: SqlConvert.Frame): Boolean =
    SqlConvert.plainColumn(peer, frame).exists { ordinal =>
      SqlConvert.kindAt(frame, ordinal) == ColumnKind.Utf8
    }
