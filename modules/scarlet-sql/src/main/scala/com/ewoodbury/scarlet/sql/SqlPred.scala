package com.ewoodbury.scarlet.sql

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.conditional.{AndExpression, OrExpression}
import net.sf.jsqlparser.expression.operators.relational.*

import com.ewoodbury.scarlet.core.*

/**
 * A WHERE clause. Comparisons, `BETWEEN`, `LIKE`, and `ILIKE` combine with AND, OR, and NOT.
 *
 * A scalar subquery becomes the one value it returns. A decimal or float cell keeps its kind. A
 * correlated sum, min, max, or average is the grouped inner side joined back. An equality
 * correlation joins that key. Anything else names its node. A lone `LIKE` stays a column filter.
 * `ILIKE` lowers both sides with [[TextRule]] and reuses the `LIKE` compare. `BETWEEN` is the two
 * inclusive compares. `IS NULL` and `IS NOT NULL` are a bool that is never unknown: a null input
 * is true for `IS NULL` and false for `IS NOT NULL`.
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
      case _: JdbcParameter =>
        throw ScarletFailure.unsupported("a sql parameter is not supported in a WHERE condition")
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
      case isNull: IsNullExpression =>
        val (built, ordinal) = isNullOf(isNull, frame)
        built.filter(ordinal, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
      case function: Function if boolFunction(function) =>
        val (built, ordinal) = SqlExpr.side(function, frame)
        built.filter(ordinal, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
      case _: JdbcParameter =>
        throw ScarletFailure.unsupported("a sql parameter is not supported in a WHERE comparison")
      case other => SqlConvert.unsupported(other)

  private def likeFrame(
      op: CompareOp,
      like: LikeExpression,
      frame: SqlConvert.Frame,
  ): SqlConvert.Frame =
    refuseLike(like)
    if insensitive(like) then
      val (built, ordinal) = ilikeBool(op, like, frame)
      built.filter(ordinal, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
    else wideOrBool(op, like.getLeftExpression, like.getRightExpression, frame)

  /** A boolean `LIKE` or `ILIKE`. AND, OR, NOT, and a searched case share this compare. */
  private def likeBool(
      like: LikeExpression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    val op = likeOp(like)
    if insensitive(like) then ilikeBool(op, like, frame)
    else compareBool(op, like.getLeftExpression, like.getRightExpression, frame)

  private def likeOp(like: LikeExpression): CompareOp =
    refuseLike(like)
    if like.isNot then CompareOp.Unlike else CompareOp.Like

  private def refuseLike(like: LikeExpression): Unit =
    if like.getEscape != null || like.isUseBinary then SqlConvert.unsupported(like)
    if !insensitive(like) && like.getLikeKeyWord != LikeExpression.KeyWord.LIKE then
      SqlConvert.unsupported(like)

  private def insensitive(like: LikeExpression): Boolean =
    like.getLikeKeyWord == LikeExpression.KeyWord.ILIKE

  private def ilikeBool(
      op: CompareOp,
      like: LikeExpression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    val (leftFrame, left) = lowerText(like.getLeftExpression, frame)
    val (rightFrame, right) = lowerText(like.getRightExpression, leftFrame)
    rightFrame.bind(ColumnExpr.Compare(op, left, right))

  private def lowerText(expr: Expression, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.unwrap(expr) match
      case _: NullValue => SqlString.nullText(frame)
      case other =>
        val (placed, ordinal) = SqlString.sideText(other, frame)
        SqlConvert.kindAt(placed, ordinal) match
          case ColumnKind.Utf8 => placed.bind(ColumnExpr.Lower(ordinal))
          case otherKind =>
            throw ScarletFailure.unsupported(s"ilike of $otherKind is not supported")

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
          literalFrame(op, right, frame, ordinal)
        }
      case None =>
        SqlConvert.plainColumn(right, frame).flatMap { ordinal =>
          minOn(SqlFrom.reflect(op), left, frame, ordinal).orElse {
            literalFrame(SqlFrom.reflect(op), left, frame, ordinal)
          }
        }

  /** A typed literal, an uncorrelated scalar, or an equality-correlated scalar. */
  private def literalFrame(
      op: CompareOp,
      expr: Expression,
      frame: SqlConvert.Frame,
      ordinal: Int,
  ): Option[SqlConvert.Frame] =
    val kind = SqlConvert.kindAt(frame, ordinal)
    if SqlParams.isNull(expr) then Some(dropUnknown(frame))
    else
      SqlExpr.typedLiteral(expr, kind) match
        case Some(literal) => Some(frame.filter(ordinal, ColumnCompare(op, literal)))
        case None =>
          SqlCorrelate.compare(expr, frame, ordinal, op).orElse {
            SqlScalar
              .found(expr, frame, kind)
              .map(found => SqlScalar.apply(frame, ordinal, op, found))
          }

  /** A correlated sum, min, max, or average. Every other shape stays a literal. */
  private def minOn(
      op: CompareOp,
      expr: Expression,
      frame: SqlConvert.Frame,
      ordinal: Int,
  ): Option[SqlConvert.Frame] =
    MinMatch(expr, frame, ordinal, op)

  /** A boolean column. Comparisons, `BETWEEN`, `LIKE`, `ILIKE`, AND, OR, and NOT. */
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
      case isNull: IsNullExpression => isNullOf(isNull, frame)
      case function: Function if boolFunction(function) => SqlExpr.side(function, frame)
      case _: JdbcParameter =>
        throw ScarletFailure.unsupported("a sql parameter is not supported as a boolean condition")
      case other => SqlConvert.unsupported(other)

  private def boolFunction(function: Function): Boolean =
    SqlTextCall.boolean(function)

  private[sql] def isNullOf(
      isNull: IsNullExpression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    val inner = isNull.getLeftExpression
    if inner == null then SqlConvert.unsupported(isNull)
    val (placed, ordinal) = SqlExpr.side(inner, frame)
    val (flagged, flag) = placed.bind(ColumnExpr.IsNull(ordinal))
    if isNull.isNot then flagged.bind(ColumnExpr.Not(flag)) else (flagged, flag)

  private def compareBool(
      op: CompareOp,
      left: Expression,
      right: Expression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    if SqlParams.isNull(left) || SqlParams.isNull(right) then SqlParams.unknownBool(frame)
    else
      val (leftFrame, leftOrdinal) = compareSide(left, right, frame)
      val (rightFrame, rightOrdinal) = compareSide(right, left, leftFrame)
      rightFrame.bind(ColumnExpr.Compare(op, leftOrdinal, rightOrdinal))

  /**
   * A string beside a string column stays text, including a date-shaped literal. A canonical uuid
   * string beside a uuid column is a [[ColumnLiteral.Uuid]]. A date, timestamp, or time literal
   * beside a temporal column stays in that kind. Any other string keeps the date literal path, so
   * a non-date still names its node.
   */
  private def compareSide(
      expr: Expression,
      peer: Expression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    SqlConvert.unwrap(expr) match
      case parameter: JdbcParameter => SqlParams.place(parameter, peer, frame)
      case value: StringValue if textPeer(peer, frame) =>
        val text = value.getValue
        if text == null then SqlConvert.unsupported(value)
        frame.bind(ColumnExpr.Lit(ColumnLiteral.Utf8(text)))
      case _ =>
        typedFloat32(expr, peer, frame)
          .orElse(typedUuid(expr, peer, frame))
          .orElse(typedTemporal(expr, peer, frame)) match
          case Some(literal) => frame.bind(ColumnExpr.Lit(literal))
          case None => SqlExpr.side(expr, frame)

  /** A numeric literal beside a Float32 column. The compare stays in Float32. */
  private def typedFloat32(
      expr: Expression,
      peer: Expression,
      frame: SqlConvert.Frame,
  ): Option[ColumnLiteral] =
    SqlConvert.plainColumn(peer, frame) match
      case Some(ordinal) if SqlConvert.kindAt(frame, ordinal) == ColumnKind.Float32 =>
        SqlExpr.typedLiteral(expr, ColumnKind.Float32).filter(_.kind == ColumnKind.Float32)
      case _ => None

  /**
   * A canonical uuid string beside a uuid column stays in Uuid; a malformed one names its text.
   */
  private def typedUuid(
      expr: Expression,
      peer: Expression,
      frame: SqlConvert.Frame,
  ): Option[ColumnLiteral] =
    SqlConvert.plainColumn(peer, frame) match
      case Some(ordinal) if SqlConvert.kindAt(frame, ordinal) == ColumnKind.Uuid =>
        SqlConvert.unwrap(expr) match
          case value: StringValue =>
            if value.getValue == null then SqlConvert.unsupported(value)
            else SqlExpr.typedLiteral(value, ColumnKind.Uuid)
          case _: JdbcParameter => SqlExpr.typedLiteral(expr, ColumnKind.Uuid)
          case _ => None
      case _ => None

  /**
   * A date, timestamp, or time literal beside a date, timestamp, or time column. The compare stays
   * in that kind. A numeric literal beside a temporal column is left to the old path, which
   * refuses it.
   */
  private def typedTemporal(
      expr: Expression,
      peer: Expression,
      frame: SqlConvert.Frame,
  ): Option[ColumnLiteral] =
    SqlConvert.plainColumn(peer, frame).flatMap { ordinal =>
      SqlConvert.kindAt(frame, ordinal) match
        case kind @ (ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time)
            if SqlDate.binds(expr) || paramExpr(expr) =>
          SqlExpr.typedLiteral(expr, kind).filter(_.kind == kind)
        case _ => None
    }

  /** A null parameter compared with a column is unknown, so the filter keeps no row. */
  private def dropUnknown(frame: SqlConvert.Frame): SqlConvert.Frame =
    val (built, flag) = SqlParams.unknownBool(frame)
    built.filter(flag, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))

  private def paramExpr(expr: Expression): Boolean = SqlConvert.unwrap(expr) match
    case _: JdbcParameter => true
    case _ => false

  private def textPeer(peer: Expression, frame: SqlConvert.Frame): Boolean =
    SqlConvert.plainColumn(peer, frame).exists { ordinal =>
      SqlConvert.kindAt(frame, ordinal) == ColumnKind.Utf8
    }
