package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.conditional.{AndExpression, OrExpression}
import net.sf.jsqlparser.expression.operators.relational.*
import net.sf.jsqlparser.schema.Column

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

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
private[sql] object SqlPred:

  private[sql] def predicate(expr: Expression, frame: SqlConvert.Frame): SqlConvert.Frame =
    SqlConvert.unwrap(expr) match
      case and: AndExpression =>
        // Plain filters first, then anti-joins (NOT EXISTS), then semi-joins (EXISTS). All
        // conjuncts filter the same frame schema, so the order is semantics-preserving; the
        // anti-join's null-key union branch then duplicates only the base frame, not the
        // semi-join chain that would otherwise already sit above it.
        val parts = SqlFrom.conjuncts(and)
        // Cheap built-in conjuncts run before a user function conjunct, so a function that can
        // throw sees only rows the cheaper filters keep.
        val (withFunction, builtin) = parts.partition(SqlUserCall.contains)
        val ordered = builtin ++ withFunction
        val (anti, rest) = ordered.partition(part => existsPolarity(part).contains(true))
        val (plain, semi) = rest.partition(part => !existsPolarity(part).contains(false))
        (plain ++ anti ++ semi).foldLeft(frame)((current, part) => predicate(part, current))
      case or: OrExpression =>
        val (built, ordinal) = boolExpr(or, frame)
        built.filter(ordinal, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
      case not: NotExpression => negate(not.getExpression, frame)
      case exists: ExistsExpression => SqlExists.existsFrame(exists, frame, negated = false)
      case value: BooleanValue =>
        if value.getValue then frame else SqlParams.nothing(frame)
      case _: JdbcParameter =>
        throw ScarletFailure.unsupported("a sql parameter is not supported in a WHERE condition")
      case other => compare(other, frame)

  /** The rows of `frame` that pass all of `parts`, without the columns those computed. */
  private[sql] def keep(frame: SqlConvert.Frame, parts: List[Expression]): SqlConvert.Frame =
    val fields = SqlConvert.fieldsOf(frame.rows)
    val passed = parts.foldLeft(frame)((current, part) => predicate(part, current))
    if SqlConvert.fieldsOf(passed.rows).sizeCompare(fields) == 0 then passed
    else
      val spec = fields.zipWithIndex.map((field, ordinal) => (ordinal, field.name))
      passed.copy(rows = SqlRel.project(passed.rows, spec))

  /** `Some(true)` for an anti-join (`NOT EXISTS`), `Some(false)` for a semi-join (`EXISTS`). */
  private def existsPolarity(expr: Expression): Option[Boolean] =
    SqlConvert.unwrap(expr) match
      case exists: ExistsExpression => Some(exists.isNot)
      case not: NotExpression =>
        SqlConvert.unwrap(not.getExpression) match
          case exists: ExistsExpression => Some(!exists.isNot)
          case _ => None
      case _ => None

  private def negate(expr: Expression, frame: SqlConvert.Frame): SqlConvert.Frame =
    SqlConvert.unwrap(expr) match
      case like: LikeExpression =>
        val flipped = if like.isNot then CompareOp.Like else CompareOp.Unlike
        likeFrame(flipped, like, frame)
      case between: Between => SqlBetween.predicate(between, frame, outerNot = true)
      case exists: ExistsExpression => SqlExists.existsFrame(exists, frame, negated = true)
      case other =>
        comparison(other) match
          case Some((op, left, right)) =>
            wideOrBool(CompareOp.negate(op), left, right, frame)
          case _ =>
            val (built, ordinal) = boolExpr(other, frame)
            val (negated, column) = built.bind(ColumnExpr.Not(ordinal))
            negated.filter(column, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))

  private def compare(expr: Expression, frame: SqlConvert.Frame): SqlConvert.Frame =
    SqlConvert.unwrap(expr) match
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
      case column: Column if boolColumn(column, frame) =>
        frame.filter(
          SqlConvert.columnOrdinal(frame, column),
          ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)),
        )
      case _: NullValue => SqlParams.nothing(frame)
      case value: BooleanValue =>
        if value.getValue then frame else SqlParams.nothing(frame)
      case column: Column =>
        val (built, ordinal) = boolExpr(column, frame)
        built.filter(ordinal, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
      case _: JdbcParameter =>
        throw ScarletFailure.unsupported("a sql parameter is not supported in a WHERE comparison")
      case other =>
        comparison(other) match
          case Some((op, left, right)) => wideOrBool(op, left, right, frame)
          case None => SqlConvert.unsupported(other)

  /** A plain column of kind `Bool`, as in `where flag`. */
  private def boolColumn(column: Column, frame: SqlConvert.Frame): Boolean =
    SqlConvert.kindAt(frame, SqlConvert.columnOrdinal(frame, column)) == ColumnKind.Bool

  private[sql] def comparison(expr: Expression): Option[(CompareOp, Expression, Expression)] =
    SqlConvert.unwrap(expr) match
      case node: EqualsTo =>
        Some((CompareOp.Eq, node.getLeftExpression, node.getRightExpression))
      case node: NotEqualsTo =>
        Some((CompareOp.Ne, node.getLeftExpression, node.getRightExpression))
      case node: GreaterThan =>
        Some((CompareOp.Gt, node.getLeftExpression, node.getRightExpression))
      case node: GreaterThanEquals =>
        Some((CompareOp.Ge, node.getLeftExpression, node.getRightExpression))
      case node: MinorThan =>
        Some((CompareOp.Lt, node.getLeftExpression, node.getRightExpression))
      case node: MinorThanEquals =>
        Some((CompareOp.Le, node.getLeftExpression, node.getRightExpression))
      case _ => None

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
    wideCompare(op, left, right, frame)
      .orElse(
        boolLiteralCompare(op, left, right, frame).map((built, ordinal) =>
          built.filter(ordinal, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true))),
        ),
      )
      .getOrElse {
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
          minOn(CompareOp.reflect(op), left, frame, ordinal).orElse {
            literalFrame(CompareOp.reflect(op), left, frame, ordinal)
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
        val (rightFrame, right) =
          SqlGuard.second(and.getRightExpression, leftFrame, left, skip = false)(boolExpr)
        rightFrame.bind(ColumnExpr.And(left, right))
      case or: OrExpression =>
        val (leftFrame, left) = boolExpr(or.getLeftExpression, frame)
        val (rightFrame, right) =
          SqlGuard.second(or.getRightExpression, leftFrame, left, skip = true)(boolExpr)
        rightFrame.bind(ColumnExpr.Or(left, right))
      case not: NotExpression =>
        SqlConvert.unwrap(not.getExpression) match
          case between: Between => SqlBetween.asBool(between, frame, outerNot = true)
          case inner =>
            val (built, ordinal) = boolExpr(inner, frame)
            built.bind(ColumnExpr.Not(ordinal))
      case like: LikeExpression => likeBool(like, frame)
      case in: InExpression => SqlIn.asBool(in, frame)
      case exists: ExistsExpression => SqlExists.asBool(exists, frame)
      case between: Between => SqlBetween.asBool(between, frame, outerNot = false)
      case isNull: IsNullExpression => isNullOf(isNull, frame)
      case function: Function if boolFunction(function) => SqlExpr.side(function, frame)
      case column: Column if boolColumn(column, frame) =>
        (frame, SqlConvert.columnOrdinal(frame, column))
      case value: BooleanValue =>
        frame.bind(ColumnExpr.Lit(ColumnLiteral.Bool(value.getValue)))
      case _: NullValue => SqlParams.unknownBool(frame)
      case column: Column =>
        val ordinal = SqlConvert.columnOrdinal(frame, column)
        SqlConvert.kindAt(frame, ordinal) match
          case ColumnKind.Bool => (frame, ordinal)
          case kind =>
            throw ScarletFailure.user(
              s"column $column is ${kind.label}, and a condition needs a Bool",
            )
      case _: JdbcParameter =>
        throw ScarletFailure.unsupported("a sql parameter is not supported as a boolean condition")
      case other =>
        comparison(other) match
          case Some((op, left, right)) =>
            boolLiteralCompare(op, left, right, frame).getOrElse(
              compareBool(op, left, right, frame),
            )
          case None => SqlConvert.unsupported(other)

  /**
   * `bool = true`, `= false`, `<> true`, or `<> false`, for a boolean function or a plain Bool
   * column, is the boolean itself or its negation: a Bool-Bool `Compare` has no kernel, so the
   * literal is folded here. A null stays null under `Not`, so the filter drops it either way.
   */
  private def boolLiteralCompare(
      op: CompareOp,
      left: Expression,
      right: Expression,
      frame: SqlConvert.Frame,
  ): Option[(SqlConvert.Frame, Int)] =
    val picked = (SqlConvert.unwrap(left), SqlConvert.unwrap(right)) match
      case (value: BooleanValue, other) => Some((value, other))
      case (other, value: BooleanValue) => Some((value, other))
      case _ => None
    picked.flatMap { case (value, bool) =>
      if op != CompareOp.Eq && op != CompareOp.Ne then None
      else
        boolOrdinal(bool, frame).flatMap { case (built, ordinal) =>
          if (op == CompareOp.Eq) == value.getValue then Some((built, ordinal))
          else Some(built.bind(ColumnExpr.Not(ordinal)))
        }
    }

  /** A boolean function or a plain Bool column, as a boolean ordinal. */
  private def boolOrdinal(
      expr: Expression,
      frame: SqlConvert.Frame,
  ): Option[(SqlConvert.Frame, Int)] =
    SqlConvert.unwrap(expr) match
      case function: Function if boolFunction(function) => Some(SqlExpr.side(function, frame))
      case column: Column if boolColumn(column, frame) =>
        Some((frame, SqlConvert.columnOrdinal(frame, column)))
      case _ => None

  private def boolFunction(function: Function): Boolean =
    SqlTextCall.boolean(function) || SqlUserCall.mentioned(function) ||
      SqlNested.boolean(function) || SqlRegexp.matches(function)

  /** `x is not null` and `x notnull` set different fields. */
  private[sql] def notNull(isNull: IsNullExpression): Boolean =
    isNull.isNot || isNull.isUseNotNull

  private[sql] def isNullOf(
      isNull: IsNullExpression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    val inner = isNull.getLeftExpression
    if inner == null then SqlConvert.unsupported(isNull)
    val (placed, ordinal) = SqlExpr.side(inner, frame)
    val (flagged, flag) = placed.bind(ColumnExpr.IsNull(ordinal))
    if notNull(isNull) then flagged.bind(ColumnExpr.Not(flag)) else (flagged, flag)

  private def compareBool(
      op: CompareOp,
      left: Expression,
      right: Expression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    if SqlParams.isNull(left) || SqlParams.isNull(right) then SqlParams.unknownBool(frame)
    else
      computedTextComparison(op, left, right, frame) match
        case Some(result) => result
        case None =>
          val (leftFrame, leftOrdinal) = compareSide(left, right, frame)
          val (rightFrame, rightOrdinal) = compareSide(right, left, leftFrame)
          // A date beside a timestamp compares as a timestamp at midnight, as DuckDB does.
          val (finalFrame, finalLeft, finalRight) =
            if SqlConvert.kindAt(rightFrame, leftOrdinal) == ColumnKind.Date &&
              SqlConvert.kindAt(rightFrame, rightOrdinal) == ColumnKind.Timestamp
            then
              val (castFrame, castOrdinal) =
                rightFrame.bind(ColumnExpr.Cast(leftOrdinal, ColumnKind.Timestamp))
              (castFrame, castOrdinal, rightOrdinal)
            else if SqlConvert.kindAt(rightFrame, leftOrdinal) == ColumnKind.Timestamp &&
              SqlConvert.kindAt(rightFrame, rightOrdinal) == ColumnKind.Date
            then
              val (castFrame, castOrdinal) =
                rightFrame.bind(ColumnExpr.Cast(rightOrdinal, ColumnKind.Timestamp))
              (castFrame, leftOrdinal, castOrdinal)
            else (rightFrame, leftOrdinal, rightOrdinal)
          finalFrame.bind(ColumnExpr.Compare(op, finalLeft, finalRight))

  /**
   * A string, or a date, timestamp or time literal, beside a computed expression takes the kind of
   * that side, which is bound first. A literal that has no such form keeps the original frame
   * untouched, so the plain path rebuilds it.
   */
  private def computedTextComparison(
      op: CompareOp,
      left: Expression,
      right: Expression,
      frame: SqlConvert.Frame,
  ): Option[(SqlConvert.Frame, Int)] =
    val sides = (SqlConvert.unwrap(left), SqlConvert.unwrap(right))
    val picked =
      sides match
        case (value, other) if constant(value) && computedSide(other, frame) =>
          Some((value, other, true))
        case (other, value) if constant(value) && computedSide(other, frame) =>
          Some((value, other, false))
        case _ => None
    picked.flatMap { case (value, computed, literalIsLeft) =>
      val (computedFrame, computedOrdinal) = SqlExpr.side(computed, frame)
      literalAs(value, SqlConvert.kindAt(computedFrame, computedOrdinal)).map { literal =>
        val (literalFrame, literalOrdinal) = computedFrame.bind(ColumnExpr.Lit(literal))
        val (first, second) =
          if literalIsLeft then (literalOrdinal, computedOrdinal)
          else (computedOrdinal, literalOrdinal)
        literalFrame.bind(ColumnExpr.Compare(op, first, second))
      }
    }

  /** A string, or a date, timestamp or time literal. A string is not read as a date here. */
  private def constant(expr: Expression): Boolean = expr match
    case _: StringValue => true
    case other => SqlDate.binds(other)

  private def literalAs(value: Expression, kind: ColumnKind): Option[ColumnLiteral] =
    (kind, value) match
      case (ColumnKind.Utf8, text: StringValue) =>
        if text.getValue == null then SqlConvert.unsupported(text)
        Some(ColumnLiteral.Utf8(text.getValue))
      case (
            ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Int32 |
            ColumnKind.Int64,
            _,
          ) =>
        SqlDate.literal(value, kind)
      case _ => None

  /** A peer that is neither a plain column, a constant, nor a parameter. */
  private def computedSide(peer: Expression, frame: SqlConvert.Frame): Boolean =
    SqlConvert.plainColumn(peer, frame).isEmpty &&
      (SqlConvert.unwrap(peer) match
        case _: JdbcParameter => false
        case other => !constant(other))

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
      case value: StringValue if textPeer(peer, frame) || stringPeer(peer) =>
        val text = value.getValue
        if text == null then SqlConvert.unsupported(value)
        frame.bind(ColumnExpr.Lit(ColumnLiteral.Utf8(text)))
      case _ =>
        typedPeerLiteral(expr, peer, frame) match
          case Some(literal) => frame.bind(ColumnExpr.Lit(literal))
          case None => SqlExpr.side(expr, frame)

  /**
   * A literal beside a typed column, kept in that kind: a numeric beside Float32, a canonical uuid
   * string beside a uuid column, or a date, timestamp, or time literal beside a temporal column.
   * Any other shape falls back to [[SqlExpr.side]].
   */
  private def typedPeerLiteral(
      expr: Expression,
      peer: Expression,
      frame: SqlConvert.Frame,
  ): Option[ColumnLiteral] =
    SqlConvert.plainColumn(peer, frame).flatMap { ordinal =>
      SqlConvert.kindAt(frame, ordinal) match
        case ColumnKind.Float32 =>
          SqlExpr.typedLiteral(expr, ColumnKind.Float32).filter(_.kind == ColumnKind.Float32)
        case ColumnKind.Uuid =>
          SqlConvert.unwrap(expr) match
            case value: StringValue =>
              if value.getValue == null then SqlConvert.unsupported(value)
              else SqlExpr.typedLiteral(value, ColumnKind.Uuid)
            case _: JdbcParameter => SqlExpr.typedLiteral(expr, ColumnKind.Uuid)
            case _ => None
        case kind @ (ColumnKind.Int32 | ColumnKind.Int64) if SqlDate.binds(expr) =>
          SqlDate.literal(expr, kind)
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

  private def stringPeer(peer: Expression): Boolean =
    SqlConvert.unwrap(peer) match
      case _: StringValue => true
      case _ => false
