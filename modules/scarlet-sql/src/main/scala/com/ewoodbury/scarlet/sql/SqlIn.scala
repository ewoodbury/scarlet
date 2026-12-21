package com.ewoodbury.scarlet.sql

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.conditional.AndExpression
import net.sf.jsqlparser.expression.operators.relational.{
  ExpressionList,
  InExpression,
  ParenthesedExpressionList,
}
import net.sf.jsqlparser.statement.select.ParenthesedSelect

import com.ewoodbury.scarlet.core.*

/**
 * A column, or one expression, compared with literals of one kind.
 *
 * A null list member is unknown. A filter drops unknown, so a null literal can be omitted from the
 * list without changing which rows stay. Inside a boolean, each literal is one equality, and a
 * null member is unknown, so a miss stays unknown instead of becoming false. A null column value
 * is unknown. One remaining literal is equality. Several are one equality against the list. AND
 * binds tighter than IN, so a following conjunct arrives on this node and is applied after the
 * list. A subquery is one key or a pair. NOT IN of a literal list names the node.
 */
private[sql] object SqlIn:

  /**
   * One equality per literal, for a boolean that a filter cannot hold. A null literal is unknown,
   * so the disjunction stays unknown on a miss.
   */
  private[sql] def asBool(
      in: InExpression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    if in.isNot || in.isGlobal || in.getOldOracleJoinSyntax != 0 then SqlConvert.unsupported(in)
    val left = in.getLeftExpression
    if left == null then SqlConvert.unsupported(in)
    val ordinal =
      SqlConvert.plainColumn(left, frame).getOrElse(SqlConvert.unsupported(in))
    val right = in.getRightExpression
    if right == null then SqlConvert.unsupported(in)
    val (head, rest) = split(right)
    val kind = SqlConvert.kindAt(frame, ordinal)
    val (built, flag) = opened(head) match
      case list: ExpressionList[?] =>
        val (values, hadNull) = members(list, kind)
        orEqual(frame, ordinal, values, hadNull)
      case other => SqlConvert.unsupported(other)
    rest match
      case Some(more) =>
        val (tailFrame, tail) = SqlPred.condition(more, built)
        tailFrame.bind(ColumnExpr.And(flag, tail))
      case None => (built, flag)

  private def orEqual(
      frame: SqlConvert.Frame,
      ordinal: Int,
      values: Vector[ColumnLiteral],
      hadNull: Boolean,
  ): (SqlConvert.Frame, Int) =
    val (seeded, seed) = frame.bind(ColumnExpr.Lit(ColumnLiteral.Bool(false)))
    val (folded, acc) = values.foldLeft((seeded, seed)) { case ((current, acc), literal) =>
      val (withValue, value) = current.bind(ColumnExpr.Lit(literal))
      val (compared, flag) = withValue.bind(ColumnExpr.Compare(CompareOp.Eq, ordinal, value))
      compared.bind(ColumnExpr.Or(acc, flag))
    }
    if hadNull then
      val (withUnknown, unknown) = unknownBool(folded)
      withUnknown.bind(ColumnExpr.Or(acc, unknown))
    else (folded, acc)

  /** A constant unknown bool: a false case condition with no else arm. */
  private def unknownBool(frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    val (withFalse, no) = frame.bind(ColumnExpr.Lit(ColumnLiteral.Bool(false)))
    val (withTrue, yes) = withFalse.bind(ColumnExpr.Lit(ColumnLiteral.Bool(true)))
    withTrue.bind(ColumnExpr.Case(no, Some(yes), None))

  private[sql] def predicate(in: InExpression, frame: SqlConvert.Frame): SqlConvert.Frame =
    if in.isGlobal || in.getOldOracleJoinSyntax != 0 then SqlConvert.unsupported(in)
    val left = in.getLeftExpression
    if left == null then SqlConvert.unsupported(in)
    rowKeys(left, frame) match
      case Some(keys) => rowPredicate(in, frame, keys)
      case None => onePredicate(in, frame, left)

  /** `(a, b) IN ((1, 2), (3, 4))` and `(a, b) IN (SELECT x, y ...)`. */
  private def rowPredicate(
      in: InExpression,
      frame: SqlConvert.Frame,
      keys: Vector[Int],
  ): SqlConvert.Frame =
    val right = in.getRightExpression
    if right == null then SqlConvert.unsupported(in)
    val (head, rest) = split(right)
    val filtered = opened(head) match
      case select: ParenthesedSelect =>
        SqlSubquery.pairs(select, frame, keys, in.isNot)
      case list: ParenthesedExpressionList[?] =>
        literalPairs(list, frame, keys, in.isNot)
      case _ => SqlConvert.unsupported(in)
    rest match
      case Some(more) => SqlPred.predicate(more, filtered)
      case None => filtered

  private def rowKeys(expr: Expression, frame: SqlConvert.Frame): Option[Vector[Int]] =
    SqlConvert.unwrap(expr) match
      case list: ParenthesedExpressionList[?] if list.size >= 2 =>
        Some(list.asScala.toVector.map {
          case column: net.sf.jsqlparser.schema.Column =>
            SqlConvert.columnOrdinal(frame, column)
          case other => SqlConvert.unsupported(other)
        })
      case _ => None

  private def literalPairs(
      list: ParenthesedExpressionList[?],
      frame: SqlConvert.Frame,
      keys: Vector[Int],
      isNot: Boolean,
  ): SqlConvert.Frame =
    val pairs = list.asScala.toVector.map(item => pairOf(item, keys.size))
    val poisoned = pairs.exists(pair => pair.exists(literalNull))
    if isNot && poisoned then nothing(frame)
    else
      val (seeded, seed) = frame.bind(ColumnExpr.Lit(ColumnLiteral.Bool(false)))
      val (built, flag) = pairs.foldLeft((seeded, seed)) { case ((current, acc), pair) =>
        val (withPair, bit) = pairFlag(current, keys, pair)
        withPair.bind(ColumnExpr.Or(acc, bit))
      }
      val (decided, bit) =
        if isNot then built.bind(ColumnExpr.Not(flag)) else (built, flag)
      decided.filter(bit, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))

  private def pairOf(item: AnyRef, width: Int): Vector[Expression] =
    item match
      case list: ParenthesedExpressionList[?] if list.size == width =>
        list.asScala.toVector.map { item =>
          Option(item) match
            case Some(expr: Expression) => expr
            case _ => SqlConvert.unsupported(list)
        }
      case other => SqlConvert.unsupported(other)

  private def pairFlag(
      frame: SqlConvert.Frame,
      keys: Vector[Int],
      exprs: Vector[Expression],
  ): (SqlConvert.Frame, Int) =
    keys.zip(exprs) match
      case (firstKey, firstExpr) +: rest =>
        val (firstFrame, first) = component(frame, firstKey, firstExpr)
        rest.foldLeft((firstFrame, first)) { case ((current, acc), (key, expr)) =>
          val (next, bit) = component(current, key, expr)
          next.bind(ColumnExpr.And(acc, bit))
        }
      case _ => throw ScarletFailure.classified("empty pair list")

  private def component(
      frame: SqlConvert.Frame,
      key: Int,
      expr: Expression,
  ): (SqlConvert.Frame, Int) =
    if literalNull(expr) then unknownBool(frame)
    else
      val (placed, ordinal) = SqlExpr.side(expr, frame)
      placed.bind(ColumnExpr.Compare(CompareOp.Eq, key, ordinal))

  private def literalNull(expr: Expression): Boolean =
    SqlConvert.unwrap(expr) match
      case _: net.sf.jsqlparser.expression.NullValue => true
      case _ => false

  private def nothing(frame: SqlConvert.Frame): SqlConvert.Frame =
    val (built, flag) = frame.bind(ColumnExpr.Lit(ColumnLiteral.Bool(false)))
    built.filter(flag, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))

  private def onePredicate(
      in: InExpression,
      frame: SqlConvert.Frame,
      left: Expression,
  ): SqlConvert.Frame =
    val (based, ordinal) = SqlConvert.plainColumn(left, frame) match
      case Some(column) => (frame, column)
      case None => SqlExpr.side(left, frame)
    val right = in.getRightExpression
    if right == null then SqlConvert.unsupported(in)
    val (head, rest) = split(right)
    val filtered = opened(head) match
      case select: ParenthesedSelect =>
        SqlSubquery.membership(select, based, ordinal, in.isNot)
      case list: ExpressionList[?] =>
        if in.isNot then SqlConvert.unsupported(in)
        val kind = SqlConvert.kindAt(based, ordinal)
        val (values, _) = members(list, kind)
        based.filter(ordinal, ColumnCompare(CompareOp.Eq, pack(values, kind)))
      case _ => SqlConvert.unsupported(in)
    rest match
      case Some(more) => SqlPred.predicate(more, filtered)
      case None => filtered

  /** Parentheses around a select. A one-element list stays a list. */
  private def opened(expr: Expression): Expression = expr match
    case wrapped: ParenthesedExpressionList[?] if wrapped.size == 1 =>
      Option(wrapped.get(0)) match
        case Some(inner: Expression) =>
          opened(inner) match
            case select: ParenthesedSelect => select
            case _ => expr
        case _ => expr
    case other => other

  private def split(expr: Expression): (Expression, Option[Expression]) = expr match
    case and: AndExpression =>
      val (head, nested) = split(and.getLeftExpression)
      val tail = and.getRightExpression
      val rest = nested match
        case Some(earlier) => new AndExpression(earlier, tail)
        case None => tail
      (head, Some(rest))
    case other => (other, None)

  private def members(
      list: ExpressionList[?],
      kind: ColumnKind,
  ): (Vector[ColumnLiteral], Boolean) =
    list.asScala.foldLeft((Vector.empty[ColumnLiteral], false)) { case ((acc, hadNull), item) =>
      Option(item) match
        case None => (acc, hadNull)
        case Some(expr) =>
          SqlConvert.unwrap(expr) match
            case _: NullValue => (acc, true)
            case _ =>
              one(expr, kind) match
                case Some(literal) if !acc.contains(literal) => (acc :+ literal, hadNull)
                case _ => (acc, hadNull)
    }

  private def one(expr: Expression, kind: ColumnKind): Option[ColumnLiteral] =
    val item = SqlConvert.unwrap(expr)
    item match
      case _: NullValue => None
      case number: LongValue if refusedNumber(kind) => SqlConvert.unsupported(number)
      case number: SignedExpression if refusedNumber(kind) => SqlConvert.unsupported(number)
      case number: DoubleValue if kind != ColumnKind.Float64 && kind != ColumnKind.Float32 =>
        SqlConvert.unsupported(number)
      case text: StringValue
          if kind != ColumnKind.Utf8 && kind != ColumnKind.Uuid && !dateLike(text) &&
            !timeLike(text) =>
        throw ScarletFailure.classified(s"${text.getValue} is not ${kindPhrase(kind)}")
      case _ =>
        SqlExpr.typedLiteral(item, kind) match
          case Some(value) if value.kind == kind => Some(value)
          case _ => SqlConvert.unsupported(item)

  private def refusedNumber(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Float32 |
        ColumnKind.Decimal(_, _) =>
      false
    case ColumnKind.Bool | ColumnKind.Utf8 | ColumnKind.Date | ColumnKind.Timestamp |
        ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
      true

  private def kindPhrase(kind: ColumnKind): String = kind match
    case ColumnKind.Int32 => "an int"
    case ColumnKind.Int64 => "a long"
    case ColumnKind.Float64 => "a double"
    case ColumnKind.Float32 => "a float32"
    case ColumnKind.Bool => "a bool"
    case ColumnKind.Utf8 => "a string"
    case ColumnKind.Decimal(_, _) => "a decimal"
    case ColumnKind.Date => "a date"
    case ColumnKind.Timestamp => "a timestamp"
    case ColumnKind.Time => "a time"
    case ColumnKind.Binary => "a binary"
    case ColumnKind.Uuid => "a uuid"

  private def dateLike(text: StringValue): Boolean =
    val value = text.getValue
    value != null && (value.length == 10 || DateRule.parseMicros(value).isDefined)

  private def timeLike(text: StringValue): Boolean =
    val value = text.getValue
    value != null && DateRule.parseTime(value).isDefined

  private def pack(values: Vector[ColumnLiteral], kind: ColumnKind): ColumnLiteral = values match
    case Vector(single) => single
    case many => membership(many, kind)

  private def membership(values: Vector[ColumnLiteral], kind: ColumnKind): ColumnLiteral =
    kind match
      case ColumnKind.Int32 => ColumnLiteral.Int32s(values.map(int32Of))
      case ColumnKind.Int64 => ColumnLiteral.Int64s(values.map(int64Of))
      case ColumnKind.Float64 => ColumnLiteral.Float64s(values.map(doubleOf))
      case ColumnKind.Float32 => ColumnLiteral.Float32s(values.map(float32Of))
      case ColumnKind.Bool => ColumnLiteral.Bools(values.map(boolOf))
      case ColumnKind.Utf8 => ColumnLiteral.Utf8s(values.map(textOf))
      case ColumnKind.Decimal(precision, scale) =>
        ColumnLiteral.Decimals(precision, scale, values.map(decimalOf))
      case ColumnKind.Date => ColumnLiteral.Dates(values.map(dateOf))
      case ColumnKind.Timestamp => ColumnLiteral.Timestamps(values.map(timestampOf))
      case ColumnKind.Time => ColumnLiteral.Times(values.map(timeOf))
      case ColumnKind.Binary => ColumnLiteral.Binaries(values.map(binaryOf))
      case ColumnKind.Uuid =>
        val pairs = values.map(uuidOf)
        ColumnLiteral.Uuids(pairs.map(_._1), pairs.map(_._2))

  private def int32Of(literal: ColumnLiteral): Int = literal match
    case ColumnLiteral.Int32(value) => value
    case other => throw ScarletFailure.classified(s"$other is not an int")

  private def int64Of(literal: ColumnLiteral): Long = literal match
    case ColumnLiteral.Int64(value) => value
    case other => throw ScarletFailure.classified(s"$other is not a long")

  private def doubleOf(literal: ColumnLiteral): Double = literal match
    case ColumnLiteral.Float64(value) => value
    case other => throw ScarletFailure.classified(s"$other is not a double")

  private def float32Of(literal: ColumnLiteral): Float = literal match
    case ColumnLiteral.Float32(value) => value
    case other => throw ScarletFailure.classified(s"$other is not a float32")

  private def boolOf(literal: ColumnLiteral): Boolean = literal match
    case ColumnLiteral.Bool(value) => value
    case other => throw ScarletFailure.classified(s"$other is not a bool")

  private def textOf(literal: ColumnLiteral): String = literal match
    case ColumnLiteral.Utf8(value) => value
    case other => throw ScarletFailure.classified(s"$other is not a string")

  private def decimalOf(literal: ColumnLiteral): Long = literal match
    case ColumnLiteral.Decimal(_, _, value) => value
    case other => throw ScarletFailure.classified(s"$other is not a decimal")

  private def dateOf(literal: ColumnLiteral): Int = literal match
    case ColumnLiteral.Date(value) => value
    case other => throw ScarletFailure.classified(s"$other is not a date")

  private def timestampOf(literal: ColumnLiteral): Long = literal match
    case ColumnLiteral.Timestamp(value) => value
    case other => throw ScarletFailure.classified(s"$other is not a timestamp")

  private def timeOf(literal: ColumnLiteral): Long = literal match
    case ColumnLiteral.Time(value) => value
    case other => throw ScarletFailure.classified(s"$other is not a time")

  private def binaryOf(literal: ColumnLiteral): BinaryBytes = literal match
    case ColumnLiteral.Binary(value) => value
    case other => throw ScarletFailure.classified(s"$other is not a binary")

  private def uuidOf(literal: ColumnLiteral): (Long, Long) = literal match
    case ColumnLiteral.Uuid(msb, lsb) => (msb, lsb)
    case other => throw ScarletFailure.classified(s"$other is not a uuid")
