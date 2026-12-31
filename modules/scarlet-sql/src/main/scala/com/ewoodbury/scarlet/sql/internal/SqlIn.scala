package com.ewoodbury.scarlet.sql.internal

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
import com.ewoodbury.scarlet.core.internal.*

/**
 * A column, or one expression, compared with literals of one kind.
 *
 * A null list member is unknown. A filter drops unknown, so a null literal can be omitted from the
 * list without changing which rows stay. Inside a boolean, each literal is one equality, and a
 * null member is unknown, so a miss stays unknown instead of becoming false. A null column value
 * is unknown. One remaining literal is equality. Several are one equality against the list. AND
 * binds tighter than IN, so a following conjunct arrives on this node and is applied after the
 * list. A subquery is one key or a pair. `NOT IN` of one present literal is inequality, except a
 * float or double column, which stays `NOT` of equality so a NaN is kept. Any other `NOT IN` of a
 * literal list names the node. Several literals are `NOT` of the disjunction of their equalities,
 * so a NaN is kept there too, and a null list member keeps no row.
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
    if in.isGlobal || in.getOldOracleJoinSyntax != 0 then SqlConvert.unsupported(in)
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
        val (listed, found) = orEqual(frame, ordinal, values, hadNull)
        if in.isNot then listed.bind(ColumnExpr.Not(found)) else (listed, found)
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
      val (withUnknown, unknown) = SqlParams.unknownBool(folded)
      withUnknown.bind(ColumnExpr.Or(acc, unknown))
    else (folded, acc)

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
    val poisoned = pairs.exists(pair => pair.exists(SqlParams.isNull))
    if isNot && poisoned then SqlParams.nothing(frame)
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
      case _ => throw ScarletFailure.user("empty pair list")

  private def component(
      frame: SqlConvert.Frame,
      key: Int,
      expr: Expression,
  ): (SqlConvert.Frame, Int) =
    if SqlParams.isNull(expr) then SqlParams.unknownBool(frame)
    else
      val (placed, ordinal) = SqlExpr.side(expr, frame)
      placed.bind(ColumnExpr.Compare(CompareOp.Eq, key, ordinal))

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
        val kind = SqlConvert.kindAt(based, ordinal)
        val (values, hadNull) = members(list, kind)
        if in.isNot then notIn(based, ordinal, values, hadNull, kind)
        else based.filter(ordinal, ColumnCompare(CompareOp.Eq, pack(values, kind)))
      case _ => SqlConvert.unsupported(in)
    rest match
      case Some(more) => SqlPred.predicate(more, filtered)
      case None => filtered

  /**
   * One present literal is inequality. A float stays `NOT` of equality. Several literals are `NOT`
   * of the disjunction of their equalities, so a NaN is kept for floats too. A null list member
   * keeps no row.
   */
  private def notIn(
      frame: SqlConvert.Frame,
      ordinal: Int,
      values: Vector[ColumnLiteral],
      hadNull: Boolean,
      kind: ColumnKind,
  ): SqlConvert.Frame =
    if hadNull then SqlParams.nothing(frame)
    else
      values match
        case Vector(single) =>
          if Expr.floating(kind) then negatedEquality(frame, ordinal, single)
          else frame.filter(ordinal, ColumnCompare(CompareOp.Ne, single))
        case many => negatedMembership(frame, ordinal, many)

  /**
   * `NOT (column = one of the literals)`, for several literals. `column <> literal` is false for
   * NaN, so each literal is an equality joined with OR and negated, exactly as a single float
   * literal is. A null column value makes every equality unknown, so the row is dropped.
   */
  private def negatedMembership(
      frame: SqlConvert.Frame,
      ordinal: Int,
      values: Vector[ColumnLiteral],
  ): SqlConvert.Frame =
    val (seeded, seed) = frame.bind(ColumnExpr.Lit(ColumnLiteral.Bool(false)))
    val (folded, acc) = values.foldLeft((seeded, seed)) { case ((current, acc), literal) =>
      val (withValue, value) = current.bind(ColumnExpr.Lit(literal))
      val (compared, flag) = withValue.bind(ColumnExpr.Compare(CompareOp.Eq, ordinal, value))
      compared.bind(ColumnExpr.Or(acc, flag))
    }
    val (negated, bit) = folded.bind(ColumnExpr.Not(acc))
    negated.filter(bit, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))

  /**
   * `NOT (column = literal)`. `column <> literal` is false for NaN, and `NOT` of false is true.
   */
  private def negatedEquality(
      frame: SqlConvert.Frame,
      ordinal: Int,
      single: ColumnLiteral,
  ): SqlConvert.Frame =
    val (withValue, value) = frame.bind(ColumnExpr.Lit(single))
    val (compared, flag) = withValue.bind(ColumnExpr.Compare(CompareOp.Eq, ordinal, value))
    val (negated, bit) = compared.bind(ColumnExpr.Not(flag))
    negated.filter(bit, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))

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
            case param: JdbcParameter if SqlParams.isNull(param) => (acc, true)
            case _ =>
              one(expr, kind) match
                case Some(literal) if !acc.contains(literal) => (acc :+ literal, hadNull)
                case _ => (acc, hadNull)
    }

  private def one(expr: Expression, kind: ColumnKind): Option[ColumnLiteral] =
    val item = SqlConvert.unwrap(expr)
    kind match
      case ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time =>
        constantValue(item) match
          case Some(ConstantValue.IntConst(_)) | Some(ConstantValue.DoubleConst(_)) =>
            throw ScarletFailure.user(s"a number is not ${kindPhrase(kind)}")
          case _ => ()
      case _ => ()
    item match
      case _: NullValue => None
      case number: LongValue if refusedNumber(kind) => SqlConvert.unsupported(number)
      case number: SignedExpression if refusedNumber(kind) => SqlConvert.unsupported(number)
      case number: DoubleValue if !fractions(kind) =>
        SqlConvert.unsupported(number)
      case text: StringValue
          if kind != ColumnKind.Utf8 && kind != ColumnKind.Uuid && !dateLike(text) &&
            !timeLike(text) =>
        throw ScarletFailure.user(s"${text.getValue} is not ${kindPhrase(kind)}")
      case bool: BooleanValue if kind == ColumnKind.Bool => Some(ColumnLiteral.Bool(bool.getValue))
      case _ =>
        constant(item, kind).flatMap(rescaled(_, kind)) match
          case Some(value) if value.kind == kind => Some(value)
          case _ =>
            SqlExpr.typedLiteral(item, kind).flatMap(rescaled(_, kind)) match
              case Some(value) if value.kind == kind => Some(value)
              case _ => SqlConvert.unsupported(item)

  /** A constant made only of literals: arithmetic on them is folded at bind time. */
  private enum ConstantValue:
    case IntConst(value: Long)
    case DoubleConst(value: Double)
    case TextConst(value: String)
    case BoolConst(value: Boolean)

  private def constant(expr: Expression, kind: ColumnKind): Option[ColumnLiteral] =
    constantValue(SqlConvert.unwrap(expr)).flatMap(toLiteral(_, kind))

  private def constantValue(expr: Expression): Option[ConstantValue] = expr match
    case value: LongValue => Some(ConstantValue.IntConst(value.getValue))
    case value: DoubleValue => Some(ConstantValue.DoubleConst(value.getValue))
    case value: StringValue => Some(ConstantValue.TextConst(value.getValue))
    case value: BooleanValue => Some(ConstantValue.BoolConst(value.getValue))
    case signed: SignedExpression if signed.getSign == '-' =>
      constantValue(signed.getExpression).flatMap {
        case ConstantValue.IntConst(value) =>
          try Some(ConstantValue.IntConst(Math.negateExact(value)))
          catch case _: ArithmeticException => throw overflow
        case ConstantValue.DoubleConst(value) => Some(ConstantValue.DoubleConst(-value))
        case _ => None
      }
    case signed: SignedExpression if signed.getSign == '+' => constantValue(signed.getExpression)
    case binary: BinaryExpression =>
      (constantValue(binary.getLeftExpression), constantValue(binary.getRightExpression)) match
        case (Some(left), Some(right)) => combine(binary.getStringExpression, left, right)
        case _ => None
    case _ => None

  private def overflow: Nothing =
    throw ScarletFailure.user("integer overflow in an IN list constant")

  private def combine(
      op: String,
      left: ConstantValue,
      right: ConstantValue,
  ): Option[ConstantValue] =
    op match
      case "||" =>
        (left, right) match
          case (ConstantValue.TextConst(a), ConstantValue.TextConst(b)) =>
            Some(ConstantValue.TextConst(a + b))
          case _ => None
      case "+" | "-" | "*" | "/" | "%" | "DIV" => arithmetic(op, left, right)
      case _ => None

  private def arithmetic(
      op: String,
      left: ConstantValue,
      right: ConstantValue,
  ): Option[ConstantValue] =
    (left, right) match
      case (ConstantValue.IntConst(a), ConstantValue.IntConst(b)) =>
        try
          op match
            case "+" => Some(ConstantValue.IntConst(Math.addExact(a, b)))
            case "-" => Some(ConstantValue.IntConst(Math.subtractExact(a, b)))
            case "*" => Some(ConstantValue.IntConst(Math.multiplyExact(a, b)))
            case "/" =>
              if b == 0 then throw ScarletFailure.user("division by zero in an IN list constant")
              // A float, as everywhere else. One without a fraction still fits an integer column.
              if a % b == 0 then Some(ConstantValue.IntConst(a / b))
              else Some(ConstantValue.DoubleConst(a.toDouble / b.toDouble))
            case "DIV" =>
              if b == 0 then throw ScarletFailure.user("division by zero in an IN list constant")
              Some(ConstantValue.IntConst(a / b))
            case "%" =>
              if b == 0 then throw ScarletFailure.user("division by zero in an IN list constant")
              Some(ConstantValue.IntConst(a % b))
            case _ => None
        catch case _: ArithmeticException => throw overflow
      case (ConstantValue.IntConst(a), ConstantValue.DoubleConst(b)) => doubleOp(op, a.toDouble, b)
      case (ConstantValue.DoubleConst(a), ConstantValue.IntConst(b)) => doubleOp(op, a, b.toDouble)
      case (ConstantValue.DoubleConst(a), ConstantValue.DoubleConst(b)) => doubleOp(op, a, b)
      case _ => None

  private def doubleOp(op: String, a: Double, b: Double): Option[ConstantValue] =
    if op == "/" && b == 0.0 then
      throw ScarletFailure.user("division by zero in an IN list constant")
    else if op == "%" || op == "DIV" then None
    else
      Some(
        ConstantValue.DoubleConst(
          op match
            case "+" => a + b
            case "-" => a - b
            case "*" => a * b
            case "/" => a / b
            case _ => throw ScarletFailure.user("integer overflow in an IN list constant"),
        ),
      )

  private def toLiteral(value: ConstantValue, kind: ColumnKind): Option[ColumnLiteral] =
    value match
      case ConstantValue.IntConst(number) =>
        kind match
          case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Float32 |
              ColumnKind.Decimal(_, _) =>
            Some(SqlExpr.literalFor(number, kind))
          case _ => None
      case ConstantValue.DoubleConst(number) =>
        kind match
          case ColumnKind.Float64 => Some(ColumnLiteral.Float64(number))
          case ColumnKind.Float32 => Some(ColumnLiteral.Float32(number.toFloat))
          case ColumnKind.Decimal(precision, scale) =>
            if number < 0 then
              Some(DecimalLiteral.negate(DecimalLiteral.parse(math.abs(number).toString)))
            else Some(DecimalLiteral.parse(number.toString))
          case _ => None
      case ConstantValue.TextConst(text) => SqlExpr.typedLiteral(new StringValue(text), kind)
      case ConstantValue.BoolConst(flag) =>
        if kind == ColumnKind.Bool then Some(ColumnLiteral.Bool(flag)) else None

  private def fractions(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Float64 | ColumnKind.Float32 | ColumnKind.Decimal(_, _) => true
    case _ => false

  /** A decimal in the column's own scale, or none when the column cannot hold it. */
  private def rescaled(literal: ColumnLiteral, kind: ColumnKind): Option[ColumnLiteral] =
    (literal, kind) match
      case (ColumnLiteral.Decimal(_, from, value), ColumnKind.Decimal(precision, scale)) =>
        val exact = java.math.BigDecimal.valueOf(value, from).stripTrailingZeros
        val fits = exact.scale <= scale && exact.precision - exact.scale <= precision - scale
        Option.when(fits)(
          Decimal38.literal(precision, scale, exact.setScale(scale).unscaledValue),
        )
      case _ => Some(literal)

  private def refusedNumber(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Unsupported(_) | _: ColumnKind.Nested => false
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Float32 |
        ColumnKind.Decimal(_, _) =>
      false
    case ColumnKind.Bool | ColumnKind.Utf8 | ColumnKind.Date | ColumnKind.Timestamp |
        ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
      true

  private def kindPhrase(kind: ColumnKind): String = kind match
    case ColumnKind.Unsupported(reason) => UnsupportedColumn.refuse(reason)
    case kind: ColumnKind.Nested => UnsupportedColumn.nested(kind)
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
    val phrase = kindPhrase(kind)
    def cast[A](read: PartialFunction[ColumnLiteral, A]): Vector[A] =
      values.map(literal =>
        read.applyOrElse(
          literal,
          (other: ColumnLiteral) => throw ScarletFailure.user(s"$other is not $phrase"),
        ),
      )
    kind match
      case ColumnKind.Unsupported(reason) => UnsupportedColumn.refuse(reason)
      case kind: ColumnKind.Nested => UnsupportedColumn.nested(kind)
      case ColumnKind.Int32 =>
        ColumnLiteral.Int32s(cast { case ColumnLiteral.Int32(value) => value })
      case ColumnKind.Int64 =>
        ColumnLiteral.Int64s(cast { case ColumnLiteral.Int64(value) => value })
      case ColumnKind.Float64 =>
        ColumnLiteral.Float64s(cast { case ColumnLiteral.Float64(value) => value })
      case ColumnKind.Float32 =>
        ColumnLiteral.Float32s(cast { case ColumnLiteral.Float32(value) => value })
      case ColumnKind.Bool =>
        ColumnLiteral.Bools(cast { case ColumnLiteral.Bool(value) => value })
      case ColumnKind.Utf8 =>
        ColumnLiteral.Utf8s(cast { case ColumnLiteral.Utf8(value) => value })
      case ColumnKind.Decimal(precision, scale) =>
        ColumnLiteral.Decimals(
          precision,
          scale,
          cast { case ColumnLiteral.Decimal(_, _, value) => value },
        )
      case ColumnKind.Date =>
        ColumnLiteral.Dates(cast { case ColumnLiteral.Date(value) => value })
      case ColumnKind.Timestamp =>
        ColumnLiteral.Timestamps(cast { case ColumnLiteral.Timestamp(value) => value })
      case ColumnKind.Time =>
        ColumnLiteral.Times(cast { case ColumnLiteral.Time(value) => value })
      case ColumnKind.Binary =>
        ColumnLiteral.Binaries(cast { case ColumnLiteral.Binary(value) => value })
      case ColumnKind.Uuid =>
        val pairs = cast { case ColumnLiteral.Uuid(msb, lsb) => (msb, lsb) }
        ColumnLiteral.Uuids(pairs.map(_._1), pairs.map(_._2))
