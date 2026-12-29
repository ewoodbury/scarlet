package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.arithmetic.{Concat as Pipe, *}
import net.sf.jsqlparser.expression.operators.conditional.{AndExpression, OrExpression}
import net.sf.jsqlparser.expression.operators.relational.*
import net.sf.jsqlparser.schema.Column
import net.sf.jsqlparser.statement.select.ParenthesedSelect

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.sql.SqlParam

/**
 * One expression lowered to an ordinal.
 *
 * A column stays put. A literal, arithmetic, modulo, minute, year, month, day, hour, second, dow,
 * quarter, week, isodow, isoyear, length, substring, the host replace, `UPPER`, `LOWER`, `TRIM`,
 * `CONCAT`, `||`, `LEFT`, `RIGHT`, a searched case, a numeric `CAST`, `IS NULL`, `COALESCE`,
 * `NULLIF`, `LIKE`, or `ILIKE` appends a compute. A comparison, `BETWEEN`, `IN` list, `AND`, `OR`,
 * and `NOT` append a boolean compute through [[SqlPred]]. A date literal and a month or day
 * interval fold to one literal. A fractional token is a scaled decimal. An exponent is refused. An
 * integer literal stays an integer. An integer compared with a scaled decimal gains that scale.
 * The new ordinal is the one just appended. [[scalar]] is the same set [[SqlConvert.aggregate]]
 * excludes, so a listed scalar is not classified as an aggregate.
 */
private[sql] object SqlExpr:

  /**
   * Like [[side]], but trims trailing fractional zeros when the expression is a decimal literal.
   */
  private[sql] def factorSide(expr: Expression, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.unwrap(expr) match
      case value: DoubleValue =>
        frame.bind(ColumnExpr.Lit(trimmedFractional(value, negative = false)))
      case value: SignedExpression =>
        val sign = value.getSign
        value.getExpression match
          case inner: DoubleValue if sign == '-' || sign == '+' =>
            frame.bind(ColumnExpr.Lit(trimmedFractional(inner, sign == '-')))
          case _ => side(expr, frame)
      case _ => side(expr, frame)

  private def trimmedFractional(value: DoubleValue, negative: Boolean): ColumnLiteral =
    DecimalLiteral.trimTrailingZeros(fractional(value, negative))

  private[sql] def side(expr: Expression, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.unwrap(expr) match
      case column: Column => (frame, SqlConvert.columnOrdinal(frame, column))
      case value: LongValue => frame.bind(ColumnExpr.Lit(intLiteral(value.getValue)))
      case parameter: JdbcParameter => SqlParams.project(parameter, frame)
      case value: DoubleValue => frame.bind(ColumnExpr.Lit(fractional(value, negative = false)))
      case value: SignedExpression => signedSide(value, frame)
      case value: StringValue =>
        SqlDate.bindLiteral(value, frame).getOrElse(SqlConvert.unsupported(value))
      case cast: CastExpression => SqlCast.bind(cast, frame)
      case add: Addition =>
        SqlDate.bindLiteral(add, frame).getOrElse(binary(add, frame, ColumnExpr.Add.apply))
      case sub: Subtraction =>
        SqlDate.bindLiteral(sub, frame).getOrElse(binary(sub, frame, ColumnExpr.Sub.apply))
      case mul: Multiplication => binary(mul, frame, ColumnExpr.Mul.apply)
      case div: Division => divide(div, frame)
      case mod: Modulo => remainder(mod, frame)
      case pipe: Pipe => SqlString.bindPipe(pipe, frame)
      case extract: ExtractExpression => extractOf(extract, frame)
      case function: Function =>
        binder(function) match
          case Some(bind) => bind(frame)
          case None => lengthOf(function, frame)
      case trim: TrimFunction => SqlString.bindTrim(trim, frame)
      case searched: CaseExpression => SqlCase.bind(searched, frame)
      case select: ParenthesedSelect =>
        SqlCorrelate
          .place(select, frame)
          .getOrElse(
            SqlScalar.column(select, frame).getOrElse(SqlConvert.unsupported(select)),
          )
      case isNull: IsNullExpression => SqlPred.isNullOf(isNull, frame)
      case like: LikeExpression => SqlPred.condition(like, frame)
      case and: AndExpression => SqlPred.condition(and, frame)
      case or: OrExpression => SqlPred.condition(or, frame)
      case not: NotExpression => SqlPred.condition(not, frame)
      case between: Between => SqlPred.condition(between, frame)
      case in: InExpression => SqlPred.condition(in, frame)
      case _: EqualsTo | _: NotEqualsTo | _: GreaterThan | _: GreaterThanEquals | _: MinorThan |
          _: MinorThanEquals =>
        SqlPred.condition(expr, frame)
      case other => SqlConvert.unsupported(other)

  private val extractParts: Vector[(Vector[String], Int => ColumnExpr, String)] = Vector(
    (Vector("year"), ColumnExpr.Year.apply, "year"),
    (Vector("month"), ColumnExpr.Month.apply, "month"),
    (Vector("day"), ColumnExpr.Day.apply, "day"),
    (Vector("hour"), ColumnExpr.Hour.apply, "hour"),
    (Vector("second"), ColumnExpr.Second.apply, "second"),
    (Vector("minute"), ColumnExpr.Minute.apply, "minute"),
    (Vector("dow", "dayofweek"), ColumnExpr.Dow.apply, "dow"),
    (Vector("doy", "dayofyear"), ColumnExpr.Doy.apply, "doy"),
    (Vector("quarter"), ColumnExpr.Quarter.apply, "quarter"),
    (Vector("week"), ColumnExpr.Week.apply, "week"),
    (Vector("isodow"), ColumnExpr.Isodow.apply, "isodow"),
    (Vector("isoyear"), ColumnExpr.Isoyear.apply, "isoyear"),
  )

  private[sql] def extractOf(
      extract: ExtractExpression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    val name = extract.getName
    extractParts
      .collectFirst {
        case (names, part, label) if names.exists(SqlString.named(name, _)) => (part, label)
      } match
      case Some((part, label)) => datePart(extract, frame, part, label)
      case None => SqlConvert.unsupported(extract)

  private def datePart(
      extract: ExtractExpression,
      frame: SqlConvert.Frame,
      part: Int => ColumnExpr,
      name: String,
  ): (SqlConvert.Frame, Int) =
    val inner = extract.getExpression
    if inner == null then SqlConvert.unsupported(extract)
    val (placed, ordinal) = side(inner, frame)
    val kind = SqlConvert.kindAt(placed, ordinal)
    if partKind(kind, name) then placed.bind(part(ordinal))
    else throw ScarletFailure.unsupported(s"$name of $kind is not supported")

  /** Minute keeps an int64 epoch and a time. The other parts use [[dateKind]]. */
  private def partKind(kind: ColumnKind, name: String): Boolean =
    if name == "minute" then
      kind match
        case ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time => true
        case _ => false
    else dateKind(kind, name == "hour" || name == "second")

  private def dateKind(kind: ColumnKind, clock: Boolean): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp => true
    case ColumnKind.Time => clock
    case ColumnKind.Float64 | ColumnKind.Float32 | ColumnKind.Bool | ColumnKind.Utf8 |
        ColumnKind.Decimal(_, _) | ColumnKind.Binary | ColumnKind.Uuid =>
      false

  /**
   * True when a function is bound as a scalar, including date_trunc, the host replace, and the
   * listed string and coalesce functions. Length stays the fallback and is not in this set.
   */
  private[sql] def scalar(function: Function): Boolean = binder(function).isDefined

  /**
   * Scalar functions in match order. The first binder that claims the name wins. Length is last so
   * a more specific name is not classified as `length`.
   */
  private val functions: Vector[
    (Function => Boolean, (Function, SqlConvert.Frame) => (SqlConvert.Frame, Int)),
  ] =
    Vector(
      (dateTrunc, truncMinute),
      (SqlTrunc.mentioned, SqlTrunc.bind),
      (exactHost, replaceHost),
      (SqlSubstring.mentioned, SqlSubstring.bind),
      (SqlCoalesce.mentioned, SqlCoalesce.bind),
      (SqlString.mentioned, SqlString.bind),
      (SqlTextCall.mentioned, SqlTextCall.bind),
      (SqlPosition.mentioned, SqlPosition.bind),
      (SqlConcatWs.mentioned, SqlConcatWs.bind),
      (modFunction, modOf),
      (SqlRound.mentioned, SqlRound.bind),
      (SqlMath.mentioned, SqlMath.bind),
      (SqlDateDiff.mentioned, SqlDateDiff.bind),
      (SqlDate.mentioned, SqlDate.bind),
      (SqlRegexp.mentioned, SqlRegexp.bind),
      (iifFunction, iifOf),
      (length, lengthOf),
    )

  private def binder(
      function: Function,
  ): Option[SqlConvert.Frame => (SqlConvert.Frame, Int)] =
    functions.collectFirst {
      case (claims, bind) if claims(function) => frame => bind(function, frame)
    }

  private[sql] def dateTrunc(function: Function): Boolean =
    SqlString.named(function.getName, "date_trunc")

  private[sql] def truncMinute(
      function: Function,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    SqlConvert.scalarFunction(function)
    val args = SqlConvert.arguments(function)
    if args.size != 2 then SqlConvert.unsupported(function)
    args.headOption match
      case Some(text: StringValue) if text.getValue.equalsIgnoreCase("minute") => ()
      case Some(other) => SqlConvert.unsupported(other)
      case None => SqlConvert.unsupported(function)
    val column = args.drop(1).headOption.getOrElse(SqlConvert.unsupported(function))
    val (placed, ordinal) = side(column, frame)
    SqlConvert.kindAt(placed, ordinal) match
      case ColumnKind.Int64 | ColumnKind.Timestamp =>
        placed.bind(ColumnExpr.TruncMinute(ordinal))
      case other => throw ScarletFailure.unsupported(s"minute of $other is not supported")

  private[sql] def exactHost(function: Function): Boolean =
    val name = function.getName
    if name == null || !name.equalsIgnoreCase("regexp_replace") then false
    else if function.isDistinct || function.isUnique then false
    else
      val args = SqlConvert.arguments(function)
      args.size == 3 &&
      textIs(args.lift(1), HostText.pattern) &&
      textIs(args.lift(2), HostText.replacement)

  private def textIs(expr: Option[Expression], text: String): Boolean = expr match
    case Some(value: StringValue) => value.getValue.equals(text)
    case _ => false

  private def replaceHost(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    val column =
      SqlConvert.arguments(function).headOption.getOrElse(SqlConvert.unsupported(function))
    val (placed, ordinal) = side(column, frame)
    SqlConvert.kindAt(placed, ordinal) match
      case ColumnKind.Utf8 => placed.bind(ColumnExpr.Host(ordinal))
      case other => throw ScarletFailure.unsupported(s"replace of $other is not supported")

  /** `IIF(cond, a, b)` is `CASE WHEN cond THEN a ELSE b END`, so arm widening applies as-is. */
  private def iifFunction(function: Function): Boolean =
    SqlString.named(function.getName, "iif") && !function.isDistinct && !function.isUnique &&
      SqlConvert.arguments(function).size == 3

  private def iifOf(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if !iifFunction(function) then SqlConvert.unsupported(function)
    val args = SqlConvert.arguments(function)
    val (cond, thenArm, elseArm) =
      (args.lift(0), args.lift(1), args.lift(2)) match
        case (Some(c), Some(t), Some(e)) => (c, t, e)
        case _ => SqlConvert.unsupported(function)
    val searched = new CaseExpression(new WhenClause(cond, thenArm))
    searched.setElseExpression(elseArm)
    SqlCase.bind(searched, frame)

  private[sql] def length(function: Function): Boolean =
    SqlString.named(function.getName, "length") && !function.isDistinct && !function.isUnique

  private def lengthOf(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if !length(function) then SqlConvert.unsupported(function)
    val arg = SqlConvert.arguments(function) match
      case List(only) => only
      case _ => SqlConvert.unsupported(function)
    val (placed, ordinal) = side(arg, frame)
    placed.bind(ColumnExpr.Len(ordinal))

  /**
   * Division by a literal zero, as DuckDB answers it: `x / 0` is infinity with the sign of `x`,
   * and `0 / 0` is NaN, all as a double. The division kernels refuse a zero divisor, so a
   * numeric dividend is rewritten to `cast(x as double) * infinity`, which the multiplication
   * kernels evaluate by the same IEEE rules and keep nulls null. Any other divisor, or a
   * non-numeric dividend, binds as before.
   */
  private def divide(expr: Division, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    zeroSign(expr.getRightExpression) match
      case Some(negative) =>
        val (leftFrame, left) = side(expr.getLeftExpression, frame)
        if SqlExpr.numericKind(SqlConvert.kindAt(leftFrame, left)) then
          val (castFrame, casted) = leftFrame.bind(ColumnExpr.Cast(left, ColumnKind.Float64))
          val (infFrame, inf) = castFrame.bind(
            ColumnExpr.Lit(
              ColumnLiteral.Float64(
                if negative then Double.NegativeInfinity else Double.PositiveInfinity,
              ),
            ),
          )
          infFrame.bind(ColumnExpr.Mul(casted, inf))
        else binary(expr, frame, ColumnExpr.Div.apply)
      case None => binary(expr, frame, ColumnExpr.Div.apply)

  /** `Some(negative)` when `expr` is a signed or unsigned literal zero, else `None`. */
  private def zeroSign(expr: Expression): Option[Boolean] =
    SqlConvert.unwrap(expr) match
      case value: LongValue => if value.getValue == 0L then Some(false) else None
      case value: DoubleValue => if value.getValue == 0.0 then Some(false) else None
      case signed: SignedExpression =>
        SqlConvert.unwrap(signed.getExpression) match
          case value: LongValue if value.getValue == 0L => Some(signed.getSign == '-')
          case value: DoubleValue if value.getValue == 0.0 => Some(signed.getSign == '-')
          case _ => None
      case _ => None

  /** True for an int, long, float, or decimal kind. */
  private def numericKind(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
        ColumnKind.Decimal(_, _) =>
      true
    case _ => false

  /**
   * Integer `%` and the function form `MOD(a, b)` are `a - (a / b) * b`, which truncates toward
   * zero. A zero divisor fails in the division. A null input stays null. Any other kind stays
   * refused.
   */
  private def remainder(expr: Modulo, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if zeroSign(expr.getRightExpression).isDefined then
      throw ScarletFailure.unsupported("divide by zero")
    val (leftFrame, left) = side(expr.getLeftExpression, frame)
    val (rightFrame, right) = side(expr.getRightExpression, leftFrame)
    if !whole(SqlConvert.kindAt(rightFrame, left)) || !whole(SqlConvert.kindAt(rightFrame, right))
    then SqlConvert.unsupported(expr)
    remainderOf(rightFrame, left, right)

  private def remainderOf(
      frame: SqlConvert.Frame,
      left: Int,
      right: Int,
  ): (SqlConvert.Frame, Int) =
    val (quoted, quot) = frame.bind(ColumnExpr.Div(left, right))
    val (product, prod) = quoted.bind(ColumnExpr.Mul(quot, right))
    product.bind(ColumnExpr.Sub(left, prod))

  private def modFunction(function: Function): Boolean =
    SqlString.named(function.getName, "mod") && !function.isDistinct && !function.isUnique

  private def modOf(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.scalarFunction(function)
    SqlConvert.arguments(function) match
      case List(leftExpr, rightExpr) =>
        if zeroSign(rightExpr).isDefined then
          throw ScarletFailure.unsupported("divide by zero")
        val (leftFrame, left) = side(leftExpr, frame)
        val (rightFrame, right) = side(rightExpr, leftFrame)
        if !whole(SqlConvert.kindAt(rightFrame, left)) ||
          !whole(SqlConvert.kindAt(rightFrame, right))
        then SqlConvert.unsupported(function)
        remainderOf(rightFrame, left, right)
      case _ => SqlConvert.unsupported(function)

  private def whole(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 => true
    case _ => false

  private def binary(
      expr: BinaryExpression,
      frame: SqlConvert.Frame,
      op: (Int, Int) => ColumnExpr,
  ): (SqlConvert.Frame, Int) =
    bindBinary(expr, frame, op, side)

  /** Lower a binary node through `leaf` for each side, then bind the compute. */
  private[sql] def bindBinary(
      expr: BinaryExpression,
      frame: SqlConvert.Frame,
      op: (Int, Int) => ColumnExpr,
      leaf: (Expression, SqlConvert.Frame) => (SqlConvert.Frame, Int),
  ): (SqlConvert.Frame, Int) =
    val (leftFrame, left) = leaf(expr.getLeftExpression, frame)
    val (rightFrame, right) = leaf(expr.getRightExpression, leftFrame)
    rightFrame.bind(op(left, right))

  private[sql] def typedLiteral(expr: Expression, kind: ColumnKind): Option[ColumnLiteral] =
    SqlConvert.unwrap(expr) match
      case value: LongValue => Some(literalFor(value.getValue, kind))
      case value: SignedExpression if value.getSign == '-' || value.getSign == '+' =>
        signedTypedLiteral(value, kind, negative = value.getSign == '-')
      case value: DoubleValue =>
        kind match
          case ColumnKind.Float64 => Some(ColumnLiteral.Float64(value.getValue))
          case ColumnKind.Float32 => Some(ColumnLiteral.Float32(value.getValue.toFloat))
          case ColumnKind.Decimal(_, _) => Some(fractional(value, negative = false))
          case _ => None
      case parameter: JdbcParameter =>
        val bound = SqlParams.get(parameter)
        if bound == SqlParam.Null then None
        else
          SqlParams.toLiteral(bound, kind) match
            case Some(literal) => Some(literal)
            case None => throw ScarletFailure.user(s"parameter is not a $kind")
      case value: StringValue =>
        kind match
          case ColumnKind.Utf8 => Some(ColumnLiteral.Utf8(value.getValue))
          case ColumnKind.Uuid =>
            val text = value.getValue
            if text == null then SqlConvert.unsupported(value)
            else
              try
                val (msb, lsb) = UuidRule.parse(text)
                Some(ColumnLiteral.Uuid(msb, lsb))
              catch
                case error: IllegalArgumentException =>
                  throw ScarletFailure.user(error.getMessage, error)
          case _ => SqlDate.literal(value, kind)
      case other => SqlDate.literal(other, kind)

  private[sql] def literalFor(value: Long, kind: ColumnKind): ColumnLiteral = kind match
    case ColumnKind.Int32 =>
      if value < Int.MinValue || value > Int.MaxValue then
        throw ScarletFailure.user(s"$value does not fit an int column")
      ColumnLiteral.Int32(value.toInt)
    case ColumnKind.Int64 => ColumnLiteral.Int64(value)
    case ColumnKind.Float64 => ColumnLiteral.Float64(value.toDouble)
    case ColumnKind.Float32 => ColumnLiteral.Float32(value.toFloat)
    case ColumnKind.Decimal(precision, scale) =>
      ColumnLiteral.Decimal(precision, scale, DecimalRules.fromLong(value, precision, scale))
    case other => throw ScarletFailure.unsupported(s"$other is not supported")

  private[sql] def intLiteral(value: Long): ColumnLiteral =
    if value >= Int.MinValue && value <= Int.MaxValue then ColumnLiteral.Int32(value.toInt)
    else ColumnLiteral.Int64(value)

  private def signedTypedLiteral(
      value: SignedExpression,
      kind: ColumnKind,
      negative: Boolean,
  ): Option[ColumnLiteral] = value.getExpression match
    case inner: LongValue =>
      if negative then Some(literalFor(-inner.getValue, kind))
      else if kind == ColumnKind.Float32 then Some(literalFor(inner.getValue, kind))
      else None
    case inner: DoubleValue => signedFraction(inner, kind, negative)
    case inner: JdbcParameter => signedLiteral(inner, negative, kind)
    case _ => None

  private def signedLiteral(
      parameter: JdbcParameter,
      negative: Boolean,
      kind: ColumnKind,
  ): Option[ColumnLiteral] =
    SqlParams.signed(parameter, negative) match
      case SqlParam.Null => None
      case bound =>
        SqlParams.toLiteral(bound, kind) match
          case Some(literal) => Some(literal)
          case None => throw ScarletFailure.user(s"parameter is not a $kind")

  private def signedSide(
      value: SignedExpression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    val sign = value.getSign
    value.getExpression match
      case inner: LongValue if sign == '-' =>
        frame.bind(ColumnExpr.Lit(intLiteral(-inner.getValue)))
      case inner: DoubleValue if sign == '-' || sign == '+' =>
        frame.bind(ColumnExpr.Lit(fractional(inner, sign == '-')))
      case inner: JdbcParameter if sign == '-' || sign == '+' =>
        SqlParams.projectSigned(inner, sign == '-', frame)
      case other =>
        if sign == '+' then side(other, frame)
        else if sign == '-' then negateSide(other, frame)
        else SqlConvert.unsupported(other)

  /**
   * `-x` for a non-literal operand: bind `x`, then lower `0 - x`. Non-numeric kinds still refuse.
   */
  private def negateSide(
      expr: Expression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    val (placed, ordinal) = side(expr, frame)
    val kind = SqlConvert.kindAt(placed, ordinal)
    kind match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
          ColumnKind.Decimal(_, _) =>
        val (zeroFrame, zero) = placed.bind(ColumnExpr.Lit(literalFor(0L, kind)))
        zeroFrame.bind(ColumnExpr.Sub(zero, ordinal))
      case _ => SqlConvert.unsupported(expr)

  /**
   * A signed fractional token beside a decimal or Float32 column. The Float32 literal is `toFloat`
   * of the signed token, so the compare stays in Float32. Any other kind stays unmatched.
   */
  private def signedFraction(
      value: DoubleValue,
      kind: ColumnKind,
      negative: Boolean,
  ): Option[ColumnLiteral] = kind match
    case ColumnKind.Decimal(_, _) => Some(fractional(value, negative))
    case ColumnKind.Float32 =>
      val magnitude = value.getValue.toFloat
      val signed = if negative then -magnitude else magnitude
      Some(ColumnLiteral.Float32(signed))
    case _ => None

  private def fractional(value: DoubleValue, negative: Boolean): ColumnLiteral =
    val parsed = DecimalLiteral.parse(value.toString)
    if negative then DecimalLiteral.negate(parsed) else parsed
