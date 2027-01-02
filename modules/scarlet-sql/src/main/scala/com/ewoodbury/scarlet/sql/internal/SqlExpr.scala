package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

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
    frame.groups.flatMap(_.find(expr)) match
      case Some(ordinal) => (frame, ordinal)
      case None => computed(expr, frame)

  private def computed(expr: Expression, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.unwrap(expr) match
      case column: Column => (frame, SqlConvert.columnOrdinal(frame, column))
      case value: LongValue => frame.bind(ColumnExpr.Lit(intLiteral(value.getValue)))
      case value: BooleanValue => frame.bind(ColumnExpr.Lit(ColumnLiteral.Bool(value.getValue)))
      case parameter: JdbcParameter => SqlParams.project(parameter, frame)
      case value: DoubleValue => frame.bind(ColumnExpr.Lit(fractional(value, negative = false)))
      case value: SignedExpression => signedSide(value, frame)
      case value: StringValue =>
        frame.bind(ColumnExpr.Lit(ColumnLiteral.Utf8(value.getValue.replace("''", "'"))))
      case cast: CastExpression => SqlCast.bind(cast, frame)
      case add: Addition =>
        SqlDate
          .bindLiteral(add, frame)
          .orElse(SqlInterval.bind(add, frame))
          .getOrElse(SqlDateMath.add(add, frame))
      case sub: Subtraction =>
        SqlDate
          .bindLiteral(sub, frame)
          .orElse(SqlInterval.bind(sub, frame))
          .getOrElse(SqlDateMath.subtract(sub, frame))
      case mul: Multiplication => binary(mul, frame, ColumnExpr.Mul.apply)
      case div: Division => divide(div, frame)
      case div: IntegerDivision => divideWhole(div, frame)
      case mod: Modulo => remainder(mod, frame)
      case pipe: Pipe => SqlString.bindPipe(pipe, frame)
      case extract: ExtractExpression => extractOf(extract, frame)
      case function: Function =>
        binder(function) match
          case Some(bind) => bind(function, frame)
          case None => lengthOf(function, frame)
      case array: ArrayExpression => SqlNested.bindArray(array, frame)
      case get: RowGetExpression => SqlNested.bindField(get, frame)
      case trim: TrimFunction => SqlString.bindTrim(trim, frame)
      // Only the select list and ORDER BY run after the rows that a window reads are known.
      case analytic: AnalyticExpression if frame.windowed => SqlWindow.bind(analytic, frame)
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
      case exists: ExistsExpression => SqlExists.asBool(exists, frame)
      case _: EqualsTo | _: NotEqualsTo | _: GreaterThan | _: GreaterThanEquals | _: MinorThan |
          _: MinorThanEquals =>
        SqlPred.condition(expr, frame)
      case other => SqlConvert.unsupported(other)

  private[sql] def extractOf(
      extract: ExtractExpression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    val name = extract.getName
    if name == null then SqlConvert.unsupported(extract)
    name.toLowerCase(Locale.ROOT) match
      case "year" => datePart(extract, frame, ColumnExpr.Year.apply, "year")
      case "month" => datePart(extract, frame, ColumnExpr.Month.apply, "month")
      case "day" => datePart(extract, frame, ColumnExpr.Day.apply, "day")
      case "hour" => datePart(extract, frame, ColumnExpr.Hour.apply, "hour")
      case "second" => datePart(extract, frame, ColumnExpr.Second.apply, "second")
      case "minute" => datePart(extract, frame, ColumnExpr.Minute.apply, "minute")
      case "dow" | "dayofweek" => datePart(extract, frame, ColumnExpr.Dow.apply, "dow")
      case "doy" | "dayofyear" => datePart(extract, frame, ColumnExpr.Doy.apply, "doy")
      case "quarter" => datePart(extract, frame, ColumnExpr.Quarter.apply, "quarter")
      case "week" => datePart(extract, frame, ColumnExpr.Week.apply, "week")
      case "isodow" => datePart(extract, frame, ColumnExpr.Isodow.apply, "isodow")
      case "isoyear" => datePart(extract, frame, ColumnExpr.Isoyear.apply, "isoyear")
      case _ => SqlConvert.unsupported(extract)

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
    case ColumnKind.Unsupported(_) | _: ColumnKind.Nested => false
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

  private type Bind = (Function, SqlConvert.Frame) => (SqlConvert.Frame, Int)

  /**
   * The binder of a scalar function, in match order: the first one that claims the name wins.
   * Length is last so a more specific name is not classified as `length`.
   *
   * This is a chain and not a table, because a table would make a class for every function when
   * the first query runs. The names of the plain aggregates come first, so that a query without
   * scalar functions loads none of these objects.
   */
  private def binder(function: Function): Option[Bind] =
    if plainAggregate(function.getName) then None
    else if SqlUserCall.mentioned(function) then Some(SqlUserCall.bind)
    else if dateTrunc(function) then Some(truncMinute)
    else if SqlTrunc.mentioned(function) then Some(SqlTrunc.bind)
    else if exactHost(function) then Some(replaceHost)
    else if SqlSubstring.mentioned(function) then Some(SqlSubstring.bind)
    else if SqlCoalesce.mentioned(function) then Some(SqlCoalesce.bind)
    else if SqlString.mentioned(function) then Some(SqlString.bind)
    else if SqlTextCall.mentioned(function) then Some(SqlTextCall.bind)
    else if SqlPosition.mentioned(function) then Some(SqlPosition.bind)
    else if SqlConcatWs.mentioned(function) then Some(SqlConcatWs.bind)
    else if modFunction(function) then Some(modOf)
    else if SqlRound.mentioned(function) then Some(SqlRound.bind)
    else if SqlMath.mentioned(function) then Some(SqlMath.bind)
    else if SqlDateDiff.mentioned(function) then Some(SqlDateDiff.bind)
    else if SqlDate.mentioned(function) then Some(SqlDate.bind)
    else if SqlRegexp.mentioned(function) then Some(SqlRegexp.bind)
    else if iifFunction(function) then Some(iifOf)
    else if SqlNested.mentioned(function) then Some(SqlNested.bind)
    else if length(function) then Some(lengthOf)
    else None

  /** Names that no binder in [[binder]] claims. */
  private def plainAggregate(name: String): Boolean =
    SqlString.named(name, "count") || SqlString.named(name, "sum") ||
      SqlString.named(name, "min") || SqlString.named(name, "max") ||
      SqlString.named(name, "avg") || SqlConvert.spreadOf(name).isDefined

  private[sql] def dateTrunc(function: Function): Boolean =
    SqlString.named(function.getName, "date_trunc")

  private[sql] def truncMinute(
      function: Function,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    SqlConvert.scalarFunction(function)
    val args = SqlConvert.arguments(function)
    if args.size != 2 then SqlConvert.unsupported(function)
    val unit = args.headOption match
      case Some(text: StringValue) => text.getValue.toLowerCase(Locale.ROOT)
      case Some(other) => SqlConvert.unsupported(other)
      case None => SqlConvert.unsupported(function)
    val column = args.drop(1).headOption.getOrElse(SqlConvert.unsupported(function))
    val (placed, ordinal) = side(column, frame)
    val kind = SqlConvert.kindAt(placed, ordinal)
    unit match
      case "minute" =>
        kind match
          case ColumnKind.Int64 | ColumnKind.Timestamp =>
            placed.bind(ColumnExpr.TruncMinute(ordinal))
          case other => throw ScarletFailure.unsupported(s"minute of $other is not supported")
      case "day" => truncDate(placed, ordinal, kind, DateUnits.Day)
      case "week" => truncDate(placed, ordinal, kind, DateUnits.Week)
      case "month" => truncDate(placed, ordinal, kind, DateUnits.Month)
      case "quarter" => truncDate(placed, ordinal, kind, DateUnits.Quarter)
      case "year" => truncDate(placed, ordinal, kind, DateUnits.Year)
      case _ => SqlConvert.unsupported(args.headOption.getOrElse(function))

  private def truncDate(
      frame: SqlConvert.Frame,
      ordinal: Int,
      kind: ColumnKind,
      unit: Int,
  ): (SqlConvert.Frame, Int) =
    kind match
      case ColumnKind.Date | ColumnKind.Timestamp =>
        frame.bind(ColumnExpr.TruncDate(ordinal, unit))
      case other => throw ScarletFailure.unsupported(s"date_trunc of $other is not supported")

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
    SqlNested.listLength(placed, ordinal).getOrElse(placed.bind(ColumnExpr.Len(ordinal)))

  /**
   * Integer `%` and the function form `MOD(a, b)` truncate toward zero, except for a literal
   * divisor of `1` or `-1`, whose remainder is always 0 and is written as `a * 0` so a null
   * dividend stays null. Any other divisor binds a [[ColumnExpr.Rem]], whose kernel returns 0 for
   * `MinValue % -1` instead of evaluating the division, which refuses. A zero divisor fails. A
   * null input stays null. Any other kind stays refused.
   */
  private def remainder(expr: Modulo, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    val (leftFrame, left) = side(expr.getLeftExpression, frame)
    val (rightFrame, right) = side(expr.getRightExpression, leftFrame)
    if !whole(SqlConvert.kindAt(rightFrame, left)) || !whole(SqlConvert.kindAt(rightFrame, right))
    then SqlConvert.unsupported(expr)
    remainderOf(rightFrame, left, right, expr.getRightExpression)

  private def remainderOf(
      frame: SqlConvert.Frame,
      left: Int,
      right: Int,
      divisor: Expression,
  ): (SqlConvert.Frame, Int) =
    if unitDivisor(divisor) then
      // `a % 1` and `a % -1` are always 0, and `a * 0` keeps a null dividend null, where
      // `a - (a / b) * b` would divide `Int.MinValue` by `-1` and overflow.
      val zero = SqlConvert.kindAt(frame, left) match
        case ColumnKind.Int64 => ColumnLiteral.Int64(0L)
        case _ => ColumnLiteral.Int32(0)
      val (zeroFrame, zeroReg) = frame.bind(ColumnExpr.Lit(zero))
      zeroFrame.bind(ColumnExpr.Mul(left, zeroReg))
    else frame.bind(ColumnExpr.Rem(left, right))

  /** True when `expr` is a literal `1` or `-1`, signed or not. */
  private def unitDivisor(expr: Expression): Boolean =
    SqlConvert.unwrap(expr) match
      case value: LongValue => value.getValue == 1L || value.getValue == -1L
      case signed: SignedExpression =>
        SqlConvert.unwrap(signed.getExpression) match
          case value: LongValue => value.getValue == 1L
          case _ => false
      case _ => false

  private def modFunction(function: Function): Boolean =
    SqlString.named(function.getName, "mod") && !function.isDistinct && !function.isUnique

  private def modOf(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.scalarFunction(function)
    SqlConvert.arguments(function) match
      case List(leftExpr, rightExpr) =>
        val (leftFrame, left) = side(leftExpr, frame)
        val (rightFrame, right) = side(rightExpr, leftFrame)
        if !whole(SqlConvert.kindAt(rightFrame, left)) ||
          !whole(SqlConvert.kindAt(rightFrame, right))
        then SqlConvert.unsupported(function)
        remainderOf(rightFrame, left, right, rightExpr)
      case _ => SqlConvert.unsupported(function)

  private def whole(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 => true
    case _ => false

  /**
   * `/` is a float for whole numbers and decimals, as in DuckDB. With a `Float32` on either side
   * the kinds decide.
   */
  private def divide(expr: Division, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    val (leftFrame, left) = side(expr.getLeftExpression, frame)
    val (rightFrame, right) = side(expr.getRightExpression, leftFrame)
    val single =
      List(left, right).exists(at => SqlConvert.kindAt(rightFrame, at) == ColumnKind.Float32)
    if single then rightFrame.bind(ColumnExpr.Div(left, right))
    else
      val (first, floatLeft) = asFloat(rightFrame, left)
      val (second, floatRight) = asFloat(first, right)
      second.bind(ColumnExpr.Div(floatLeft, floatRight))

  private def asFloat(frame: SqlConvert.Frame, at: Int): (SqlConvert.Frame, Int) =
    SqlConvert.kindAt(frame, at) match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Decimal(_, _) =>
        frame.bind(ColumnExpr.Cast(at, ColumnKind.Float64))
      case _ => (frame, at)

  /** `//` drops the fraction, and a zero divisor fails. Only whole numbers have it. */
  private def divideWhole(
      expr: IntegerDivision,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    val (leftFrame, left) = side(expr.getLeftExpression, frame)
    val (rightFrame, right) = side(expr.getRightExpression, leftFrame)
    if !whole(SqlConvert.kindAt(rightFrame, left)) || !whole(SqlConvert.kindAt(rightFrame, right))
    then throw ScarletFailure.unsupported("the // operator divides whole numbers only")
    rightFrame.bind(ColumnExpr.Div(left, right))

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
      case _: Addition | _: Subtraction | _: Multiplication =>
        foldedLiteral(expr, kind).orElse(SqlDate.literal(expr, kind))
      case other => SqlDate.literal(other, kind)

  /** A constant `+`, `-`, or `*` of number literals folded to one literal of `kind`, or `None`. */
  private[sql] def foldedLiteral(expr: Expression, kind: ColumnKind): Option[ColumnLiteral] =
    foldNumber(expr).flatMap(folded => foldedLiteralOf(folded, kind))

  private def foldedLiteralOf(folded: Folded, kind: ColumnKind): Option[ColumnLiteral] =
    kind match
      case ColumnKind.Int32 =>
        folded.whole.flatMap { value =>
          if value >= Int.MinValue && value <= Int.MaxValue then
            Some(ColumnLiteral.Int32(value.toInt))
          else None
        }
      case ColumnKind.Int64 => folded.whole.map(ColumnLiteral.Int64.apply)
      case ColumnKind.Float64 => Some(ColumnLiteral.Float64(folded.toDouble))
      case ColumnKind.Float32 => Some(ColumnLiteral.Float32(folded.toDouble.toFloat))
      case ColumnKind.Decimal(precision, scale) => folded.decimal(precision, scale)
      case _ => None

  private def foldNumber(expr: Expression): Option[Folded] =
    SqlConvert.unwrap(expr) match
      case value: LongValue => Some(FoldedInt(value.getValue))
      case value: DoubleValue =>
        try Some(FoldedDec(new java.math.BigDecimal(value.toString)))
        catch case _: NumberFormatException => None
      case signed: SignedExpression =>
        signed.getExpression match
          case inner if signed.getSign == '-' => foldNumber(inner).flatMap(_.negate)
          case inner if signed.getSign == '+' => foldNumber(inner)
          case _ => None
      case add: Addition =>
        foldNumber(add.getLeftExpression).flatMap { left =>
          foldNumber(add.getRightExpression).flatMap(right => left.plus(right))
        }
      case sub: Subtraction =>
        foldNumber(sub.getLeftExpression).flatMap { left =>
          foldNumber(sub.getRightExpression).flatMap(right => left.minus(right))
        }
      case mul: Multiplication =>
        foldNumber(mul.getLeftExpression).flatMap { left =>
          foldNumber(mul.getRightExpression).flatMap(right => left.times(right))
        }
      case _ => None

  private sealed trait Folded:
    def negate: Option[Folded]
    def plus(other: Folded): Option[Folded]
    def minus(other: Folded): Option[Folded]
    def times(other: Folded): Option[Folded]
    def toDouble: Double
    def whole: Option[Long]
    def decimal(precision: Int, scale: Int): Option[ColumnLiteral]

  private case class FoldedInt(value: Long) extends Folded:
    def negate: Option[Folded] =
      try Some(FoldedInt(Math.negateExact(value)))
      catch case _: ArithmeticException => None
    def plus(other: Folded): Option[Folded] = other match
      case FoldedInt(found) =>
        try Some(FoldedInt(Math.addExact(value, found)))
        catch case _: ArithmeticException => None
      case FoldedDec(found) => Some(FoldedDec(java.math.BigDecimal.valueOf(value).add(found)))
    def minus(other: Folded): Option[Folded] = other match
      case FoldedInt(found) =>
        try Some(FoldedInt(Math.subtractExact(value, found)))
        catch case _: ArithmeticException => None
      case FoldedDec(found) => Some(FoldedDec(java.math.BigDecimal.valueOf(value).subtract(found)))
    def times(other: Folded): Option[Folded] = other match
      case FoldedInt(found) =>
        try Some(FoldedInt(Math.multiplyExact(value, found)))
        catch case _: ArithmeticException => None
      case FoldedDec(found) => Some(FoldedDec(java.math.BigDecimal.valueOf(value).multiply(found)))
    def toDouble: Double = value.toDouble
    def whole: Option[Long] = Some(value)
    def decimal(precision: Int, scale: Int): Option[ColumnLiteral] =
      try
        val unscaled =
          java.math.BigDecimal
            .valueOf(value)
            .setScale(scale, java.math.RoundingMode.UNNECESSARY)
            .unscaledValue
            .longValueExact
        if DecimalRules.fits(unscaled, precision) then
          Some(ColumnLiteral.Decimal(precision, scale, unscaled))
        else None
      catch case _: ArithmeticException => None

  private case class FoldedDec(value: java.math.BigDecimal) extends Folded:
    def negate: Option[Folded] = Some(FoldedDec(value.negate))
    def plus(other: Folded): Option[Folded] = Some(FoldedDec(value.add(other.asDec)))
    def minus(other: Folded): Option[Folded] = Some(FoldedDec(value.subtract(other.asDec)))
    def times(other: Folded): Option[Folded] = Some(FoldedDec(value.multiply(other.asDec)))
    def toDouble: Double = value.doubleValue
    def whole: Option[Long] =
      try Some(value.setScale(0, java.math.RoundingMode.UNNECESSARY).longValueExact)
      catch case _: ArithmeticException => None
    def decimal(precision: Int, scale: Int): Option[ColumnLiteral] =
      try
        val unscaled =
          value.setScale(scale, java.math.RoundingMode.UNNECESSARY).unscaledValue.longValueExact
        if DecimalRules.fits(unscaled, precision) then
          Some(ColumnLiteral.Decimal(precision, scale, unscaled))
        else None
      catch case _: ArithmeticException => None

  private implicit class FoldedOps(folded: Folded):
    def asDec: java.math.BigDecimal = folded match
      case FoldedInt(value) => java.math.BigDecimal.valueOf(value)
      case FoldedDec(value) => value

  private[sql] def literalFor(value: Long, kind: ColumnKind): ColumnLiteral = kind match
    case ColumnKind.Int32 =>
      if value < Int.MinValue || value > Int.MaxValue then
        throw ScarletFailure.user(s"$value does not fit an int column")
      ColumnLiteral.Int32(value.toInt)
    case ColumnKind.Int64 => ColumnLiteral.Int64(value)
    case ColumnKind.Float64 => ColumnLiteral.Float64(value.toDouble)
    case ColumnKind.Float32 => ColumnLiteral.Float32(value.toFloat)
    case ColumnKind.Decimal(precision, scale) if precision > DecimalRules.MaxPrecision =>
      val exact = java.math.BigDecimal.valueOf(value).setScale(scale)
      Decimal38.literal(precision, scale, exact.unscaledValue)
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
