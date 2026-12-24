package com.ewoodbury.scarlet.sql

import net.sf.jsqlparser.expression.{JdbcParameter, SignedExpression, StringValue}
import net.sf.jsqlparser.statement.Statement
import net.sf.jsqlparser.util.deparser.{ExpressionDeParser, SelectDeParser, StatementDeParser}

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * One bound value for a `?` placeholder.
 *
 * The statement stays text. A value is never parsed as SQL. Beside a column it converts to that
 * column's kind the same way a literal does: an integer takes the column's scale, a string beside
 * text stays text, and a date-shaped string or a date parameter takes the temporal kind of the
 * column.
 */
enum SqlParam:
  case Null
  case Int(value: Long)
  case Fractional(value: Double)
  case Bool(value: Boolean)
  case Text(value: String)
  case Bytes(value: BinaryBytes)
  case Date(days: scala.Int)
  case Timestamp(micros: Long)
  case Time(micros: Long)
  case Uuid(msb: Long, lsb: Long)

/**
 * The parameters bound for the statement currently converting on this thread.
 *
 * Indexes are the 1-based positions JSQLParser assigns. `?` is positional. `?2` is that fixed
 * index. A count or index that does not match the list is a user error.
 */
private[sql] object SqlParams:

  private val scoped = new ThreadLocal[IndexedSeq[SqlParam]]

  /** Binds `params` for `body` and restores the previous list afterwards. */
  def using[A](params: Seq[SqlParam])(body: => A): A =
    val previous = Option(scoped.get)
    scoped.set(params.toIndexedSeq)
    try body
    finally
      previous match
        case Some(value) => scoped.set(value)
        case None => scoped.remove()

  /**
   * Refuses a count or index mismatch, then runs `body` with `params` bound. Parsing goes through
   * the shared cache, so a repeated statement does not call the parser again.
   */
  def checked[A](statement: String, params: Seq[SqlParam])(body: => A): A =
    bind(placeholders(SqlSubstring.parse(statement)), params)(body)

  /** Refuses mixed `?` / `?n` placeholders and a repeated index. */
  def shape(slots: Vector[(Int, Boolean)]): Unit =
    val bare = slots.exists((_, fixed) => !fixed)
    val indexed = slots.exists((_, fixed) => fixed)
    if bare && indexed then
      throw ScarletFailure.user("a sql statement cannot mix ? and ?n parameters")
    val indexes = slots.map(_._1)
    if indexes.distinct.size != indexes.size then
      throw ScarletFailure.user("a sql parameter index is repeated")

  /** Checks [[shape]] and the parameter count, then runs `body` with `params` bound. */
  def bind[A](slots: Vector[(Int, Boolean)], params: Seq[SqlParam])(body: => A): A =
    shape(slots)
    val indexes = slots.map(_._1)
    if indexes.size != params.size then
      throw ScarletFailure.user(s"parameter count must be ${indexes.size}, found ${params.size}")
    indexes.foreach { index =>
      if index < 1 || index > params.size then
        throw ScarletFailure.user(s"parameter index $index is outside 1 to ${params.size}")
    }
    using(params)(body)

  /** True when `expr` is a placeholder, a signed placeholder, or a null literal. */
  def isNull(expr: net.sf.jsqlparser.expression.Expression): Boolean =
    SqlConvert.unwrap(expr) match
      case _: net.sf.jsqlparser.expression.NullValue => true
      case param: JdbcParameter => get(param) == SqlParam.Null
      case signed: SignedExpression if signed.getSign == '-' || signed.getSign == '+' =>
        SqlConvert.unwrap(signed.getExpression) match
          case param: JdbcParameter => get(param) == SqlParam.Null
          case _ => false
      case _ => false

  /** The value bound at this placeholder's index. */
  def get(parameter: JdbcParameter): SqlParam =
    val bound = Option(scoped.get).getOrElse {
      throw ScarletFailure.user("a sql parameter is not bound")
    }
    val at = Option(parameter.getIndex)
      .map(_.intValue)
      .getOrElse(throw ScarletFailure.user("a sql parameter needs an index"))
    if at < 1 || at > bound.length then
      throw ScarletFailure.user(s"parameter index $at is outside 1 to ${bound.length}")
    bound.lift(at - 1) match
      case Some(value) => value
      case None =>
        throw ScarletFailure.user(s"parameter index $at is outside 1 to ${bound.length}")

  /**
   * `param` as a literal of `kind`, or none when it is null. A value that cannot take `kind`
   * throws. An integer uses [[SqlExpr.literalFor]]. A string uses the literal binder.
   */
  def toLiteral(param: SqlParam, kind: ColumnKind): Option[ColumnLiteral] = param match
    case SqlParam.Null => None
    case SqlParam.Int(value) => Some(SqlExpr.literalFor(value, kind))
    case SqlParam.Fractional(value) => Some(fraction(value, kind))
    case SqlParam.Bool(value) =>
      kind match
        case ColumnKind.Bool => Some(ColumnLiteral.Bool(value))
        case other => throw ScarletFailure.user(s"a bool parameter is not a $other")
    case SqlParam.Text(text) =>
      Option(text) match
        case None => throw ScarletFailure.user("a string parameter must not be null")
        case Some(found) =>
          SqlExpr.typedLiteral(new StringValue(found), kind) match
            case Some(literal) => Some(literal)
            case None => throw ScarletFailure.user(s"parameter is not a $kind")
    case SqlParam.Bytes(value) =>
      kind match
        case ColumnKind.Binary => Some(ColumnLiteral.Binary(value))
        case other => throw ScarletFailure.user(s"a binary parameter is not a $other")
    case SqlParam.Uuid(msb, lsb) =>
      kind match
        case ColumnKind.Uuid => Some(ColumnLiteral.Uuid(msb, lsb))
        case ColumnKind.Utf8 => Some(ColumnLiteral.Utf8(UuidRule.format(msb, lsb)))
        case other => throw ScarletFailure.user(s"a uuid parameter is not a $other")
    case SqlParam.Date(days) => asText(dayText(days), kind)
    case SqlParam.Timestamp(micros) => asText(timestampText(micros), kind)
    case SqlParam.Time(micros) => asText(timeText(micros), kind)

  /** A placeholder with no peer column, as its own kind. A null has no kind to take. */
  def project(parameter: JdbcParameter, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    get(parameter) match
      case SqlParam.Null => throw ScarletFailure.user("a null parameter needs a column")
      case SqlParam.Int(value) => frame.bind(ColumnExpr.Lit(SqlExpr.intLiteral(value)))
      case SqlParam.Fractional(value) =>
        frame.bind(ColumnExpr.Lit(fractionalLiteral(value)))
      case SqlParam.Bool(value) => frame.bind(ColumnExpr.Lit(ColumnLiteral.Bool(value)))
      case SqlParam.Text(text) =>
        Option(text) match
          case None => throw ScarletFailure.user("a string parameter must not be null")
          case Some(found) => frame.bind(ColumnExpr.Lit(ColumnLiteral.Utf8(found)))
      case SqlParam.Bytes(value) => frame.bind(ColumnExpr.Lit(ColumnLiteral.Binary(value)))
      case SqlParam.Date(days) => bindTemporal(dayText(days), frame, parameter)
      case SqlParam.Timestamp(micros) => bindTemporal(timestampText(micros), frame, parameter)
      case SqlParam.Time(micros) => bindTemporal(timeText(micros), frame, parameter)
      case SqlParam.Uuid(msb, lsb) => frame.bind(ColumnExpr.Lit(ColumnLiteral.Uuid(msb, lsb)))

  /**
   * A parameter under a unary sign. Only numeric values and null bind; another kind names itself.
   */
  def signed(parameter: JdbcParameter, negative: Boolean): SqlParam =
    val bound = get(parameter)
    bound match
      case SqlParam.Null => SqlParam.Null
      case SqlParam.Int(value) =>
        if negative then
          val negated =
            try Math.negateExact(value)
            catch
              case _: ArithmeticException =>
                throw ScarletFailure.user("integer parameter is too small to negate")
          SqlParam.Int(negated)
        else bound
      case SqlParam.Fractional(value) => if negative then SqlParam.Fractional(-value) else bound
      case other =>
        val sign = if negative then "-" else "+"
        throw ScarletFailure.unsupported(
          s"unary $sign of a ${parameterName(other)} parameter is not supported",
        )

  /** A signed placeholder with no peer column. A null takes the default numeric kind. */
  def projectSigned(
      parameter: JdbcParameter,
      negative: Boolean,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    signed(parameter, negative) match
      case SqlParam.Null => nullColumn(ColumnKind.Int32, frame)
      case SqlParam.Int(value) => frame.bind(ColumnExpr.Lit(SqlExpr.intLiteral(value)))
      case SqlParam.Fractional(value) =>
        frame.bind(ColumnExpr.Lit(fractionalLiteral(value)))
      case other =>
        throw ScarletFailure.unsupported(
          s"unary ${if negative then "-" else "+"} of a ${parameterName(other)} parameter " +
            "is not supported",
        )

  /**
   * The placeholder beside `peer`. A column peer supplies the kind, including a null of that kind.
   * Anything else uses [[project]].
   */
  def place(
      parameter: JdbcParameter,
      peer: net.sf.jsqlparser.expression.Expression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    SqlConvert.plainColumn(peer, frame) match
      case Some(ordinal) =>
        val kind = SqlConvert.kindAt(frame, ordinal)
        get(parameter) match
          case SqlParam.Null => nullColumn(kind, frame)
          case other =>
            val literal = toLiteral(other, kind).getOrElse(
              throw ScarletFailure.user(s"parameter is not a $kind"),
            )
            frame.bind(ColumnExpr.Lit(literal))
      case None => project(parameter, frame)

  /**
   * A null of `kind`. The present sample fixes the kind; the false condition selects the null arm,
   * so a later compare with it is unknown.
   */
  def nullColumn(kind: ColumnKind, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    val (withSample, sampleAt) = frame.bind(ColumnExpr.Lit(sampleLiteral(kind)))
    val (withFalse, flag) = withSample.bind(ColumnExpr.Lit(ColumnLiteral.Bool(false)))
    val (decided, yes) = withFalse.bind(ColumnExpr.IsTrue(flag))
    decided.bind(ColumnExpr.Case(yes, Some(sampleAt), None))

  def sampleLiteral(kind: ColumnKind): ColumnLiteral = kind match
    case ColumnKind.Int32 => ColumnLiteral.Int32(0)
    case ColumnKind.Int64 => ColumnLiteral.Int64(0L)
    case ColumnKind.Float64 => ColumnLiteral.Float64(0.0)
    case ColumnKind.Float32 => ColumnLiteral.Float32(0.0f)
    case ColumnKind.Bool => ColumnLiteral.Bool(false)
    case ColumnKind.Utf8 => ColumnLiteral.Utf8("")
    case ColumnKind.Decimal(precision, scale) => ColumnLiteral.Decimal(precision, scale, 0L)
    case ColumnKind.Date => ColumnLiteral.Date(0)
    case ColumnKind.Timestamp => ColumnLiteral.Timestamp(0L)
    case ColumnKind.Time => ColumnLiteral.Time(0L)
    case ColumnKind.Binary => ColumnLiteral.Binary(BinaryBytes.empty)
    case ColumnKind.Uuid => ColumnLiteral.Uuid(0L, 0L)

  /**
   * An unknown bool. A false condition selects the missing else, so the value is null rather than
   * false. A filter that keeps only true drops every row.
   */
  def unknownBool(frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    val (withFalse, no) = frame.bind(ColumnExpr.Lit(ColumnLiteral.Bool(false)))
    val (withTrue, yes) = withFalse.bind(ColumnExpr.Lit(ColumnLiteral.Bool(true)))
    withTrue.bind(ColumnExpr.Case(no, Some(yes), None))

  /** A filter that keeps no row: a false literal compared with true. */
  def nothing(frame: SqlConvert.Frame): SqlConvert.Frame =
    val (built, flag) = frame.bind(ColumnExpr.Lit(ColumnLiteral.Bool(false)))
    built.filter(flag, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))

  /** [[Kind]] of a non-null parameter that converts to `column`, for a BETWEEN bound. */
  def betweenKind(param: SqlParam, column: ColumnKind): Option[String] =
    if param == SqlParam.Null then None
    else
      toLiteral(param, column) match
        case Some(literal) =>
          literal.kind match
            case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
                ColumnKind.Decimal(_, _) =>
              Some("number")
            case ColumnKind.Utf8 => Some("text")
            case ColumnKind.Date | ColumnKind.Timestamp => Some("date")
            case ColumnKind.Time => Some("time")
            case _ => None
        case None => None

  private def asText(text: String, kind: ColumnKind): Option[ColumnLiteral] =
    SqlExpr.typedLiteral(new StringValue(text), kind) match
      case Some(literal) => Some(literal)
      case None => throw ScarletFailure.user(s"parameter is not a $kind")

  private def bindTemporal(
      text: String,
      frame: SqlConvert.Frame,
      parameter: JdbcParameter,
  ): (SqlConvert.Frame, Int) =
    SqlDate
      .bindLiteral(new StringValue(text), frame)
      .getOrElse(SqlConvert.unsupported(parameter))

  private def dayText(days: Int): String = rendered(days, "date", DateRule.dayText)

  private def timestampText(micros: Long): String =
    rendered(micros, "timestamp", DateRule.microsText)

  private def timeText(micros: Long): String = rendered(micros, "time", DateRule.timeText)

  private def rendered[A](value: A, label: String, render: A => Option[String]): String =
    render(value).getOrElse(throw ScarletFailure.user(s"$value is not a $label"))

  private def fraction(value: Double, kind: ColumnKind): ColumnLiteral = kind match
    case ColumnKind.Float64 => ColumnLiteral.Float64(value)
    case ColumnKind.Float32 => ColumnLiteral.Float32(value.toFloat)
    case ColumnKind.Decimal(precision, scale) => decimal(value, precision, scale)
    case other => throw ScarletFailure.unsupported(s"$other is not supported")

  /** `value` at the column's scale. A fraction that is not exact at that scale is a user error. */
  private def decimal(value: Double, precision: Int, scale: Int): ColumnLiteral =
    val token =
      try java.math.BigDecimal.valueOf(value)
      catch
        case _: NumberFormatException =>
          throw ScarletFailure.user(s"parameter is not a decimal($precision, $scale)")
    val scaled =
      try token.setScale(scale, java.math.RoundingMode.UNNECESSARY)
      catch
        case _: ArithmeticException =>
          throw ScarletFailure.user(s"parameter is not a decimal($precision, $scale)")
    val unscaled =
      try scaled.unscaledValue().longValueExact()
      catch
        case _: ArithmeticException =>
          throw ScarletFailure.user(s"parameter is not a decimal($precision, $scale)")
    if !DecimalRules.fits(unscaled, precision) then
      throw ScarletFailure.user(s"decimal value does not fit precision $precision")
    ColumnLiteral.Decimal(precision, scale, unscaled)

  /** A plain decimal token for a fractional parameter, with its sign. */
  private def fractionalLiteral(value: Double): ColumnLiteral =
    if value.isNaN || value.isInfinite then
      throw ScarletFailure.user("a fractional parameter must be finite")
    val negative = value < 0.0
    val magnitude = math.abs(value)
    val plain = java.math.BigDecimal.valueOf(magnitude).stripTrailingZeros().toPlainString
    val token = if plain.indexOf('.') >= 0 then plain else plain + ".0"
    val literal = DecimalLiteral.parse(token)
    if negative then DecimalLiteral.negate(literal) else literal

  private def parameterName(param: SqlParam): String = param match
    case SqlParam.Null => "null"
    case SqlParam.Int(_) => "int"
    case SqlParam.Fractional(_) => "fractional"
    case SqlParam.Bool(_) => "bool"
    case SqlParam.Text(_) => "text"
    case SqlParam.Bytes(_) => "binary"
    case SqlParam.Date(_) => "date"
    case SqlParam.Timestamp(_) => "timestamp"
    case SqlParam.Time(_) => "time"
    case SqlParam.Uuid(_, _) => "uuid"

  private[sql] def placeholders(statement: Statement): Vector[(Int, Boolean)] =
    statement.synchronized {
      walk(statement)
    }

  private def walk(statement: Statement): Vector[(Int, Boolean)] =
    val found = new java.util.ArrayList[java.lang.Integer]()
    val fixed = new java.util.ArrayList[java.lang.Boolean]()
    val buffer = new java.lang.StringBuilder
    val expressions = new ExpressionDeParser():
      override def visit[S](parameter: JdbcParameter, context: S): java.lang.StringBuilder =
        val index = Option(parameter.getIndex)
          .getOrElse(throw ScarletFailure.user("a sql parameter needs an index"))
        val _ = found.add(index)
        val _ = fixed.add(java.lang.Boolean.valueOf(parameter.isUseFixedIndex))
        super.visit(parameter, context)
    val selects = new SelectDeParser(expressions, buffer)
    expressions.setSelectVisitor(selects)
    expressions.setBuilder(buffer)
    val statements = new StatementDeParser(expressions, selects, buffer)
    val _ = statement.accept(statements)
    def copy(at: Int, acc: Vector[(Int, Boolean)]): Vector[(Int, Boolean)] =
      if at == found.size then acc
      else
        copy(
          at + 1,
          acc :+ (found.get(at).intValue, fixed.get(at).booleanValue),
        )
    copy(0, Vector.empty)
