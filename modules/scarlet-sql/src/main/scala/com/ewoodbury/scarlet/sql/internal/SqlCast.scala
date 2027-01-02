package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.statement.create.table.ColDataType

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * `CAST` of a column or expression onto the existing [[ColumnExpr.Cast]] compute.
 *
 * Numeric conversions that the kernel already runs and that agree with DuckDB: int and long among
 * themselves; int, long, float, or double to float or double; int or long to `decimal(p, s)`;
 * decimal to double; a decimal of more than 18 digits, as a sum is, to a shorter one. A string
 * casts to int, long, real, double, or `decimal(p, s)`: spaces, a sign, a fraction, and an
 * exponent follow DuckDB, and a fraction rounds half away from zero. Invalid text and a value that
 * does not fit fail. Float and double cast to `decimal(p, s)` the same way. Float or double to an
 * integer rounds half to even on the exact binary value; a decimal to an integer rounds half away
 * from zero on the exact value; either rounds first and then refuses a value that does not fit,
 * naming the value and the kind, and a NaN or an infinity refuses the same way. Temporal
 * conversions: a string to DATE, TIMESTAMP, or TIME parses `YYYY-MM-DD`,
 * `YYYY-MM-DD[T ]HH:MM:SS[.ffffff]`, or `HH:MM:SS[.ffffff]`; DATE to TIMESTAMP is midnight;
 * TIMESTAMP to DATE truncates toward its day, flooring before the epoch; DATE, TIMESTAMP, or TIME
 * to varchar formats, and a date year outside 0001..9999 has no text; a temporal cast to itself is
 * the identity. Timestamp text in this cast uses a space instead of `T`. A number beside a
 * temporal kind is refused in both directions. A date, timestamp, or time literal still folds in
 * [[SqlDate]]. `CAST` to an unsized varchar (`text`, `string`) runs for int, long, bool, string,
 * decimal, date, timestamp, and time: digits, `true`/`false`, identity, the decimal's scale, the
 * I/O text forms, and null stays null. Float to varchar stays refused, because DuckDB prints it
 * differently. A string casts to boolean: `true`, `false`, `t`, `f`, `1`, `0`, `yes`, `no`, `y`,
 * `n` in any case; anything else fails. `BINARY`, `BYTEA`, and `UUID` targets are the identity for
 * a column of that kind only: a string literal or another kind is refused, and no cast from text
 * to binary or uuid runs. A string of `0` and `1` cast to `BIT`, then to `INTEGER`, `BIGINT`,
 * `FLOAT`, or `DOUBLE`, is that bit value: the integer is the binary number, and a float
 * reinterprets the bits, zero-padded on the left. A plain varchar of the same digits stays a
 * decimal. A bit string longer than the target is refused by name. A sized varchar or a conversion
 * the kernel does not run names the node. A `decimal` target must name precision and scale, at
 * most 18 digits. A `NULL` operand is a typed null of the target kind, for every target `kindOf`
 * recognizes; a target it does not recognize, such as a sized varchar, stays refused.
 *
 * `TRY_CAST` is the same cast, except a value that does not parse or does not fit becomes a typed
 * null instead of failing. A literal is a string, an integer, a fractional token, or one under a
 * sign; the value is evaluated here, with the same rounding and range rules the kernel applies. A
 * non-literal operand runs as [[ColumnExpr.TryCast]], so a bad value in a column becomes null for
 * that row on every path. A float or double column to an integer rounds ties to even on the exact
 * binary value, a decimal column rounds half away from zero, and a numeric literal to an integer
 * rounds half away from zero, as DuckDB does.
 */
private[sql] object SqlCast:

  private val DecimalName =
    """(?i)^(decimal|numeric|dec)\s*(?:\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\))?$""".r

  def bind(cast: CastExpression, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if isTryCast(cast) then tryBind(cast, frame)
    else
      bitToNumber(cast, frame)
        .orElse(SqlDate.bindLiteral(cast, frame))
        .getOrElse(column(cast, frame))

  /**
   * `'00001111'::BIT::INTEGER` is 15, not the decimal 1111. Only a string literal of bit digits
   * folds here. A varchar column still casts through the decimal parser.
   */
  private def bitToNumber(
      cast: CastExpression,
      frame: SqlConvert.Frame,
  ): Option[(SqlConvert.Frame, Int)] =
    kindOf(cast.getColDataType).filter(bitTarget).flatMap { to =>
      SqlConvert.unwrap(cast.getLeftExpression) match
        case bits: CastExpression if bitType(bits) =>
          SqlConvert.unwrap(bits.getLeftExpression) match
            case value: StringValue =>
              Some(frame.bind(ColumnExpr.Lit(bitLiteral(value.getValue, to))))
            case _ => None
        case _ => None
    }

  private def bitTarget(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 => true
    case _ => false

  private def bitType(cast: CastExpression): Boolean =
    val typ = cast.getColDataType
    typ != null && typ.getDataType != null && typ.getDataType.trim.equalsIgnoreCase("bit") &&
    (typ.getArgumentsStringList == null || typ.getArgumentsStringList.isEmpty)

  private def bitLiteral(text: String, to: ColumnKind): ColumnLiteral =
    val bits = if text.isEmpty then "0" else text
    if bits.exists(ch => ch != '0' && ch != '1') then
      throw ScarletFailure.user(s"'$text' is not a BIT")
    to match
      case ColumnKind.Int32 => ColumnLiteral.Int32(bitInteger(bits, 32, "INTEGER").toInt)
      case ColumnKind.Int64 => ColumnLiteral.Int64(bitInteger(bits, 64, "BIGINT"))
      case ColumnKind.Float32 =>
        if bits.length > 32 then throw ScarletFailure.user(s"BIT '$text' does not fit FLOAT")
        val pattern = new java.math.BigInteger(padBits(bits, 32), 2).intValue
        ColumnLiteral.Float32(java.lang.Float.intBitsToFloat(pattern))
      case ColumnKind.Float64 =>
        if bits.length > 64 then throw ScarletFailure.user(s"BIT '$text' does not fit DOUBLE")
        val pattern = new java.math.BigInteger(padBits(bits, 64), 2).longValue
        ColumnLiteral.Float64(java.lang.Double.longBitsToDouble(pattern))
      case _ => throw ScarletFailure.unsupported(s"CAST of BIT to $to is not supported")

  private def padBits(bits: String, width: Int): String =
    if bits.length >= width then bits else "0" * (width - bits.length) + bits

  /** Shorter than `width` is an unsigned magnitude. Exactly `width` bits are two's complement. */
  private def bitInteger(bits: String, width: Int, name: String): Long =
    if bits.length > width then throw ScarletFailure.user(s"BIT '$bits' does not fit $name")
    val value = new java.math.BigInteger(bits, 2)
    if bits.length == width && bits.charAt(0) == '1' then
      value.subtract(java.math.BigInteger.ONE.shiftLeft(width)).longValueExact()
    else value.longValueExact()

  private def isTryCast(cast: CastExpression): Boolean =
    Option(cast.keyword).exists(_.equalsIgnoreCase("try_cast"))

  private def tryBind(cast: CastExpression, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if cast.getFormat != null then SqlConvert.unsupported(cast)
    val inner = cast.getLeftExpression
    if inner == null then SqlConvert.unsupported(cast)
    val to = kindOf(cast.getColDataType).getOrElse(SqlConvert.unsupported(cast))
    if SqlString.isNull(inner) then typedNull(to, frame)
    else
      literalOf(inner).filter { lit =>
        evaluatedTarget(to) && staticAllowed(kindOfLiteral(lit), to)
      } match
        case Some(lit) =>
          tryEvaluate(lit, to) match
            case Some(value) => frame.bind(ColumnExpr.Lit(value))
            case None => typedNull(to, frame)
        case None => tryColumn(cast, frame)

  /**
   * Pairs a literal `TRY_CAST` evaluates here: the pairs `CAST` runs, plus numeric to numeric. A
   * numeric literal resizes and rounds here, so pairs the kernel refuses (decimal or float to an
   * integer, decimal to decimal) still evaluate with DuckDB's rounding.
   */
  private def staticAllowed(from: ColumnKind, to: ColumnKind): Boolean =
    allowed(from, to) || (isNumeric(from) && isNumeric(to))

  private def isNumeric(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
        ColumnKind.Decimal(_, _) =>
      true
    case _ => false

  /** Targets a literal `TRY_CAST` evaluates here; other targets run as `CAST`. */
  private def evaluatedTarget(to: ColumnKind): Boolean =
    to match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
          ColumnKind.Decimal(_, _) | ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time |
          ColumnKind.Bool =>
        true
      case _ => false

  /** A typed null of the target kind, as a `CAST` of `NULL`. */
  private def typedNull(to: ColumnKind, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    to match
      case ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time =>
        val (placed, ordinal) = SqlString.nullText(frame)
        placed.bind(ColumnExpr.Cast(ordinal, to))
      case _ => SqlParams.nullColumn(to, frame)

  private def literalOf(expr: Expression): Option[ColumnLiteral] =
    SqlConvert.unwrap(expr) match
      case value: StringValue => Option(value.getValue).map(ColumnLiteral.Utf8.apply)
      case value: LongValue => Some(SqlExpr.intLiteral(value.getValue))
      case value: DoubleValue => decimalLiteral(value.toString, negative = false)
      case value: SignedExpression if value.getSign == '-' || value.getSign == '+' =>
        val negative = value.getSign == '-'
        value.getExpression match
          case inner: LongValue =>
            Some(
              if negative then SqlExpr.intLiteral(-inner.getValue)
              else SqlExpr.intLiteral(inner.getValue),
            )
          case inner: DoubleValue => decimalLiteral(inner.toString, negative)
          case _ => None
      case _ => None

  private def decimalLiteral(token: String, negative: Boolean): Option[ColumnLiteral] =
    try
      if (
          token.indexOf('e') >= 0 || token.indexOf('E') >= 0 || token.endsWith(".") ||
          token.startsWith(".")
        )
      then decimalFromExponent(token, negative)
      else
        val parsed = DecimalLiteral.parse(token)
        Some(if negative then DecimalLiteral.negate(parsed) else parsed)
    catch case _: IllegalArgumentException => None

  /** A fractional token with an exponent, or a dot at an edge, as an exact decimal. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def decimalFromExponent(token: String, negative: Boolean): Option[ColumnLiteral] =
    try
      val exact = new java.math.BigDecimal(token)
      var unscaled = exact.unscaledValue()
      var scale = exact.scale()
      if (scale < 0) then
        unscaled = unscaled.multiply(java.math.BigInteger.TEN.pow(-scale))
        scale = 0
      val value = unscaled.longValueExact()
      val precision = math.max(scale, value.toString.length)
      if (precision > DecimalRules.MaxPrecision || scale > DecimalRules.MaxPrecision) then None
      else if (!DecimalRules.fits(value, precision)) then None
      else
        val signed = if negative then Math.negateExact(value) else value
        Some(ColumnLiteral.Decimal(precision, scale, signed))
    catch case _: IllegalArgumentException | _: ArithmeticException => None

  private def kindOfLiteral(lit: ColumnLiteral): ColumnKind = lit match
    case ColumnLiteral.Int32(_) => ColumnKind.Int32
    case ColumnLiteral.Int64(_) => ColumnKind.Int64
    case ColumnLiteral.Float32(_) => ColumnKind.Float32
    case ColumnLiteral.Float64(_) => ColumnKind.Float64
    case ColumnLiteral.Decimal(precision, scale, _) => ColumnKind.Decimal(precision, scale)
    case ColumnLiteral.Utf8(_) => ColumnKind.Utf8
    case ColumnLiteral.Date(_) => ColumnKind.Date
    case ColumnLiteral.Timestamp(_) => ColumnKind.Timestamp
    case ColumnLiteral.Time(_) => ColumnKind.Time
    case _ => ColumnKind.Bool

  private def tryEvaluate(lit: ColumnLiteral, to: ColumnKind): Option[ColumnLiteral] =
    lit match
      case ColumnLiteral.Utf8(text) => textTo(text, to)
      case other => numericTo(other, to)

  private def textTo(text: String, to: ColumnKind): Option[ColumnLiteral] =
    val body = text.trim
    to match
      case ColumnKind.Int32 =>
        wholeText(body).flatMap(v =>
          try Some(ColumnLiteral.Int32(v.intValueExact()))
          catch case _: ArithmeticException => None,
        )
      case ColumnKind.Int64 =>
        wholeText(body).flatMap(v =>
          try Some(ColumnLiteral.Int64(v.longValueExact()))
          catch case _: ArithmeticException => None,
        )
      case ColumnKind.Float32 =>
        tryTo[Float](body, b => floatText(b).toFloat).map(ColumnLiteral.Float32.apply)
      case ColumnKind.Float64 =>
        tryTo[Double](body, floatText).map(ColumnLiteral.Float64.apply)
      case ColumnKind.Decimal(precision, scale) =>
        parseDecimal(body, precision, scale).map(v => ColumnLiteral.Decimal(precision, scale, v))
      case ColumnKind.Date => DateRule.parseDateText(body).map(ColumnLiteral.Date.apply)
      case ColumnKind.Timestamp =>
        DateRule
          .parseMicros(body)
          .orElse(DateRule.parseDay(body).map(_.toLong * 86_400_000_000L))
          .map(ColumnLiteral.Timestamp.apply)
      case ColumnKind.Time => DateRule.parseTime(body).map(ColumnLiteral.Time.apply)
      case ColumnKind.Bool => BoolText.parse(text).map(ColumnLiteral.Bool.apply)
      case _ => None

  /** A whole number as an exact decimal: a hex integer, or digits with underscores dropped. */
  private def wholeText(body: String): Option[java.math.BigDecimal] =
    hexValue(body) match
      case Some(value) => Some(new java.math.BigDecimal(value))
      case None =>
        try
          Some(
            new java.math.BigDecimal(dropUnderscores(body))
              .setScale(0, java.math.RoundingMode.HALF_UP),
          )
        catch case _: IllegalArgumentException => None

  /** A `0x` integer, signed, or `None` for any other text. */
  private def hexValue(body: String): Option[java.math.BigInteger] =
    val negative = body.startsWith("-")
    val digits = if (body.startsWith("+") || negative) then body.substring(1) else body
    if (digits.length > 2 && digits.startsWith("0x") && digits.substring(2).forall(isHex)) then
      val value = new java.math.BigInteger(digits.substring(2), 16)
      Some(if negative then value.negate() else value)
    else None

  private def isHex(ch: Char): Boolean =
    (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f') || (ch >= 'A' && ch <= 'F')

  private def floatText(body: String): Double =
    body.toLowerCase(Locale.ROOT) match
      case "inf" | "+inf" | "infinity" | "+infinity" => Double.PositiveInfinity
      case "-inf" | "-infinity" => Double.NegativeInfinity
      case "nan" => Double.NaN
      case _ => java.lang.Double.parseDouble(dropUnderscores(body))

  private def dropUnderscores(body: String): String = body.replace("_", "")

  private def parseDecimal(body: String, precision: Int, scale: Int): Option[Long] =
    if body.isEmpty then None
    else
      hexValue(body) match
        case Some(value) => scaleBigDecimal(new java.math.BigDecimal(value), precision, scale)
        case None =>
          try scaleBigDecimal(new java.math.BigDecimal(dropUnderscores(body)), precision, scale)
          catch case _: IllegalArgumentException => None

  private def scaleBigDecimal(
      exact: java.math.BigDecimal,
      precision: Int,
      scale: Int,
  ): Option[Long] =
    try
      val rounded = exact.setScale(scale, java.math.RoundingMode.HALF_UP)
      val unscaled = rounded.unscaledValue.longValueExact()
      if DecimalRules.fits(unscaled, precision) then Some(unscaled) else None
    catch case _: IllegalArgumentException | _: ArithmeticException => None

  private def tryTo[T](body: String, parse: String => T): Option[T] =
    if body.isEmpty then None
    else
      try Some(parse(body))
      catch case _: IllegalArgumentException | _: ArithmeticException => None

  private def numericTo(lit: ColumnLiteral, to: ColumnKind): Option[ColumnLiteral] =
    // A float literal rounds ties to even on the exact binary value; a decimal rounds half away.
    val mode = lit match
      case ColumnLiteral.Float32(_) | ColumnLiteral.Float64(_) => java.math.RoundingMode.HALF_EVEN
      case _ => java.math.RoundingMode.HALF_UP
    exactOf(lit).flatMap { value =>
      to match
        case ColumnKind.Int32 =>
          tryToBigDecimal(value) { exact =>
            exact.setScale(0, mode).intValueExact()
          }.map(ColumnLiteral.Int32.apply)
        case ColumnKind.Int64 =>
          tryToBigDecimal(value) { exact =>
            exact.setScale(0, mode).longValueExact()
          }.map(ColumnLiteral.Int64.apply)
        case ColumnKind.Float32 => Some(ColumnLiteral.Float32(value.doubleValue.toFloat))
        case ColumnKind.Float64 => Some(ColumnLiteral.Float64(value.doubleValue))
        case ColumnKind.Decimal(precision, scale) =>
          scaleBigDecimal(value, precision, scale).map(v =>
            ColumnLiteral.Decimal(precision, scale, v),
          )
        case _ => None
    }

  private def tryToBigDecimal[T](value: java.math.BigDecimal)(
      f: java.math.BigDecimal => T,
  ): Option[T] =
    try Some(f(value))
    catch case _: IllegalArgumentException | _: ArithmeticException => None

  private def exactOf(lit: ColumnLiteral): Option[java.math.BigDecimal] = lit match
    case ColumnLiteral.Int32(v) => Some(java.math.BigDecimal.valueOf(v.toLong))
    case ColumnLiteral.Int64(v) => Some(java.math.BigDecimal.valueOf(v))
    case ColumnLiteral.Decimal(_, scale, v) =>
      Some(new java.math.BigDecimal(java.math.BigInteger.valueOf(v), scale))
    case ColumnLiteral.Float32(v) => Some(new java.math.BigDecimal(v.toDouble))
    case ColumnLiteral.Float64(v) => Some(new java.math.BigDecimal(v))
    case _ => None

  private def column(cast: CastExpression, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if cast.getFormat != null then SqlConvert.unsupported(cast)
    val inner = cast.getLeftExpression
    if inner == null then SqlConvert.unsupported(cast)
    val to = kindOf(cast.getColDataType).getOrElse(SqlConvert.unsupported(cast))
    if SqlString.isNull(inner) then typedNull(to, frame)
    else
      timestampVarchar(inner, to, frame) match
        case Some(bound) => bound
        case None =>
          textColumn(cast, inner, to, frame, literalText = stringLiteral(inner))

  /**
   * A whole-second timestamp literal is an int64 second count. Cast to varchar keeps the
   * microsecond value so the text is the timestamp, not those digits.
   */
  private def timestampVarchar(
      inner: Expression,
      to: ColumnKind,
      frame: SqlConvert.Frame,
  ): Option[(SqlConvert.Frame, Int)] =
    if to != ColumnKind.Utf8 then None
    else
      SqlConvert.unwrap(inner) match
        case cast: CastExpression if cast.isTimeStamp =>
          SqlDate.literal(cast, ColumnKind.Timestamp).map { value =>
            val (placed, ordinal) = frame.bind(ColumnExpr.Lit(value))
            placed.bind(ColumnExpr.Cast(ordinal, ColumnKind.Utf8))
          }
        case _ => None

  private def stringLiteral(inner: Expression): Boolean =
    SqlConvert.unwrap(inner) match
      case _: StringValue => true
      case _ => false

  /**
   * The cast operand. A boolean literal becomes a bool column here, so `CAST(true AS varchar)` and
   * `CAST(true AS boolean)` run. Other expressions use the text or expression path.
   */
  private def operand(
      inner: Expression,
      to: ColumnKind,
      frame: SqlConvert.Frame,
      literalText: Boolean,
  ): (SqlConvert.Frame, Int) =
    SqlConvert.unwrap(inner) match
      case value: BooleanValue =>
        frame.bind(ColumnExpr.Lit(ColumnLiteral.Bool(value.getValue)))
      case _ if to == ColumnKind.Utf8 || literalText => SqlString.sideText(inner, frame)
      case _ => SqlExpr.side(inner, frame)

  private def textColumn(
      cast: CastExpression,
      inner: Expression,
      to: ColumnKind,
      frame: SqlConvert.Frame,
      literalText: Boolean,
  ): (SqlConvert.Frame, Int) =
    if (to == ColumnKind.Binary || to == ColumnKind.Uuid) && literalText then
      SqlConvert.unsupported(cast)
    // A quoted literal is text. The cast parses it. Date-shaped literals still fold above.
    val (placed, ordinal) = operand(inner, to, frame, literalText)
    val from = SqlConvert.kindAt(placed, ordinal)
    (from, to) match
      case (short: ColumnKind.Decimal, target: ColumnKind.Decimal) =>
        SqlDecimal.resize(placed, ordinal, short, target)
      case _ =>
        if !allowed(from, to) then SqlConvert.unsupported(cast)
        placed.bind(ColumnExpr.Cast(ordinal, to))

  private def tryColumn(cast: CastExpression, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if cast.getFormat != null then SqlConvert.unsupported(cast)
    val inner = cast.getLeftExpression
    if inner == null then SqlConvert.unsupported(cast)
    val to = kindOf(cast.getColDataType).getOrElse(SqlConvert.unsupported(cast))
    if SqlString.isNull(inner) then typedNull(to, frame)
    else
      timestampVarchar(inner, to, frame) match
        case Some(bound) => bound
        case None =>
          val literalText = stringLiteral(inner)
          val (placed, ordinal) = operand(inner, to, frame, literalText)
          val from = SqlConvert.kindAt(placed, ordinal)
          if !tryAllowed(from, to) then SqlConvert.unsupported(cast)
          placed.bind(ColumnExpr.TryCast(ordinal, to))

  /**
   * `TRY_CAST` column pairs: every `CAST` pair, plus float or double to an integer, decimal to an
   * integer or a float, a decimal resized to a decimal, and bool to an integer.
   */
  private def tryAllowed(from: ColumnKind, to: ColumnKind): Boolean =
    allowed(from, to) ||
      (from match
        case ColumnKind.Float32 | ColumnKind.Float64 =>
          to == ColumnKind.Int32 || to == ColumnKind.Int64
        case ColumnKind.Decimal(_, _) =>
          to == ColumnKind.Int32 || to == ColumnKind.Float32 || to.isInstanceOf[ColumnKind.Decimal]
        case ColumnKind.Bool =>
          to == ColumnKind.Int32 || to == ColumnKind.Int64 || to == ColumnKind.Bool
        case _ => false)

  private[sql] def kindOf(typ: ColDataType): Option[ColumnKind] =
    if typ == null || typ.getDataType == null then None
    else
      val dims = Option(typ.getArrayData).map(_.size).getOrElse(0)
      baseKindOf(typ).map(kind =>
        (0 until dims).foldLeft(kind)((inner, _) => ColumnKind.List(inner)),
      )

  private def baseKindOf(typ: ColDataType): Option[ColumnKind] =
    val name = typ.getDataType.trim.toLowerCase(Locale.ROOT)
    val sized = typ.getArgumentsStringList != null && !typ.getArgumentsStringList.isEmpty
    name match
      case "varchar" | "text" | "string" | "character varying" if !sized => Some(ColumnKind.Utf8)
      case "int" | "integer" | "int4" | "int32" | "signed" => Some(ColumnKind.Int32)
      case "bigint" | "int8" | "int64" | "long" => Some(ColumnKind.Int64)
      case "real" | "float4" | "float" => Some(ColumnKind.Float32)
      case "double" | "float8" | "double precision" => Some(ColumnKind.Float64)
      case "date" => Some(ColumnKind.Date)
      case "boolean" | "bool" => Some(ColumnKind.Bool)
      case "timestamp" | "timestamp without time zone" => Some(ColumnKind.Timestamp)
      case "time" | "time without time zone" => Some(ColumnKind.Time)
      case "binary" | "bytea" if !sized => Some(ColumnKind.Binary)
      case "uuid" if !sized => Some(ColumnKind.Uuid)
      case DecimalName(_, precision, scale) if precision != null =>
        decimalKind(precision, Option(scale).getOrElse("0"))
      case _ => None

  private def decimalKind(precisionText: String, scaleText: String): Option[ColumnKind] =
    try
      val precision = precisionText.toInt
      val scale = scaleText.toInt
      DecimalRules.checkInput(precision, scale)
      Some(ColumnKind.Decimal(precision, scale))
    catch case _: IllegalArgumentException | _: NumberFormatException => None

  private def allowed(from: ColumnKind, to: ColumnKind): Boolean = (from, to) match
    case (
          ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Bool | ColumnKind.Utf8,
          ColumnKind.Utf8,
        ) =>
      true
    case (ColumnKind.Int32 | ColumnKind.Int64, ColumnKind.Decimal(_, _)) => true
    case (ColumnKind.Decimal(_, _), ColumnKind.Float64) => true
    case (ColumnKind.Decimal(from, _), ColumnKind.Decimal(_, _)) =>
      from > DecimalRules.MaxPrecision
    case (ColumnKind.Decimal(_, _), ColumnKind.Utf8) => true
    case (
          ColumnKind.Utf8,
          ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64,
        ) =>
      true
    case (ColumnKind.Utf8, ColumnKind.Decimal(_, _)) => true
    case (ColumnKind.Float32 | ColumnKind.Float64, ColumnKind.Decimal(_, _)) => true
    case (ColumnKind.Int32 | ColumnKind.Int64, ColumnKind.Int32 | ColumnKind.Int64) => true
    case (ColumnKind.Float32 | ColumnKind.Float64, ColumnKind.Int32 | ColumnKind.Int64) => true
    case (ColumnKind.Decimal(_, _), ColumnKind.Int32 | ColumnKind.Int64) => true
    case (
          ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64,
          ColumnKind.Float32 | ColumnKind.Float64,
        ) =>
      true
    case (ColumnKind.Utf8, ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time) => true
    case (ColumnKind.Utf8, ColumnKind.Bool) => true
    case (ColumnKind.Bool, ColumnKind.Bool) => true
    case (ColumnKind.Date, ColumnKind.Timestamp) => true
    case (ColumnKind.Timestamp, ColumnKind.Date) => true
    case (ColumnKind.Date, ColumnKind.Date) => true
    case (ColumnKind.Timestamp, ColumnKind.Timestamp) => true
    case (ColumnKind.Time, ColumnKind.Time) => true
    case (ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time, ColumnKind.Utf8) => true
    case (ColumnKind.Binary, ColumnKind.Binary) => true
    case (ColumnKind.Uuid, ColumnKind.Uuid) => true
    case (ColumnKind.Utf8, to: ColumnKind.List) if textListTarget(to) => true
    case (_: ColumnKind.List, ColumnKind.Utf8) => true
    case (from: ColumnKind.List, to: ColumnKind.List) =>
      from == to || allowed(from.element, to.element)
    case _ => false

  private def textListTarget(kind: ColumnKind.List): Boolean = kind.element match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
        ColumnKind.Bool | ColumnKind.Utf8 | ColumnKind.Date | ColumnKind.Timestamp |
        ColumnKind.Time | ColumnKind.Decimal(_, _) =>
      true
    case nested: ColumnKind.List => textListTarget(nested)
    case _ => false
