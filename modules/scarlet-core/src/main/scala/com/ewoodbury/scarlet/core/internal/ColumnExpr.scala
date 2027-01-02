package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}

/**
 * One new column computed from columns already in the row.
 *
 * Arithmetic uses the wider input: double, then float, then long, then int. A compare yields bool.
 * Null in an input yields null, except `AND` and `OR`: false decides `AND` and true decides `OR`.
 * `NOT` of null is null. Divide uses that same widening and refuses a present zero divisor. A
 * decimal add, subtract, or multiply stays exact. An int beside a decimal is `decimal(10, 0)`, and
 * a long is `decimal(18, 0)`. A decimal beside a float widens to double. A decimal divide stores
 * 18 digits at a scale from 4 through 8 and rounds half away from zero. `round` rounds half away
 * from zero to `digits` fractional digits, a negative count to tens; an integer keeps its kind.
 * `length` of a string is that string's UTF-16 length. `substring` from a 1-based start for a
 * length uses those same units. A start past the end is empty. The end is exclusive and clamped to
 * the string length. `upper` and `lower` map one Unicode code point at a time; `ß` becomes `ẞ`.
 * Default `trim` drops Unicode space separators from both ends, or from the named end. A second
 * string lists the code points to drop instead. `concat` joins two strings; when `skipNull` is
 * true a null side is dropped and two nulls are empty, and when it is false a null side yields
 * null. `concatWs` joins present strings with a separator; a null separator is null, and when
 * every value is null the result is empty. `left` and `right` take a UTF-16 count from that end of
 * a string; a negative count drops that many units from the other end. A null string or a null
 * count is null. `startsWith` and `endsWith` are case-sensitive bools of two strings; an empty
 * pattern is true, and a null side is null. `position` is the 1-based UTF-16 start of a needle in
 * a string, or 0 if it is missing; an empty needle is 1, and a null side is null. `replace`
 * substitutes each non-overlapping left-to-right occurrence of a search string; an empty search
 * leaves the string, and a null side is null. `translate` maps one Unicode code point at a time; a
 * repeated from character keeps the first mapping, a shorter to list deletes, a longer to list
 * ignores the extra, an empty from leaves the string, and a null side is null. `ascii` is the
 * first Unicode code point, or 0 if the string is empty, and a null string is null. `chr` of an
 * int32 code point is that character; a value outside 0..10FFFF or a UTF-16 surrogate names the
 * code point, and a null code is null. `splitPart` takes a 1-based int or long index; 0 or an
 * out-of-range index is empty, a negative index counts from the end, an empty delimiter splits by
 * Unicode code point, and a null side is null. `repeat` concatenates a positive number of copies
 * of a string; a non-positive count is empty, a result longer than Int.MaxValue units names the
 * count, and a null string or a null count is null. `reverse` is by Unicode grapheme cluster, so a
 * combining mark stays with its base, and a null string is null. `lpad` and `rpad` use a Unicode
 * code-point width; a non-positive width is empty, a longer string is truncated to that many
 * leading code points, an empty pad is an error only when padding is needed, and a null side is
 * null. The one host replace keeps the captured host, and any other pattern stays out. `minute`
 * reads an int64 epoch in seconds, a timestamp's whole seconds, a time of day, or a date, which is
 * midnight so the minute is 0. A truncation to a minute still reads only an int64 epoch in
 * seconds. `year` of an int32 day or a date uses `DateRule.yearOfDay`. `year` of an int64 epoch,
 * or of a timestamp after whole seconds, uses `DateRule.yearOfEpoch`. `month`, `day`, `dow`,
 * `doy`, `quarter`, `week`, `isodow`, and `isoyear` use the matching readers on an int32 day, an
 * int64 epoch, a date, or a timestamp. `hour` and `second` also read a time of day. `hour` and
 * `second` of a day or a date are 0. Year of a time is refused. `dow` is Sunday=0 through
 * Saturday=6. `isodow` is Monday=1 through Sunday=7. `week` is the ISO 8601 week. `isoyear` is the
 * ISO 8601 year of that week. A date literal compared with an int is the day count, and compared
 * with a long is midnight seconds. A searched case has one condition and two arms of one kind: a
 * null condition yields null, and a null chosen arm yields null. The unchosen arm is not read. An
 * int arm is not widened to long. A string compare uses [[CompareOp.text]]. `IS NULL` is a bool
 * that is never null: true when the input is null, false when it is present.
 */
private[scarlet] enum ColumnExpr:
  case Add(left: Int, right: Int)
  case Sub(left: Int, right: Int)
  case Mul(left: Int, right: Int)
  case Div(left: Int, right: Int)
  case Rem(left: Int, right: Int)
  case Round(input: Int, digits: Int)
  case Sqrt(input: Int)
  case Power(left: Int, right: Int)
  case Ln(input: Int)
  case Log10(input: Int)
  case Log2(input: Int)
  case Cbrt(input: Int)
  case LogBase(base: Int, value: Int)
  case Exp(input: Int)
  case Lit(value: ColumnLiteral)
  case Compare(op: CompareOp, left: Int, right: Int)
  case And(left: Int, right: Int)
  case Or(left: Int, right: Int)
  case Not(input: Int)
  case Cast(input: Int, to: ColumnKind)
  case TryCast(input: Int, to: ColumnKind)
  case Len(input: Int)
  case Substr(input: Int, start: Int, length: Int)
  case Host(input: Int)
  case RegexpMatches(input: Int, pattern: String)
  case Upper(input: Int)
  case Lower(input: Int)
  case Trim(input: Int, end: TextTrim, chars: Option[Int])
  case Concat(left: Int, right: Int, skipNull: Boolean)
  case ConcatWs(sep: Int, parts: Vector[Int])
  case Left(input: Int, count: Int)
  case Right(input: Int, count: Int)
  case StartsWith(input: Int, prefix: Int)
  case EndsWith(input: Int, suffix: Int)
  case Contains(input: Int, needle: Int)
  case Position(input: Int, needle: Int)
  case Replace(input: Int, from: Int, to: Int)
  case Translate(input: Int, from: Int, to: Int)
  case Ascii(input: Int)
  case Chr(input: Int)
  case SplitPart(input: Int, delim: Int, index: Int)
  case Repeat(input: Int, count: Int)
  case Reverse(input: Int)
  case Md5(input: Int)
  case Lpad(input: Int, width: Int, pad: Int)
  case Rpad(input: Int, width: Int, pad: Int)
  case Minute(input: Int)
  case TruncMinute(input: Int)
  case Year(input: Int)
  case Month(input: Int)
  case Day(input: Int)
  case Hour(input: Int)
  case Second(input: Int)
  case Dow(input: Int)
  case Doy(input: Int)
  case Quarter(input: Int)
  case Week(input: Int)
  case Isodow(input: Int)
  case Isoyear(input: Int)
  case DateDiff(part: Int, left: Int, right: Int)
  case Case(condition: Int, thenArm: Option[Int], elseArm: Option[Int])
  case IsNull(input: Int)

  /**
   * True only when `input` is true. A null or false input is false, so a later CASE arm can run.
   */
  case IsTrue(input: Int)

  /**
   * One 32-bit half of a long, as a long: `x >> 32` when `high`, else `x & 0xffffffff`. The two
   * sums of an average stay far below 2^63, so it adds long inputs exactly and in any row order.
   */
  case Half(input: Int, high: Boolean)

  /** The greatest whole number at or below `input`, as a float, double, or scale-0 decimal. */
  case Floor(input: Int)

  /** The least whole number at or above `input`, as a float, double, or scale-0 decimal. */
  case Ceil(input: Int)

  /** -1, 0, or 1 for a negative, zero, or positive `input`, as an int32. */
  case Sign(input: Int)

  /**
   * The date of `year`, `month`, and `day`, from int or long parts. A part that makes no calendar
   * date refuses.
   */
  case MakeDate(year: Int, month: Int, day: Int)

  /** The last day of the month of a date or timestamp. */
  case LastDay(input: Int)

  /**
   * Microseconds since the epoch of a day count, an epoch in seconds, a date, or a timestamp, as a
   * long. A day count is midnight; a timestamp keeps its fraction.
   */
  case MicrosOf(input: Int)

  /**
   * The timestamp `input` seconds after the epoch, from an int, long, or float, as a timestamp.
   */
  case ToTimestamp(input: Int)

  /** Field `place` of a struct. A null struct has null fields. */
  case Field(input: Int, place: Int)

  /**
   * The element at a place of a list. The first one is 1, and -1 is the last one. A place outside
   * the list, 0, and a null side are null.
   */
  case Element(input: Int, index: Int)

  /** The value of a key of a map. A key that is not there and a null side are null. */
  case Lookup(input: Int, key: Int)

  /** How many elements a list or entries a map has, as a long. A null one is null. */
  case Size(input: Int)

  /**
   * Whether a list has an element equal to `value`. A null side is null, but for an empty list.
   */
  case HasElement(input: Int, value: Int)

  /**
   * The first place, counting from 1, of an element equal to `value`; a null when there is none.
   */
  case ListPosition(input: Int, value: Int)

  /** Whether some element of the first list equals some element of the second. */
  case ListHasAny(left: Int, right: Int)

  /** Whether every element of the second list is an element of the first. */
  case ListHasAll(left: Int, right: Int)

  /** The distinct elements of the first list that are also in the second, in first-list order. */
  case ListIntersect(left: Int, right: Int)

  /**
   * An exact sum divided once by a count. The result is the double closest to that quotient. A
   * decimal sum cast to double and then divided rounds a second time.
   */
  case Mean(sum: Int, count: Int)

  /**
   * One call to a registered user function over `args`. `mask`, when set, names a bool column:
   * only rows whose mask cell is present and true call the function; the other output cells are
   * null. A primitive null argument also produces null without a call. An object null argument
   * follows the function's `acceptNulls` option. The result kind is the function's declared kind.
   */
  case UserCall(function: UserFunction, args: Vector[Int], mask: Option[Int])

  /** A constant list value. Every row of the result has the same elements. */
  case ListLit(kind: ColumnKind.List, values: Vector[Cell])

  /** A fixed-arity list built from one expression ordinal per element, row by row. */
  case ListBuild(kind: ColumnKind.List, elements: Vector[Int])

private[scarlet] object ColumnExpr:

  /** `expr` with every operand ordinal `o` replaced by `at(o)`. Literal counts are kept. */
  def mapOperands(expr: ColumnExpr, at: Int => Int): ColumnExpr = expr match
    case Add(l, r) => Add(at(l), at(r))
    case Sub(l, r) => Sub(at(l), at(r))
    case Mul(l, r) => Mul(at(l), at(r))
    case Div(l, r) => Div(at(l), at(r))
    case Rem(l, r) => Rem(at(l), at(r))
    case Round(i, digits) => Round(at(i), digits)
    case Sqrt(i) => Sqrt(at(i))
    case Power(l, r) => Power(at(l), at(r))
    case Ln(i) => Ln(at(i))
    case Log10(i) => Log10(at(i))
    case Log2(i) => Log2(at(i))
    case Cbrt(i) => Cbrt(at(i))
    case LogBase(b, v) => LogBase(at(b), at(v))
    case Exp(i) => Exp(at(i))
    case lit: Lit => lit
    case Compare(op, l, r) => Compare(op, at(l), at(r))
    case And(l, r) => And(at(l), at(r))
    case Or(l, r) => Or(at(l), at(r))
    case Not(i) => Not(at(i))
    case Cast(i, to) => Cast(at(i), to)
    case TryCast(i, to) => TryCast(at(i), to)
    case Len(i) => Len(at(i))
    case Substr(i, start, units) => Substr(at(i), start, units)
    case Host(i) => Host(at(i))
    case RegexpMatches(i, pattern) => RegexpMatches(at(i), pattern)
    case Upper(i) => Upper(at(i))
    case Lower(i) => Lower(at(i))
    case Trim(i, end, chars) => Trim(at(i), end, chars.map(at))
    case Concat(l, r, skip) => Concat(at(l), at(r), skip)
    case ConcatWs(sep, parts) => ConcatWs(at(sep), parts.map(at))
    case Left(i, count) => Left(at(i), at(count))
    case Right(i, count) => Right(at(i), at(count))
    case StartsWith(i, p) => StartsWith(at(i), at(p))
    case EndsWith(i, p) => EndsWith(at(i), at(p))
    case Contains(i, p) => Contains(at(i), at(p))
    case Position(i, p) => Position(at(i), at(p))
    case Replace(i, f, t) => Replace(at(i), at(f), at(t))
    case Translate(i, f, t) => Translate(at(i), at(f), at(t))
    case Ascii(i) => Ascii(at(i))
    case Chr(i) => Chr(at(i))
    case SplitPart(i, d, n) => SplitPart(at(i), at(d), at(n))
    case Repeat(i, count) => Repeat(at(i), at(count))
    case Reverse(i) => Reverse(at(i))
    case Md5(i) => Md5(at(i))
    case Lpad(i, w, p) => Lpad(at(i), at(w), at(p))
    case Rpad(i, w, p) => Rpad(at(i), at(w), at(p))
    case Minute(i) => Minute(at(i))
    case TruncMinute(i) => TruncMinute(at(i))
    case Year(i) => Year(at(i))
    case Month(i) => Month(at(i))
    case Day(i) => Day(at(i))
    case Hour(i) => Hour(at(i))
    case Second(i) => Second(at(i))
    case Dow(i) => Dow(at(i))
    case Doy(i) => Doy(at(i))
    case Quarter(i) => Quarter(at(i))
    case Week(i) => Week(at(i))
    case Isodow(i) => Isodow(at(i))
    case Isoyear(i) => Isoyear(at(i))
    case DateDiff(part, l, r) => DateDiff(part, at(l), at(r))
    case Case(c, t, e) => Case(at(c), t.map(at), e.map(at))
    case IsNull(i) => IsNull(at(i))
    case IsTrue(i) => IsTrue(at(i))
    case Half(i, high) => Half(at(i), high)
    case Floor(i) => Floor(at(i))
    case Ceil(i) => Ceil(at(i))
    case Sign(i) => Sign(at(i))
    case MakeDate(y, m, d) => MakeDate(at(y), at(m), at(d))
    case LastDay(i) => LastDay(at(i))
    case MicrosOf(i) => MicrosOf(at(i))
    case ToTimestamp(i) => ToTimestamp(at(i))
    case Field(i, place) => Field(at(i), place)
    case Element(i, index) => Element(at(i), at(index))
    case Lookup(i, key) => Lookup(at(i), at(key))
    case Size(i) => Size(at(i))
    case HasElement(i, value) => HasElement(at(i), at(value))
    case ListPosition(i, value) => ListPosition(at(i), at(value))
    case ListHasAny(l, r) => ListHasAny(at(l), at(r))
    case ListHasAll(l, r) => ListHasAll(at(l), at(r))
    case ListIntersect(l, r) => ListIntersect(at(l), at(r))
    case Mean(sum, count) => Mean(at(sum), at(count))
    case UserCall(function, args, mask) => UserCall(function, args.map(at), mask.map(at))
    case lit: ListLit => lit
    case ListBuild(kind, elements) => ListBuild(kind, elements.map(at))

  /** A decimal sum can be divided once. An integer sum already divides as a double. */
  private def meanSum(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Decimal(_, _) => true
    case ColumnKind.Unsupported(_) | _: ColumnKind.Nested | ColumnKind.Int32 | ColumnKind.Int64 |
        ColumnKind.Float32 | ColumnKind.Float64 | ColumnKind.Bool | ColumnKind.Utf8 |
        ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary |
        ColumnKind.Uuid =>
      false

  /** The count beside a decimal average is a present-count, an int or a long. */
  private def meanCount(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 => true
    case ColumnKind.Unsupported(_) | _: ColumnKind.Nested | ColumnKind.Float32 |
        ColumnKind.Float64 | ColumnKind.Bool | ColumnKind.Utf8 | ColumnKind.Decimal(_, _) |
        ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary |
        ColumnKind.Uuid =>
      false

  /** Distinct operand ordinals of `expr`, in first-use order. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def operands(expr: ColumnExpr): Vector[Int] =
    var seen = Vector.empty[Int]
    val _ = mapOperands(expr, o => { if !seen.contains(o) then seen = seen :+ o; o })
    seen

  /** Kind of the column `expr` appends, or [[None]] when `expr` does not apply. */
  def resultKind(expr: ColumnExpr, fields: Vector[ColumnField]): Option[ColumnKind] = expr match
    case ColumnExpr.Add(left, right) => arithmetic(fields, left, right, DecimalRules.addKindCapped)
    case ColumnExpr.Sub(left, right) => arithmetic(fields, left, right, DecimalRules.addKindCapped)
    case ColumnExpr.Mul(left, right) => arithmetic(fields, left, right, DecimalRules.mulKind)
    case ColumnExpr.Div(left, right) => arithmetic(fields, left, right, DecimalRules.divKind)
    // A remainder takes the wider whole kind. Decimal remainders stay refused at the SQL layer.
    case ColumnExpr.Rem(left, right) => arithmetic(fields, left, right, (_, _, _, _) => None)
    case ColumnExpr.Round(input, digits) => roundKind(fields, input, digits)
    case ColumnExpr.Sqrt(input) => mathKind(fields, input)
    case ColumnExpr.Power(left, right) => mathBinaryKind(fields, left, right)
    case ColumnExpr.Ln(input) => mathKind(fields, input)
    case ColumnExpr.Log10(input) => mathKind(fields, input)
    case ColumnExpr.Log2(input) => mathKind(fields, input)
    case ColumnExpr.Cbrt(input) => mathKind(fields, input)
    case ColumnExpr.LogBase(base, value) => mathBinaryKind(fields, base, value)
    case ColumnExpr.Exp(input) => mathKind(fields, input)
    case ColumnExpr.Lit(value) =>
      if listed(value) then None else Some(value.kind)
    case ColumnExpr.Compare(_, left, right) =>
      compared(fields, left, right)
    case ColumnExpr.And(left, right) => bools(fields, left, right)
    case ColumnExpr.Or(left, right) => bools(fields, left, right)
    case ColumnExpr.Not(input) =>
      field(fields, input).filter(column => boolKind(column.kind)).map(_ => ColumnKind.Bool)
    case ColumnExpr.Cast(input, to) =>
      field(fields, input).flatMap(column => castKind(column.kind, to))
    case ColumnExpr.TryCast(input, to) =>
      field(fields, input).flatMap(column => tryCastKind(column.kind, to))
    case ColumnExpr.Len(input) =>
      field(fields, input)
        .filter(column => column.kind == ColumnKind.Utf8)
        .map(_ => ColumnKind.Int32)
    case ColumnExpr.Substr(input, start, units) =>
      field(fields, input)
        .filter(column => column.kind == ColumnKind.Utf8 && start >= 1 && units >= 0)
        .map(_ => ColumnKind.Utf8)
    case ColumnExpr.Host(input) =>
      field(fields, input)
        .filter(column => column.kind == ColumnKind.Utf8)
        .map(_ => ColumnKind.Utf8)
    case ColumnExpr.RegexpMatches(input, _) => regexpKind(fields, input)
    case ColumnExpr.Upper(input) => textKind(fields, input)
    case ColumnExpr.Lower(input) => textKind(fields, input)
    case ColumnExpr.Trim(input, _, chars) => trimKind(fields, input, chars)
    case ColumnExpr.Concat(left, right, _) => concatKind(fields, left, right)
    case ColumnExpr.ConcatWs(sep, parts) => concatWsKind(fields, sep, parts)
    case ColumnExpr.Left(input, count) => endKind(fields, input, count)
    case ColumnExpr.Right(input, count) => endKind(fields, input, count)
    case ColumnExpr.StartsWith(input, prefix) => affixKind(fields, input, prefix)
    case ColumnExpr.EndsWith(input, suffix) => affixKind(fields, input, suffix)
    case ColumnExpr.Contains(input, needle) => affixKind(fields, input, needle)
    case ColumnExpr.Position(input, needle) => positionKind(fields, input, needle)
    case ColumnExpr.Replace(input, from, to) => replaceKind(fields, input, from, to)
    case ColumnExpr.Translate(input, from, to) => replaceKind(fields, input, from, to)
    case ColumnExpr.Ascii(input) => asciiKind(fields, input)
    case ColumnExpr.Chr(input) => chrKind(fields, input)
    case ColumnExpr.SplitPart(input, delim, index) => splitPartKind(fields, input, delim, index)
    case ColumnExpr.Repeat(input, count) => endKind(fields, input, count)
    case ColumnExpr.Reverse(input) => textKind(fields, input)
    case ColumnExpr.Md5(input) => textKind(fields, input)
    case ColumnExpr.Lpad(input, width, pad) => padKind(fields, input, width, pad)
    case ColumnExpr.Rpad(input, width, pad) => padKind(fields, input, width, pad)
    case ColumnExpr.Minute(input) =>
      field(fields, input)
        .filter(column => minuteKind(column.kind))
        .map(_ => ColumnKind.Int32)
    case ColumnExpr.TruncMinute(input) =>
      field(fields, input).flatMap { column =>
        column.kind match
          case ColumnKind.Int64 => Some(ColumnKind.Int64)
          case ColumnKind.Timestamp => Some(ColumnKind.Timestamp)
          case _ => None
      }
    case ColumnExpr.Year(input) => datePartKind(fields, input)
    case ColumnExpr.Month(input) => datePartKind(fields, input)
    case ColumnExpr.Day(input) => datePartKind(fields, input)
    case ColumnExpr.Hour(input) => datePartKind(fields, input, clock = true)
    case ColumnExpr.Second(input) => datePartKind(fields, input, clock = true)
    case ColumnExpr.Dow(input) => datePartKind(fields, input)
    case ColumnExpr.Doy(input) => datePartKind(fields, input)
    case ColumnExpr.Quarter(input) => datePartKind(fields, input)
    case ColumnExpr.Week(input) => datePartKind(fields, input)
    case ColumnExpr.Isodow(input) => datePartKind(fields, input)
    case ColumnExpr.Isoyear(input) => datePartKind(fields, input)
    case ColumnExpr.DateDiff(_, left, right) =>
      for
        start <- field(fields, left)
        end <- field(fields, right)
        if start.kind == ColumnKind.Date && end.kind == ColumnKind.Date
      yield ColumnKind.Int64
    case ColumnExpr.Case(condition, thenArm, elseArm) =>
      for
        cond <- field(fields, condition)
        if cond.kind == ColumnKind.Bool
        kind <- armKind(fields, thenArm, elseArm)
      yield kind
    case ColumnExpr.Half(input, _) =>
      field(fields, input).filter(_.kind == ColumnKind.Int64).map(_ => ColumnKind.Int64)
    case ColumnExpr.IsNull(input) =>
      field(fields, input).map(_ => ColumnKind.Bool)
    case ColumnExpr.IsTrue(input) =>
      field(fields, input)
        .filter(column => column.kind == ColumnKind.Bool)
        .map(_ => ColumnKind.Bool)
    case ColumnExpr.Floor(input) => roundingKind(fields, input)
    case ColumnExpr.Ceil(input) => roundingKind(fields, input)
    case ColumnExpr.Sign(input) =>
      field(fields, input)
        .filter(column =>
          column.kind match
            case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
                ColumnKind.Decimal(_, _) =>
              true
            case _ => false,
        )
        .map(_ => ColumnKind.Int32)
    case ColumnExpr.MakeDate(year, month, day) =>
      for
        _ <- field(fields, year).filter(column => integerKind(column.kind))
        _ <- field(fields, month).filter(column => integerKind(column.kind))
        _ <- field(fields, day).filter(column => integerKind(column.kind))
      yield ColumnKind.Date
    case ColumnExpr.LastDay(input) =>
      field(fields, input)
        .filter(column => column.kind == ColumnKind.Date || column.kind == ColumnKind.Timestamp)
        .map(_ => ColumnKind.Date)
    case ColumnExpr.MicrosOf(input) =>
      field(fields, input)
        .filter(column =>
          column.kind match
            case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp =>
              true
            case _ => false,
        )
        .map(_ => ColumnKind.Int64)
    case ColumnExpr.ToTimestamp(input) =>
      field(fields, input)
        .filter(column =>
          column.kind match
            case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 =>
              true
            case _ => false,
        )
        .map(_ => ColumnKind.Timestamp)
    case ColumnExpr.Field(input, place) =>
      field(fields, input)
        .map(_.kind)
        .collect { case ColumnKind.Struct(inner) =>
          inner.lift(place).map(_.kind)
        }
        .flatten
    case ColumnExpr.Element(input, index) =>
      for
        case ColumnKind.List(element) <- field(fields, input).map(_.kind)
        _ <- field(fields, index).filter(column => integerKind(column.kind))
      yield element
    case ColumnExpr.Lookup(input, key) =>
      for
        case ColumnKind.Map(held, value) <- field(fields, input).map(_.kind)
        wanted <- field(fields, key)
        if comparable(held, wanted.kind)
      yield value
    case ColumnExpr.Size(input) =>
      field(fields, input).map(_.kind).collect { case ColumnKind.List(_) | ColumnKind.Map(_, _) =>
        ColumnKind.Int64
      }
    case ColumnExpr.HasElement(input, value) =>
      for
        case ColumnKind.List(element) <- field(fields, input).map(_.kind)
        wanted <- field(fields, value)
        if comparable(element, wanted.kind)
      yield ColumnKind.Bool
    case ColumnExpr.ListPosition(input, value) =>
      for
        case ColumnKind.List(element) <- field(fields, input).map(_.kind)
        wanted <- field(fields, value)
        if comparable(element, wanted.kind)
      yield ColumnKind.Int32
    case ColumnExpr.ListHasAny(left, right) =>
      for
        case ColumnKind.List(leftElement) <- field(fields, left).map(_.kind)
        case ColumnKind.List(rightElement) <- field(fields, right).map(_.kind)
        if comparable(leftElement, rightElement)
      yield ColumnKind.Bool
    case ColumnExpr.ListHasAll(left, right) =>
      for
        case ColumnKind.List(leftElement) <- field(fields, left).map(_.kind)
        case ColumnKind.List(rightElement) <- field(fields, right).map(_.kind)
        if comparable(leftElement, rightElement)
      yield ColumnKind.Bool
    case ColumnExpr.ListIntersect(left, right) =>
      for
        case ColumnKind.List(leftElement) <- field(fields, left).map(_.kind)
        case ColumnKind.List(rightElement) <- field(fields, right).map(_.kind)
        if comparable(leftElement, rightElement)
      yield ColumnKind.List(leftElement)
    case ColumnExpr.Mean(sum, count) =>
      for
        left <- field(fields, sum)
        right <- field(fields, count)
        if meanSum(left.kind) && meanCount(right.kind)
      yield ColumnKind.Float64
    case ColumnExpr.UserCall(function, args, mask) =>
      val argumentsFit =
        args.length == function.arguments.length &&
          args.zipWithIndex.forall { (ordinal, index) =>
            field(fields, ordinal).exists(column =>
              function.argumentTarget(index, column.kind).isDefined,
            )
          }
      val maskFits = mask.forall(ordinal =>
        field(fields, ordinal).exists(column => column.kind == ColumnKind.Bool),
      )
      Option.when(argumentsFit && maskFits)(function.resultKind)
    case ColumnExpr.ListLit(kind, _) => Some(kind)
    case ColumnExpr.ListBuild(kind, _) => Some(kind)

  /**
   * Kind `expr` appends. Throws when the name is empty, already used, or `expr` does not apply.
   */
  def checked(expr: ColumnExpr, fields: Vector[ColumnField], name: String): ColumnKind =
    require(name.nonEmpty, "column name must not be empty")
    require(!fields.exists(column => column.name.equals(name)), s"column $name already exists")
    resultKind(expr, fields).getOrElse(
      nestedOperand(expr, fields) match
        case Some(kind) =>
          throw ScarletFailure.unsupported(
            s"${expr.productPrefix} of ${kind.label} is not supported",
          )
        case None =>
          throw new IllegalArgumentException(
            s"$expr does not apply to ${fields.map(_.kind).mkString("[", ",", "]")}",
          ),
    )

  /** Whether `=` takes these two kinds. */
  private def comparable(left: ColumnKind, right: ColumnKind): Boolean =
    val sides = Vector(ColumnField("left", left), ColumnField("right", right))
    resultKind(Compare(CompareOp.Eq, 0, 1), sides).isDefined

  /** The kind of a struct, list or map that `expr` reads. */
  private def nestedOperand(expr: ColumnExpr, fields: Vector[ColumnField]): Option[ColumnKind] =
    fields.zipWithIndex.collectFirst {
      case (ColumnField(_, kind: ColumnKind.Nested), at)
          if mapOperands(expr, ordinal => if ordinal == at then -1 else ordinal) != expr =>
        kind
    }

  /** Wider of two numeric kinds. [[None]] when either kind is not numeric. */
  def wider(left: ColumnKind, right: ColumnKind): Option[ColumnKind] =
    (rank(left), rank(right)) match
      case (0, _) => None
      case (_, 0) => None
      case (leftRank, rightRank) if leftRank >= rightRank => Some(left)
      case _ => Some(right)

  private def arithmetic(
      fields: Vector[ColumnField],
      left: Int,
      right: Int,
      decimals: (Int, Int, Int, Int) => Option[ColumnKind],
  ): Option[ColumnKind] =
    for
      leftField <- field(fields, left)
      rightField <- field(fields, right)
      kind <- combined(leftField.kind, rightField.kind, decimals)
    yield kind

  private def combined(
      left: ColumnKind,
      right: ColumnKind,
      decimals: (Int, Int, Int, Int) => Option[ColumnKind],
  ): Option[ColumnKind] =
    if (decimalFloat(left, right)) then Some(ColumnKind.Float64)
    else scaled(left, right, decimals).orElse(wider(left, right))

  /** Decimal arithmetic after an int or a long is promoted. [[None]] when neither side is one. */
  private def scaled(
      left: ColumnKind,
      right: ColumnKind,
      decimals: (Int, Int, Int, Int) => Option[ColumnKind],
  ): Option[ColumnKind] =
    if (!isDecimal(left) && !isDecimal(right)) then None
    else
      (decimalParts(left), decimalParts(right)) match
        case (Some((leftPrecision, leftScale)), Some((rightPrecision, rightScale))) =>
          decimals(leftPrecision, leftScale, rightPrecision, rightScale)
        case _ => None

  private def compared(
      fields: Vector[ColumnField],
      left: Int,
      right: Int,
  ): Option[ColumnKind] =
    for
      leftField <- field(fields, left)
      rightField <- field(fields, right)
      if accepts(leftField.kind, rightField.kind)
    yield ColumnKind.Bool

  private def accepts(left: ColumnKind, right: ColumnKind): Boolean =
    textPair(left, right) || decimalComparable(left, right) || temporalPair(left, right) ||
      wider(left, right).nonEmpty

  /**
   * A date compares with a date, a timestamp with a timestamp, a time with a time, a binary with a
   * binary, and a uuid with a uuid. No cross-kind pair. Binary and uuid compare only for equality
   * and inequality; an ordered compare of either is refused by name when it runs.
   */
  private def temporalPair(left: ColumnKind, right: ColumnKind): Boolean = (left, right) match
    case (ColumnKind.Date, ColumnKind.Date) => true
    case (ColumnKind.Timestamp, ColumnKind.Timestamp) => true
    case (ColumnKind.Time, ColumnKind.Time) => true
    case (ColumnKind.Binary, ColumnKind.Binary) => true
    case (ColumnKind.Uuid, ColumnKind.Uuid) => true
    case _ => false

  private def decimalComparable(left: ColumnKind, right: ColumnKind): Boolean =
    (isDecimal(left) && decimalPartner(right)) || (isDecimal(right) && decimalPartner(left))

  private def decimalPartner(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Unsupported(_) | _: ColumnKind.Nested => false
    case ColumnKind.Decimal(_, _) | ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 |
        ColumnKind.Float64 =>
      true
    case ColumnKind.Bool | ColumnKind.Utf8 | ColumnKind.Date | ColumnKind.Timestamp |
        ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
      false

  /**
   * `TRY_CAST` pairs: every `CAST` pair, plus the numeric pairs DuckDB rounds instead of refusing:
   * float or double to an integer, decimal to a float or an integer, a decimal resized to a
   * decimal, and bool to an integer.
   */
  private def tryCastKind(from: ColumnKind, to: ColumnKind): Option[ColumnKind] =
    castKind(from, to) match
      case Some(kind) => Some(kind)
      case None =>
        (from, to) match
          case (
                ColumnKind.Float32 | ColumnKind.Float64,
                ColumnKind.Int32 | ColumnKind.Int64,
              ) =>
            Some(to)
          case (ColumnKind.Decimal(_, _), ColumnKind.Int32 | ColumnKind.Float32) => Some(to)
          case (ColumnKind.Decimal(_, _), ColumnKind.Decimal(precision, scale)) =>
            DecimalRules.check(precision, scale)
            Some(to)
          case (ColumnKind.Bool, ColumnKind.Int32 | ColumnKind.Int64) => Some(to)
          case _ => None

  private def castKind(from: ColumnKind, to: ColumnKind): Option[ColumnKind] = (from, to) match
    case (ColumnKind.Int32 | ColumnKind.Int64, ColumnKind.Decimal(precision, scale)) =>
      DecimalRules.check(precision, scale)
      Some(to)
    case (ColumnKind.Decimal(_, _), ColumnKind.Int32 | ColumnKind.Int64) => Some(to)
    // A shorter decimal keeps its own kind: only a sum and a column beside one are resized.
    case (ColumnKind.Decimal(from, _), ColumnKind.Decimal(precision, scale))
        if DecimalRules.cap(from, precision) > DecimalRules.MaxPrecision =>
      DecimalRules.check(precision, scale)
      Some(to)
    case (ColumnKind.Decimal(_, _), ColumnKind.Float64) => Some(ColumnKind.Float64)
    case (ColumnKind.Decimal(_, _), ColumnKind.Utf8) => Some(ColumnKind.Utf8)
    case (
          ColumnKind.Utf8,
          ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64,
        ) =>
      Some(to)
    case (ColumnKind.Utf8, ColumnKind.Decimal(precision, scale)) =>
      DecimalRules.check(precision, scale)
      Some(to)
    case (ColumnKind.Float32 | ColumnKind.Float64, ColumnKind.Decimal(precision, scale)) =>
      DecimalRules.check(precision, scale)
      Some(to)
    case (
          ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Bool | ColumnKind.Float32 |
          ColumnKind.Float64 | ColumnKind.Utf8,
          ColumnKind.Utf8,
        ) =>
      Some(ColumnKind.Utf8)
    case (ColumnKind.Utf8, ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time) => Some(to)
    case (ColumnKind.Utf8, ColumnKind.Bool) | (ColumnKind.Bool, ColumnKind.Bool) => Some(to)
    case (ColumnKind.Date, ColumnKind.Timestamp) => Some(to)
    case (ColumnKind.Timestamp, ColumnKind.Date) => Some(to)
    case (ColumnKind.Date, ColumnKind.Date) | (ColumnKind.Timestamp, ColumnKind.Timestamp) |
        (ColumnKind.Time, ColumnKind.Time) =>
      Some(to)
    case (ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time, ColumnKind.Utf8) => Some(to)
    case (ColumnKind.Binary, ColumnKind.Binary) | (ColumnKind.Uuid, ColumnKind.Uuid) => Some(to)
    case (ColumnKind.Utf8, to: ColumnKind.List) if listTextTarget(to) => Some(to)
    case (from: ColumnKind.List, ColumnKind.Utf8) if listElement(from.element) => Some(to)
    case (from: ColumnKind.List, to: ColumnKind.List) if listElement(from.element) =>
      if from == to then Some(to) else castKind(from.element, to.element).map(_ => to)
    case _ if numericKind(from) && numericKind(to) => Some(to)
    case _ => None

  /** A list element whose text form can be rendered. */
  private def listElement(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Unsupported(_) => false
    case _ => true

  /** An element type that a list cast can read from its text form. */
  private def listTextTarget(kind: ColumnKind.List): Boolean = kind.element match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
        ColumnKind.Bool | ColumnKind.Utf8 | ColumnKind.Date | ColumnKind.Timestamp |
        ColumnKind.Time | ColumnKind.Decimal(_, _) =>
      true
    case nested: ColumnKind.List => listTextTarget(nested)
    case _ => false

  private def isDecimal(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Decimal(_, _) => true
    case _ => false

  private def decimalParts(kind: ColumnKind): Option[(Int, Int)] = kind match
    case ColumnKind.Decimal(precision, scale) => Some((precision, scale))
    case ColumnKind.Int32 => Some((DecimalRules.Int32Precision, 0))
    case ColumnKind.Int64 => Some((DecimalRules.MaxPrecision, 0))
    case _ => None

  private def decimalFloat(left: ColumnKind, right: ColumnKind): Boolean =
    (isDecimal(left) && isFloat(right)) || (isDecimal(right) && isFloat(left))

  private def isFloat(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Float32 | ColumnKind.Float64 => true
    case _ => false

  private def textPair(left: ColumnKind, right: ColumnKind): Boolean = (left, right) match
    case (ColumnKind.Utf8, ColumnKind.Utf8) => true
    case _ => false

  private def padKind(
      fields: Vector[ColumnField],
      input: Int,
      width: Int,
      pad: Int,
  ): Option[ColumnKind] =
    for
      source <- field(fields, input)
      if source.kind == ColumnKind.Utf8
      units <- field(fields, width)
      if units.kind == ColumnKind.Int32
      fill <- field(fields, pad)
      if fill.kind == ColumnKind.Utf8
    yield ColumnKind.Utf8

  /** `regexp_matches` of a string, always a bool; a null input stays null. */
  private def regexpKind(fields: Vector[ColumnField], input: Int): Option[ColumnKind] =
    field(fields, input)
      .filter(column => column.kind == ColumnKind.Utf8)
      .map(_ => ColumnKind.Bool)

  private def textKind(fields: Vector[ColumnField], input: Int): Option[ColumnKind] =

    field(fields, input)
      .filter(column => column.kind == ColumnKind.Utf8)
      .map(_ => ColumnKind.Utf8)

  private def asciiKind(fields: Vector[ColumnField], input: Int): Option[ColumnKind] =
    field(fields, input)
      .filter(column => column.kind == ColumnKind.Utf8)
      .map(_ => ColumnKind.Int32)

  private def chrKind(fields: Vector[ColumnField], input: Int): Option[ColumnKind] =
    field(fields, input)
      .filter(column => column.kind == ColumnKind.Int32)
      .map(_ => ColumnKind.Utf8)

  private def replaceKind(
      fields: Vector[ColumnField],
      input: Int,
      from: Int,
      to: Int,
  ): Option[ColumnKind] =
    for
      source <- field(fields, input)
      if source.kind == ColumnKind.Utf8
      search <- field(fields, from)
      if search.kind == ColumnKind.Utf8
      put <- field(fields, to)
      if put.kind == ColumnKind.Utf8
    yield ColumnKind.Utf8

  private def positionKind(
      fields: Vector[ColumnField],
      input: Int,
      needle: Int,
  ): Option[ColumnKind] =
    for
      source <- field(fields, input)
      if source.kind == ColumnKind.Utf8
      part <- field(fields, needle)
      if part.kind == ColumnKind.Utf8
    yield ColumnKind.Int32

  private def affixKind(
      fields: Vector[ColumnField],
      input: Int,
      pattern: Int,
  ): Option[ColumnKind] =
    for
      source <- field(fields, input)
      if source.kind == ColumnKind.Utf8
      part <- field(fields, pattern)
      if part.kind == ColumnKind.Utf8
    yield ColumnKind.Bool

  private def endKind(
      fields: Vector[ColumnField],
      input: Int,
      count: Int,
  ): Option[ColumnKind] =
    for
      source <- field(fields, input)
      if source.kind == ColumnKind.Utf8
      units <- field(fields, count)
      if units.kind == ColumnKind.Int32 || units.kind == ColumnKind.Int64
    yield ColumnKind.Utf8

  private def splitPartKind(
      fields: Vector[ColumnField],
      input: Int,
      delim: Int,
      index: Int,
  ): Option[ColumnKind] =
    for
      source <- field(fields, input)
      if source.kind == ColumnKind.Utf8
      sep <- field(fields, delim)
      if sep.kind == ColumnKind.Utf8
      units <- field(fields, index)
      if units.kind == ColumnKind.Int32 || units.kind == ColumnKind.Int64
    yield ColumnKind.Utf8

  private def concatKind(
      fields: Vector[ColumnField],
      left: Int,
      right: Int,
  ): Option[ColumnKind] =
    for
      leftField <- field(fields, left)
      if leftField.kind == ColumnKind.Utf8
      rightField <- field(fields, right)
      if rightField.kind == ColumnKind.Utf8
    yield ColumnKind.Utf8

  private def concatWsKind(
      fields: Vector[ColumnField],
      sep: Int,
      parts: Vector[Int],
  ): Option[ColumnKind] =
    for
      sepField <- field(fields, sep)
      if sepField.kind == ColumnKind.Utf8
      if parts.forall { at =>
        field(fields, at).exists(column => column.kind == ColumnKind.Utf8)
      }
    yield ColumnKind.Utf8

  private def trimKind(
      fields: Vector[ColumnField],
      input: Int,
      chars: Option[Int],
  ): Option[ColumnKind] =
    chars match
      case None => textKind(fields, input)
      case Some(at) =>
        for
          source <- field(fields, input)
          if source.kind == ColumnKind.Utf8
          listed <- field(fields, at)
          if listed.kind == ColumnKind.Utf8
        yield ColumnKind.Utf8

  /**
   * `Round` keeps the input kind, except a decimal whose scale drops to `digits` (never below 0 or
   * above the input scale). A digits count past 18 is refused, as the decimal power needs it.
   */
  private def roundKind(fields: Vector[ColumnField], input: Int, digits: Int): Option[ColumnKind] =
    if digits < -18 || digits > 18 then None
    else
      field(fields, input).map { column =>
        column.kind match
          case ColumnKind.Decimal(precision, scale) =>
            ColumnKind.Decimal(precision, math.min(scale, math.max(digits, 0)))
          case kind => kind
      }

  /** A membership list is a filter, not a column this compute can append. */
  private def listed(value: ColumnLiteral): Boolean = value match
    case ColumnLiteral.Int32s(_) | ColumnLiteral.Int64s(_) | ColumnLiteral.Float64s(_) |
        ColumnLiteral.Float32s(_) | ColumnLiteral.Bools(_) | ColumnLiteral.Utf8s(_) |
        ColumnLiteral.Dates(_) | ColumnLiteral.Timestamps(_) | ColumnLiteral.Times(_) |
        ColumnLiteral.Binaries(_) | ColumnLiteral.Uuids(_, _) | ColumnLiteral.Decimals(_, _, _) =>
      true
    case ColumnLiteral.Int32(_) | ColumnLiteral.Int64(_) | ColumnLiteral.Float64(_) |
        ColumnLiteral.Float32(_) | ColumnLiteral.Bool(_) | ColumnLiteral.Utf8(_) |
        ColumnLiteral.Date(_) | ColumnLiteral.Timestamp(_) | ColumnLiteral.Time(_) |
        ColumnLiteral.Binary(_) | ColumnLiteral.Uuid(_, _) | ColumnLiteral.Decimal(_, _, _) |
        ColumnLiteral.WideDecimal(_, _, _) =>
      false

  /** One kind from the two arms. A missing arm is null of the other arm's kind. */
  private def armKind(
      fields: Vector[ColumnField],
      thenArm: Option[Int],
      elseArm: Option[Int],
  ): Option[ColumnKind] =
    (armOf(fields, thenArm), armOf(fields, elseArm)) match
      case (Arm.Value(left), Arm.Value(right)) if left == right => Some(left)
      case (Arm.Value(kind), Arm.Null) => Some(kind)
      case (Arm.Null, Arm.Value(kind)) => Some(kind)
      case _ => None

  private enum Arm:
    case Value(kind: ColumnKind)
    case Null
    case Missing

  private def armOf(fields: Vector[ColumnField], arm: Option[Int]): Arm = arm match
    case None => Arm.Null
    case Some(ordinal) =>
      field(fields, ordinal) match
        case Some(column) => Arm.Value(column.kind)
        case None => Arm.Missing

  private def bools(fields: Vector[ColumnField], left: Int, right: Int): Option[ColumnKind] =
    for
      leftField <- field(fields, left)
      rightField <- field(fields, right)
      if boolKind(leftField.kind) && boolKind(rightField.kind)
    yield ColumnKind.Bool

  /**
   * Floor and ceil keep a float or double kind and drop a decimal's scale, as DuckDB does. An int
   * or a long becomes a double, matching DuckDB's `floor` of an integer.
   */
  private def roundingKind(fields: Vector[ColumnField], input: Int): Option[ColumnKind] =
    field(fields, input).flatMap { column =>
      column.kind match
        case ColumnKind.Int32 | ColumnKind.Int64 => Some(ColumnKind.Float64)
        case ColumnKind.Float32 => Some(ColumnKind.Float32)
        case ColumnKind.Float64 => Some(ColumnKind.Float64)
        case ColumnKind.Decimal(precision, _) => Some(ColumnKind.Decimal(precision, 0))
        case _ => None
    }

  private def datePartKind(
      fields: Vector[ColumnField],
      input: Int,
      clock: Boolean = false,
  ): Option[ColumnKind] =
    field(fields, input)
      .filter(column => dateKind(column.kind, clock))
      .map(_ => ColumnKind.Int32)

  private def integerKind(kind: ColumnKind): Boolean =
    kind == ColumnKind.Int32 || kind == ColumnKind.Int64

  private def dateKind(kind: ColumnKind, clock: Boolean): Boolean = kind match
    case ColumnKind.Unsupported(_) | _: ColumnKind.Nested => false
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp => true
    case ColumnKind.Time => clock
    case ColumnKind.Float64 | ColumnKind.Float32 | ColumnKind.Bool | ColumnKind.Utf8 |
        ColumnKind.Decimal(_, _) | ColumnKind.Binary | ColumnKind.Uuid =>
      false

  /** `sqrt`, `ln`, `log10`, `log2`, `cbrt`, and `exp` of an int or float, always a double. */
  private def mathKind(fields: Vector[ColumnField], input: Int): Option[ColumnKind] =
    field(fields, input).filter(column => mathInput(column.kind)).map(_ => ColumnKind.Float64)

  /** `power` and base-`log` of two ints or floats, always a double. */
  private def mathBinaryKind(
      fields: Vector[ColumnField],
      left: Int,
      right: Int,
  ): Option[ColumnKind] =
    for
      l <- field(fields, left)
      r <- field(fields, right)
      if mathInput(l.kind) && mathInput(r.kind)
    yield ColumnKind.Float64

  private def mathInput(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Unsupported(_) | _: ColumnKind.Nested => false
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 => true
    case ColumnKind.Bool | ColumnKind.Utf8 | ColumnKind.Decimal(_, _) | ColumnKind.Binary |
        ColumnKind.Uuid | ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time =>
      false

  private def minuteKind(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Unsupported(_) | _: ColumnKind.Nested => false
    case ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time => true
    case ColumnKind.Int32 | ColumnKind.Float64 | ColumnKind.Float32 | ColumnKind.Bool |
        ColumnKind.Utf8 | ColumnKind.Decimal(_, _) | ColumnKind.Binary | ColumnKind.Uuid =>
      false

  private def field(fields: Vector[ColumnField], ordinal: Int): Option[ColumnField] =
    fields.lift(ordinal)

  private def numericKind(kind: ColumnKind): Boolean = rank(kind) > 0

  private def boolKind(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Bool => true
    case _ => false

  private def rank(kind: ColumnKind): Int = kind match
    case ColumnKind.Int32 => 1
    case ColumnKind.Int64 => 2
    case ColumnKind.Float32 => 3
    case ColumnKind.Float64 => 4
    case _ => 0
