package com.ewoodbury.scarlet.core

/**
 * Row-path evaluation of one [[ColumnExpr]].
 *
 * A null input yields a null result, except `AND` and `OR`: false decides `AND` and true decides
 * `OR`. `NOT` of null is null. Arithmetic uses [[ColumnExpr.wider]]. A decimal add, subtract, or
 * multiply stays exact. A decimal divide stores 18 digits at a scale from 4 through 8 and rounds
 * half away from zero. An int or a long beside a decimal is promoted, and a decimal beside a float
 * becomes a double. A searched case reads the chosen arm: a null condition yields null, and the
 * unchosen arm is not read. `substring` uses the UTF-16 units of [[TextRule.length]]. A start past
 * the end is empty, and the end is clamped. The caller has already rejected an expression the
 * closed set does not name.
 */
private[scarlet] object WideCompute:

  def column(
      columns: Vector[WideColumn],
      expr: ColumnExpr,
      field: ColumnField,
  ): WideColumn =
    val length = columns(0).length
    field.kind match
      case ColumnKind.Int32 => ints(columns, expr, field, length)
      case ColumnKind.Int64 => longs(columns, expr, field, length)
      case ColumnKind.Float32 => floats(columns, expr, field, length)
      case ColumnKind.Float64 => doubles(columns, expr, field, length)
      case ColumnKind.Bool => bools(columns, expr, field, length)
      case ColumnKind.Utf8 => texts(columns, expr, field, length)
      case ColumnKind.Decimal(_, _) =>
        decimals(columns, expr, field, length)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def ints(
      columns: Vector[WideColumn],
      expr: ColumnExpr,
      field: ColumnField,
      length: Int,
  ): WideColumn =
    val values = new Array[Int](length)
    val present = new Array[Boolean](length)
    var row = 0
    while (row < length) {
      eval(columns, expr, field.kind, row) match
        case Cell.Int32(value) =>
          present(row) = true
          values(row) = value
        case Cell.Null => ()
        case other => reject(field, other)
      row += 1
    }
    new WideInt32(field, values, present)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def texts(
      columns: Vector[WideColumn],
      expr: ColumnExpr,
      field: ColumnField,
      length: Int,
  ): WideColumn =
    val values = new Array[String](length)
    val present = new Array[Boolean](length)
    var row = 0
    while (row < length) {
      eval(columns, expr, field.kind, row) match
        case Cell.Utf8(value) =>
          present(row) = true
          values(row) = value
        case Cell.Null =>
          values(row) = ""
        case other => reject(field, other)
      row += 1
    }
    new WideUtf8(field, values, present)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def longs(
      columns: Vector[WideColumn],
      expr: ColumnExpr,
      field: ColumnField,
      length: Int,
  ): WideColumn =
    val values = new Array[Long](length)
    val present = new Array[Boolean](length)
    var row = 0
    while (row < length) {
      eval(columns, expr, field.kind, row) match
        case Cell.Int64(value) =>
          present(row) = true
          values(row) = value
        case Cell.Null => ()
        case other => reject(field, other)
      row += 1
    }
    new WideInt64(field, values, present)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def decimals(
      columns: Vector[WideColumn],
      expr: ColumnExpr,
      field: ColumnField,
      length: Int,
  ): WideColumn =
    val values = new Array[Long](length)
    val present = new Array[Boolean](length)
    var row = 0
    while (row < length) {
      eval(columns, expr, field.kind, row) match
        case Cell.Decimal(precision, scale, value) =>
          if (field.kind != ColumnKind.Decimal(precision, scale)) then
            reject(field, Cell.Decimal(precision, scale, value))
          present(row) = true
          values(row) = value
        case Cell.Null => ()
        case other => reject(field, other)
      row += 1
    }
    new WideInt64(field, values, present)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def floats(
      columns: Vector[WideColumn],
      expr: ColumnExpr,
      field: ColumnField,
      length: Int,
  ): WideColumn =
    val values = new Array[Float](length)
    val present = new Array[Boolean](length)
    var row = 0
    while (row < length) {
      eval(columns, expr, field.kind, row) match
        case Cell.Float32(value) =>
          present(row) = true
          values(row) = value
        case Cell.Null => ()
        case other => reject(field, other)
      row += 1
    }
    new WideFloat32(field, values, present)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def doubles(
      columns: Vector[WideColumn],
      expr: ColumnExpr,
      field: ColumnField,
      length: Int,
  ): WideColumn =
    val values = new Array[Double](length)
    val present = new Array[Boolean](length)
    var row = 0
    while (row < length) {
      eval(columns, expr, field.kind, row) match
        case Cell.Float64(value) =>
          present(row) = true
          values(row) = value
        case Cell.Null => ()
        case other => reject(field, other)
      row += 1
    }
    new WideFloat64(field, values, present)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def bools(
      columns: Vector[WideColumn],
      expr: ColumnExpr,
      field: ColumnField,
      length: Int,
  ): WideColumn =
    val values = new Array[Boolean](length)
    val present = new Array[Boolean](length)
    var row = 0
    while (row < length) {
      eval(columns, expr, field.kind, row) match
        case Cell.Bool(value) =>
          present(row) = true
          values(row) = value
        case Cell.Null => ()
        case other => reject(field, other)
      row += 1
    }
    new WideBool(field, values, present)

  private def eval(
      columns: Vector[WideColumn],
      expr: ColumnExpr,
      kind: ColumnKind,
      row: Int,
  ): Cell =
    if (!ready(columns, expr, row)) then Cell.Null
    else
      expr match
        case ColumnExpr.Add(left, right) =>
          kind match
            case ColumnKind.Decimal(_, _) =>
              decimalCell(columns, left, right, row, DecimalRules.add)
            case _ =>
              binary(kind, columns(left), columns(right), row, _ + _, _ + _, _ + _, _ + _)
        case ColumnExpr.Sub(left, right) =>
          kind match
            case ColumnKind.Decimal(_, _) =>
              decimalCell(columns, left, right, row, DecimalRules.subtract)
            case _ =>
              binary(kind, columns(left), columns(right), row, _ - _, _ - _, _ - _, _ - _)
        case ColumnExpr.Mul(left, right) =>
          kind match
            case ColumnKind.Decimal(_, _) =>
              decimalCell(columns, left, right, row, DecimalRules.multiply)
            case _ =>
              binary(kind, columns(left), columns(right), row, _ * _, _ * _, _ * _, _ * _)
        case ColumnExpr.Div(left, right) =>
          kind match
            case ColumnKind.Decimal(_, _) =>
              decimalCell(columns, left, right, row, DecimalRules.divide)
            case _ =>
              binary(
                kind,
                columns(left),
                columns(right),
                row,
                divInt,
                divLong,
                divFloat,
                divDouble,
              )
        case ColumnExpr.Lit(value) =>
          literal(value)
        case ColumnExpr.Compare(op, left, right) =>
          val leftKind = columns(left).field.kind
          val rightKind = columns(right).field.kind
          if (isDecimal(leftKind) || isDecimal(rightKind)) then
            comparedDecimal(columns, op, left, right, row)
          else
            (leftKind, rightKind) match
              case (ColumnKind.Utf8, ColumnKind.Utf8) =>
                Cell.Bool(
                  CompareOp.text(op, textAt(columns(left), row), textAt(columns(right), row)),
                )
              case _ =>
                val wider = ColumnExpr
                  .wider(columns(left).field.kind, columns(right).field.kind)
                  .getOrElse(throw new IllegalArgumentException(s"$op is not numeric"))
                Cell.Bool(compare(op, wider, columns(left), columns(right), row))
        case ColumnExpr.And(left, right) =>
          boolLogic(columns, left, right, row, and = true)
        case ColumnExpr.Or(left, right) =>
          boolLogic(columns, left, right, row, and = false)
        case ColumnExpr.Not(input) =>
          Cell.Bool(!boolAt(columns(input), row))
        case ColumnExpr.Cast(input, to) =>
          cast(columns(input).cell(row), to)
        case ColumnExpr.Len(input) =>
          columns(input).cell(row) match
            case Cell.Utf8(value) => Cell.Int32(TextRule.length(value))
            case other =>
              throw new IllegalArgumentException(s"length of $other is not supported")
        case ColumnExpr.Substr(input, start, units) =>
          columns(input).cell(row) match
            case Cell.Utf8(value) => Cell.Utf8(TextRule.slice(value, start, units))
            case other =>
              throw new IllegalArgumentException(s"substring of $other is not supported")
        case ColumnExpr.Host(input) =>
          columns(input).cell(row) match
            case Cell.Utf8(value) => Cell.Utf8(HostText.extract(value))
            case other =>
              throw new IllegalArgumentException(s"replace of $other is not supported")
        case ColumnExpr.Upper(input) =>
          textMap(columns, input, row, TextRule.upper, "upper")
        case ColumnExpr.Lower(input) =>
          textMap(columns, input, row, TextRule.lower, "lower")
        case ColumnExpr.Trim(input, end, chars) =>
          textTrim(columns, input, end, chars, row)
        case ColumnExpr.Concat(left, right, skipNull) =>
          textConcat(columns, left, right, skipNull, row)
        case ColumnExpr.ConcatWs(sep, parts) =>
          textConcatWs(columns, sep, parts, row)
        case ColumnExpr.Left(input, count) =>
          textEnd(columns, input, count, row, TextRule.left, "left")
        case ColumnExpr.Right(input, count) =>
          textEnd(columns, input, count, row, TextRule.right, "right")
        case ColumnExpr.StartsWith(input, prefix) =>
          textAffix(columns, input, prefix, row, TextRule.startsWith, "starts_with")
        case ColumnExpr.EndsWith(input, suffix) =>
          textAffix(columns, input, suffix, row, TextRule.endsWith, "ends_with")
        case ColumnExpr.Contains(input, needle) =>
          textAffix(columns, input, needle, row, TextRule.contains, "contains")
        case ColumnExpr.Position(input, needle) =>
          textPosition(columns, input, needle, row)
        case ColumnExpr.Replace(input, from, to) =>
          textReplace(columns, input, from, to, row)
        case ColumnExpr.Translate(input, from, to) =>
          textTranslate(columns, input, from, to, row)
        case ColumnExpr.Ascii(input) =>
          textAscii(columns, input, row)
        case ColumnExpr.Chr(input) =>
          textChr(columns, input, row)
        case ColumnExpr.SplitPart(input, delim, index) =>
          textSplitPart(columns, input, delim, index, row)
        case ColumnExpr.Repeat(input, count) =>
          textRepeat(columns, input, count, row)
        case ColumnExpr.Reverse(input) =>
          textMap(columns, input, row, TextRule.reverse, "reverse")
        case ColumnExpr.Lpad(input, width, pad) =>
          textPad(columns, input, width, pad, row, TextRule.lpad, "lpad")
        case ColumnExpr.Rpad(input, width, pad) =>
          textPad(columns, input, width, pad, row, TextRule.rpad, "rpad")
        case ColumnExpr.Minute(input) =>
          Cell.Int32(EpochMinute.minute(longAt(columns(input), row)))
        case ColumnExpr.TruncMinute(input) =>
          Cell.Int64(EpochMinute.truncate(longAt(columns(input), row)))
        case ColumnExpr.Year(input) =>
          datePart(columns, input, row, DateRule.yearOfDay, DateRule.yearOfEpoch, "year")
        case ColumnExpr.Month(input) =>
          datePart(columns, input, row, DateRule.monthOfDay, DateRule.monthOfEpoch, "month")
        case ColumnExpr.Day(input) =>
          datePart(columns, input, row, DateRule.dayOfMonth, DateRule.dayOfEpoch, "day")
        case ColumnExpr.Hour(input) =>
          datePart(columns, input, row, DateRule.hourOfDay, DateRule.hourOfEpoch, "hour")
        case ColumnExpr.Second(input) =>
          datePart(columns, input, row, DateRule.secondOfDay, DateRule.secondOfEpoch, "second")
        case ColumnExpr.Dow(input) =>
          datePart(columns, input, row, DateRule.dowOfDay, DateRule.dowOfEpoch, "dow")
        case ColumnExpr.Doy(input) =>
          datePart(columns, input, row, DateRule.doyOfDay, DateRule.doyOfEpoch, "doy")
        case ColumnExpr.Quarter(input) =>
          datePart(columns, input, row, DateRule.quarterOfDay, DateRule.quarterOfEpoch, "quarter")
        case ColumnExpr.Week(input) =>
          datePart(columns, input, row, DateRule.weekOfDay, DateRule.weekOfEpoch, "week")
        case ColumnExpr.Isodow(input) =>
          datePart(columns, input, row, DateRule.isodowOfDay, DateRule.isodowOfEpoch, "isodow")
        case ColumnExpr.Isoyear(input) =>
          datePart(columns, input, row, DateRule.isoyearOfDay, DateRule.isoyearOfEpoch, "isoyear")
        case ColumnExpr.Case(condition, thenArm, elseArm) =>
          columns(condition).cell(row) match
            case Cell.Null => Cell.Null
            case Cell.Bool(true) => chosen(columns, thenArm, row)
            case Cell.Bool(false) => chosen(columns, elseArm, row)
            case other => throw new IllegalArgumentException(s"expected a bool, found $other")
        case ColumnExpr.IsNull(input) =>
          columns(input).cell(row) match
            case Cell.Null => Cell.Bool(true)
            case _ => Cell.Bool(false)
        case ColumnExpr.IsTrue(input) =>
          columns(input).cell(row) match
            case Cell.Bool(true) => Cell.Bool(true)
            case Cell.Bool(false) | Cell.Null => Cell.Bool(false)
            case other => throw new IllegalArgumentException(s"expected a bool, found $other")

  private def textMap(
      columns: Vector[WideColumn],
      input: Int,
      row: Int,
      map: String => String,
      name: String,
  ): Cell =
    columns(input).cell(row) match
      case Cell.Utf8(value) => Cell.Utf8(map(value))
      case other =>
        throw new IllegalArgumentException(s"$name of $other is not supported")

  private def textTrim(
      columns: Vector[WideColumn],
      input: Int,
      end: TextTrim,
      chars: Option[Int],
      row: Int,
  ): Cell =
    columns(input).cell(row) match
      case Cell.Utf8(value) =>
        chars match
          case None => Cell.Utf8(TextRule.trim(value, end))
          case Some(at) =>
            columns(at).cell(row) match
              case Cell.Utf8(cut) => Cell.Utf8(TextRule.trim(value, end, cut))
              case other =>
                throw new IllegalArgumentException(s"trim of $other is not supported")
      case other =>
        throw new IllegalArgumentException(s"trim of $other is not supported")

  private def textConcat(
      columns: Vector[WideColumn],
      left: Int,
      right: Int,
      skipNull: Boolean,
      row: Int,
  ): Cell =
    (columns(left).cell(row), columns(right).cell(row)) match
      case (Cell.Utf8(leftValue), Cell.Utf8(rightValue)) =>
        Cell.Utf8(TextRule.concat(leftValue, rightValue))
      case (Cell.Utf8(leftValue), Cell.Null) if skipNull => Cell.Utf8(leftValue)
      case (Cell.Null, Cell.Utf8(rightValue)) if skipNull => Cell.Utf8(rightValue)
      case (Cell.Null, Cell.Null) if skipNull => Cell.Utf8("")
      case (Cell.Null, _) | (_, Cell.Null) => Cell.Null
      case (other, _) =>
        throw new IllegalArgumentException(s"concat of $other is not supported")

  private def textConcatWs(
      columns: Vector[WideColumn],
      sep: Int,
      parts: Vector[Int],
      row: Int,
  ): Cell =
    columns(sep).cell(row) match
      case Cell.Null => Cell.Null
      case Cell.Utf8(sepValue) =>
        val present = parts.flatMap { at =>
          columns(at).cell(row) match
            case Cell.Utf8(value) => Some(value)
            case Cell.Null => None
            case other =>
              throw new IllegalArgumentException(s"concat_ws of $other is not supported")
        }
        Cell.Utf8(TextRule.concatWs(sepValue, present))
      case other =>
        throw new IllegalArgumentException(s"concat_ws of $other is not supported")

  private def textPad(
      columns: Vector[WideColumn],
      input: Int,
      width: Int,
      pad: Int,
      row: Int,
      take: (String, Int, String) => String,
      name: String,
  ): Cell =
    (columns(input).cell(row), columns(width).cell(row), columns(pad).cell(row)) match
      case (Cell.Utf8(text), Cell.Int32(units), Cell.Utf8(fill)) =>
        Cell.Utf8(take(text, units, fill))
      case (Cell.Null, _, _) | (_, Cell.Null, _) | (_, _, Cell.Null) => Cell.Null
      case (other, _, _) =>
        throw new IllegalArgumentException(s"$name of $other is not supported")

  private def textRepeat(
      columns: Vector[WideColumn],
      input: Int,
      count: Int,
      row: Int,
  ): Cell =
    (columns(input).cell(row), columns(count).cell(row)) match
      case (Cell.Utf8(text), Cell.Int32(units)) => Cell.Utf8(TextRule.repeat(text, units.toLong))
      case (Cell.Utf8(text), Cell.Int64(units)) => Cell.Utf8(TextRule.repeat(text, units))
      case (Cell.Null, _) | (_, Cell.Null) => Cell.Null
      case (other, _) =>
        throw new IllegalArgumentException(s"repeat of $other is not supported")

  private def textReplace(
      columns: Vector[WideColumn],
      input: Int,
      from: Int,
      to: Int,
      row: Int,
  ): Cell =
    (columns(input).cell(row), columns(from).cell(row), columns(to).cell(row)) match
      case (Cell.Utf8(text), Cell.Utf8(search), Cell.Utf8(put)) =>
        Cell.Utf8(TextRule.replace(text, search, put))
      case (Cell.Null, _, _) | (_, Cell.Null, _) | (_, _, Cell.Null) => Cell.Null
      case (other, _, _) =>
        throw new IllegalArgumentException(s"replace of $other is not supported")

  private def textTranslate(
      columns: Vector[WideColumn],
      input: Int,
      from: Int,
      to: Int,
      row: Int,
  ): Cell =
    (columns(input).cell(row), columns(from).cell(row), columns(to).cell(row)) match
      case (Cell.Utf8(text), Cell.Utf8(search), Cell.Utf8(put)) =>
        Cell.Utf8(TextRule.translate(text, search, put))
      case (Cell.Null, _, _) | (_, Cell.Null, _) | (_, _, Cell.Null) => Cell.Null
      case (other, _, _) =>
        throw new IllegalArgumentException(s"translate of $other is not supported")

  private def textAscii(columns: Vector[WideColumn], input: Int, row: Int): Cell =
    columns(input).cell(row) match
      case Cell.Utf8(text) => Cell.Int32(TextRule.ascii(text))
      case Cell.Null => Cell.Null
      case other =>
        throw new IllegalArgumentException(s"ascii of $other is not supported")

  private def textChr(columns: Vector[WideColumn], input: Int, row: Int): Cell =
    columns(input).cell(row) match
      case Cell.Int32(code) => Cell.Utf8(TextRule.chr(code))
      case Cell.Null => Cell.Null
      case other =>
        throw new IllegalArgumentException(s"chr of $other is not supported")

  private def textSplitPart(
      columns: Vector[WideColumn],
      input: Int,
      delim: Int,
      index: Int,
      row: Int,
  ): Cell =
    (columns(input).cell(row), columns(delim).cell(row), columns(index).cell(row)) match
      case (Cell.Utf8(text), Cell.Utf8(sep), Cell.Int32(at)) =>
        Cell.Utf8(TextRule.splitPart(text, sep, at.toLong))
      case (Cell.Utf8(text), Cell.Utf8(sep), Cell.Int64(at)) =>
        Cell.Utf8(TextRule.splitPart(text, sep, at))
      case (Cell.Null, _, _) | (_, Cell.Null, _) | (_, _, Cell.Null) => Cell.Null
      case (other, _, _) =>
        throw new IllegalArgumentException(s"split_part of $other is not supported")

  private def textPosition(
      columns: Vector[WideColumn],
      input: Int,
      needle: Int,
      row: Int,
  ): Cell =
    (columns(input).cell(row), columns(needle).cell(row)) match
      case (Cell.Utf8(text), Cell.Utf8(part)) => Cell.Int32(TextRule.position(text, part))
      case (Cell.Null, _) | (_, Cell.Null) => Cell.Null
      case (other, _) =>
        throw new IllegalArgumentException(s"position of $other is not supported")

  private def textAffix(
      columns: Vector[WideColumn],
      input: Int,
      pattern: Int,
      row: Int,
      test: (String, String) => Boolean,
      name: String,
  ): Cell =
    (columns(input).cell(row), columns(pattern).cell(row)) match
      case (Cell.Utf8(text), Cell.Utf8(part)) => Cell.Bool(test(text, part))
      case (Cell.Null, _) | (_, Cell.Null) => Cell.Null
      case (other, _) =>
        throw new IllegalArgumentException(s"$name of $other is not supported")

  private def textEnd(
      columns: Vector[WideColumn],
      input: Int,
      count: Int,
      row: Int,
      take: (String, Int) => String,
      name: String,
  ): Cell =
    (columns(input).cell(row), columns(count).cell(row)) match
      case (Cell.Utf8(text), Cell.Int32(units)) => Cell.Utf8(take(text, units))
      case (Cell.Utf8(text), Cell.Int64(units)) => Cell.Utf8(take(text, unitsOf(units)))
      case (Cell.Null, _) | (_, Cell.Null) => Cell.Null
      case (other, _) =>
        throw new IllegalArgumentException(s"$name of $other is not supported")

  private def unitsOf(value: Long): Int =
    if value > Int.MaxValue then Int.MaxValue
    else if value < Int.MinValue then Int.MinValue
    else value.toInt

  private def datePart(
      columns: Vector[WideColumn],
      input: Int,
      row: Int,
      ofDay: Int => Int,
      ofEpoch: Long => Int,
      name: String,
  ): Cell =
    columns(input).field.kind match
      case ColumnKind.Int32 => Cell.Int32(ofDay(intAt(columns(input), row)))
      case ColumnKind.Int64 => Cell.Int32(ofEpoch(longAt(columns(input), row)))
      case other => throw new IllegalArgumentException(s"$name of $other is not supported")

  private def binary(
      kind: ColumnKind,
      left: WideColumn,
      right: WideColumn,
      row: Int,
      ints: (Int, Int) => Int,
      longs: (Long, Long) => Long,
      floats: (Float, Float) => Float,
      doubles: (Double, Double) => Double,
  ): Cell = kind match
    case ColumnKind.Int32 => Cell.Int32(ints(intAt(left, row), intAt(right, row)))
    case ColumnKind.Int64 => Cell.Int64(longs(longAt(left, row), longAt(right, row)))
    case ColumnKind.Float32 => Cell.Float32(floats(floatAt(left, row), floatAt(right, row)))
    case ColumnKind.Float64 => Cell.Float64(doubles(doubleAt(left, row), doubleAt(right, row)))
    case _ => throw new IllegalArgumentException(s"arithmetic result $kind")

  private def compare(
      op: CompareOp,
      kind: ColumnKind,
      left: WideColumn,
      right: WideColumn,
      row: Int,
  ): Boolean = kind match
    case ColumnKind.Int32 =>
      op match
        case CompareOp.Gt => intAt(left, row) > intAt(right, row)
        case CompareOp.Ge => intAt(left, row) >= intAt(right, row)
        case CompareOp.Lt => intAt(left, row) < intAt(right, row)
        case CompareOp.Le => intAt(left, row) <= intAt(right, row)
        case CompareOp.Eq => intAt(left, row) == intAt(right, row)
        case CompareOp.Ne => intAt(left, row) != intAt(right, row)
        case CompareOp.Like | CompareOp.Unlike => pattern(op)
    case ColumnKind.Int64 =>
      op match
        case CompareOp.Gt => longAt(left, row) > longAt(right, row)
        case CompareOp.Ge => longAt(left, row) >= longAt(right, row)
        case CompareOp.Lt => longAt(left, row) < longAt(right, row)
        case CompareOp.Le => longAt(left, row) <= longAt(right, row)
        case CompareOp.Eq => longAt(left, row) == longAt(right, row)
        case CompareOp.Ne => longAt(left, row) != longAt(right, row)
        case CompareOp.Like | CompareOp.Unlike => pattern(op)
    case ColumnKind.Float32 =>
      op match
        case CompareOp.Gt => floatAt(left, row) > floatAt(right, row)
        case CompareOp.Ge => floatAt(left, row) >= floatAt(right, row)
        case CompareOp.Lt => floatAt(left, row) < floatAt(right, row)
        case CompareOp.Le => floatAt(left, row) <= floatAt(right, row)
        case CompareOp.Eq => floatAt(left, row) == floatAt(right, row)
        case CompareOp.Ne => floatAt(left, row) != floatAt(right, row)
        case CompareOp.Like | CompareOp.Unlike => pattern(op)
    case ColumnKind.Float64 =>
      op match
        case CompareOp.Gt => doubleAt(left, row) > doubleAt(right, row)
        case CompareOp.Ge => doubleAt(left, row) >= doubleAt(right, row)
        case CompareOp.Lt => doubleAt(left, row) < doubleAt(right, row)
        case CompareOp.Le => doubleAt(left, row) <= doubleAt(right, row)
        case CompareOp.Eq => doubleAt(left, row) == doubleAt(right, row)
        case CompareOp.Ne => doubleAt(left, row) != doubleAt(right, row)
        case CompareOp.Like | CompareOp.Unlike => pattern(op)
    case _ => throw new IllegalArgumentException(s"compare result $kind")

  private def cast(cell: Cell, to: ColumnKind): Cell = (to, cell) match
    case (ColumnKind.Int32, Cell.Int32(value)) => Cell.Int32(value)
    case (ColumnKind.Int32, Cell.Int64(value)) => Cell.Int32(value.toInt)
    case (ColumnKind.Int32, Cell.Float32(value)) => Cell.Int32(value.toInt)
    case (ColumnKind.Int32, Cell.Float64(value)) => Cell.Int32(value.toInt)
    case (ColumnKind.Int64, Cell.Int32(value)) => Cell.Int64(value.toLong)
    case (ColumnKind.Int64, Cell.Int64(value)) => Cell.Int64(value)
    case (ColumnKind.Int64, Cell.Float32(value)) => Cell.Int64(value.toLong)
    case (ColumnKind.Int64, Cell.Float64(value)) => Cell.Int64(value.toLong)
    case (ColumnKind.Float32, Cell.Int32(value)) => Cell.Float32(value.toFloat)
    case (ColumnKind.Float32, Cell.Int64(value)) => Cell.Float32(value.toFloat)
    case (ColumnKind.Float32, Cell.Float32(value)) => Cell.Float32(value)
    case (ColumnKind.Float32, Cell.Float64(value)) => Cell.Float32(value.toFloat)
    case (ColumnKind.Float64, Cell.Int32(value)) => Cell.Float64(value.toDouble)
    case (ColumnKind.Float64, Cell.Int64(value)) => Cell.Float64(value.toDouble)
    case (ColumnKind.Float64, Cell.Float32(value)) => Cell.Float64(value.toDouble)
    case (ColumnKind.Float64, Cell.Float64(value)) => Cell.Float64(value)
    case (ColumnKind.Float64, Cell.Decimal(_, scale, value)) =>
      Cell.Float64(DecimalRules.toDouble(value, scale))
    case (ColumnKind.Decimal(precision, scale), Cell.Int32(value)) =>
      Cell.Decimal(precision, scale, DecimalRules.fromLong(value.toLong, precision, scale))
    case (ColumnKind.Decimal(precision, scale), Cell.Int64(value)) =>
      Cell.Decimal(precision, scale, DecimalRules.fromLong(value, precision, scale))
    case (ColumnKind.Int64, Cell.Decimal(_, scale, value)) =>
      Cell.Int64(DecimalRules.toLong(value, scale))
    case (ColumnKind.Utf8, Cell.Int32(value)) => Cell.Utf8(value.toString)
    case (ColumnKind.Utf8, Cell.Int64(value)) => Cell.Utf8(value.toString)
    case (ColumnKind.Utf8, Cell.Bool(value)) => Cell.Utf8(value.toString)
    case (ColumnKind.Utf8, Cell.Utf8(value)) => Cell.Utf8(value)
    case _ => throw new IllegalArgumentException(s"cannot cast $cell to $to")

  private def ready(columns: Vector[WideColumn], expr: ColumnExpr, row: Int): Boolean =
    expr match
      case ColumnExpr.Add(left, right) => on(columns, left, row) && on(columns, right, row)
      case ColumnExpr.Sub(left, right) => on(columns, left, row) && on(columns, right, row)
      case ColumnExpr.Mul(left, right) => on(columns, left, row) && on(columns, right, row)
      case ColumnExpr.Div(left, right) => on(columns, left, row) && on(columns, right, row)
      case ColumnExpr.Lit(_) => true
      case ColumnExpr.Compare(_, left, right) => on(columns, left, row) && on(columns, right, row)
      case ColumnExpr.And(_, _) => true
      case ColumnExpr.Or(_, _) => true
      case ColumnExpr.Not(input) => on(columns, input, row)
      case ColumnExpr.Cast(input, _) => on(columns, input, row)
      case ColumnExpr.Len(input) => on(columns, input, row)
      case ColumnExpr.Substr(input, _, _) => on(columns, input, row)
      case ColumnExpr.Host(input) => on(columns, input, row)
      case ColumnExpr.Upper(input) => on(columns, input, row)
      case ColumnExpr.Lower(input) => on(columns, input, row)
      case ColumnExpr.Trim(input, _, chars) =>
        on(columns, input, row) && chars.forall(at => on(columns, at, row))
      case ColumnExpr.Concat(left, right, skipNull) =>
        skipNull || (on(columns, left, row) && on(columns, right, row))
      case ColumnExpr.ConcatWs(sep, _) => on(columns, sep, row)
      case ColumnExpr.Left(input, count) => on(columns, input, row) && on(columns, count, row)
      case ColumnExpr.Right(input, count) => on(columns, input, row) && on(columns, count, row)
      case ColumnExpr.StartsWith(input, prefix) =>
        on(columns, input, row) && on(columns, prefix, row)
      case ColumnExpr.EndsWith(input, suffix) =>
        on(columns, input, row) && on(columns, suffix, row)
      case ColumnExpr.Contains(input, needle) =>
        on(columns, input, row) && on(columns, needle, row)
      case ColumnExpr.Position(input, needle) =>
        on(columns, input, row) && on(columns, needle, row)
      case ColumnExpr.Replace(input, from, to) =>
        on(columns, input, row) && on(columns, from, row) && on(columns, to, row)
      case ColumnExpr.Translate(input, from, to) =>
        on(columns, input, row) && on(columns, from, row) && on(columns, to, row)
      case ColumnExpr.Ascii(input) => on(columns, input, row)
      case ColumnExpr.Chr(input) => on(columns, input, row)
      case ColumnExpr.SplitPart(input, delim, index) =>
        on(columns, input, row) && on(columns, delim, row) && on(columns, index, row)
      case ColumnExpr.Repeat(input, count) => on(columns, input, row) && on(columns, count, row)
      case ColumnExpr.Reverse(input) => on(columns, input, row)
      case ColumnExpr.Lpad(input, width, pad) =>
        on(columns, input, row) && on(columns, width, row) && on(columns, pad, row)
      case ColumnExpr.Rpad(input, width, pad) =>
        on(columns, input, row) && on(columns, width, row) && on(columns, pad, row)
      case ColumnExpr.Minute(input) => on(columns, input, row)
      case ColumnExpr.TruncMinute(input) => on(columns, input, row)
      case ColumnExpr.Year(input) => on(columns, input, row)
      case ColumnExpr.Month(input) => on(columns, input, row)
      case ColumnExpr.Day(input) => on(columns, input, row)
      case ColumnExpr.Hour(input) => on(columns, input, row)
      case ColumnExpr.Second(input) => on(columns, input, row)
      case ColumnExpr.Dow(input) => on(columns, input, row)
      case ColumnExpr.Doy(input) => on(columns, input, row)
      case ColumnExpr.Quarter(input) => on(columns, input, row)
      case ColumnExpr.Week(input) => on(columns, input, row)
      case ColumnExpr.Isodow(input) => on(columns, input, row)
      case ColumnExpr.Isoyear(input) => on(columns, input, row)
      case ColumnExpr.Case(_, _, _) => true
      case ColumnExpr.IsNull(_) => true
      case ColumnExpr.IsTrue(_) => true

  /** False decides `AND`. True decides `OR`. A null operand is not read. */
  private def boolLogic(
      columns: Vector[WideColumn],
      left: Int,
      right: Int,
      row: Int,
      and: Boolean,
  ): Cell =
    val leftOn = on(columns, left, row)
    val rightOn = on(columns, right, row)
    if (and) then
      if ((leftOn && !boolAt(columns(left), row)) || (rightOn && !boolAt(columns(right), row)))
      then Cell.Bool(false)
      else if (leftOn && rightOn) then Cell.Bool(true)
      else Cell.Null
    else if ((leftOn && boolAt(columns(left), row)) || (rightOn && boolAt(columns(right), row)))
    then Cell.Bool(true)
    else if (leftOn && rightOn) then Cell.Bool(false)
    else Cell.Null

  private def divInt(left: Int, right: Int): Int =
    if (right == 0) then refuseZero() else left / right

  private def divLong(left: Long, right: Long): Long =
    if (right == 0L) then refuseZero() else left / right

  private def divFloat(left: Float, right: Float): Float =
    if (right == 0.0f) then refuseZero() else left / right

  private def divDouble(left: Double, right: Double): Double =
    if (right == 0.0) then refuseZero() else left / right

  private def refuseZero(): Nothing =
    throw new IllegalArgumentException("divide by zero")

  private def literal(value: ColumnLiteral): Cell = value match
    case ColumnLiteral.Int32(number) => Cell.Int32(number)
    case ColumnLiteral.Int64(number) => Cell.Int64(number)
    case ColumnLiteral.Float64(number) => Cell.Float64(number)
    case ColumnLiteral.Bool(number) => Cell.Bool(number)
    case ColumnLiteral.Decimal(precision, scale, number) =>
      Cell.Decimal(precision, scale, number)
    case ColumnLiteral.Utf8(text) =>
      require(text != null, "a string literal must not be null")
      Cell.Utf8(text)
    case ColumnLiteral.Int32s(_) | ColumnLiteral.Int64s(_) | ColumnLiteral.Float64s(_) |
        ColumnLiteral.Bools(_) | ColumnLiteral.Utf8s(_) | ColumnLiteral.Decimals(_, _, _) =>
      throw new IllegalArgumentException("a list is not a computed column")

  private def decimalCell(
      columns: Vector[WideColumn],
      left: Int,
      right: Int,
      row: Int,
      op: (Long, Int, Int, Long, Int, Int) => (Long, ColumnKind),
  ): Cell =
    val (leftValue, leftPrecision, leftScale) = decimalAt(columns(left), row)
    val (rightValue, rightPrecision, rightScale) = decimalAt(columns(right), row)
    val (value, kind) = op(
      leftValue,
      leftPrecision,
      leftScale,
      rightValue,
      rightPrecision,
      rightScale,
    )
    kind match
      case ColumnKind.Decimal(precision, scale) => Cell.Decimal(precision, scale, value)
      case other => throw new IllegalArgumentException(s"decimal result $other")

  private def decimalAt(column: WideColumn, row: Int): (Long, Int, Int) = column.cell(row) match
    case Cell.Decimal(precision, scale, value) => (value, precision, scale)
    case Cell.Int32(value) =>
      val unscaled = DecimalRules.fromLong(value.toLong, DecimalRules.Int32Precision, 0)
      (unscaled, DecimalRules.Int32Precision, 0)
    case Cell.Int64(value) =>
      val unscaled = DecimalRules.fromLong(value, DecimalRules.MaxPrecision, 0)
      (unscaled, DecimalRules.MaxPrecision, 0)
    case other => throw new IllegalArgumentException(s"expected a decimal, found $other")

  private def comparedDecimal(
      columns: Vector[WideColumn],
      op: CompareOp,
      left: Int,
      right: Int,
      row: Int,
  ): Cell =
    val leftKind = columns(left).field.kind
    val rightKind = columns(right).field.kind
    if (isFloat(leftKind) || isFloat(rightKind)) then
      Cell.Bool(compare(op, ColumnKind.Float64, columns(left), columns(right), row))
    else
      val (leftValue, _, leftScale) = decimalAt(columns(left), row)
      val (rightValue, _, rightScale) = decimalAt(columns(right), row)
      val order = DecimalRules.compare(leftValue, leftScale, rightValue, rightScale)
      Cell.Bool(decimalOrder(op, order))

  private def isDecimal(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Decimal(_, _) => true
    case _ => false

  private def isFloat(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Float32 | ColumnKind.Float64 => true
    case _ => false

  private def decimalOrder(op: CompareOp, order: Int): Boolean = CompareOp.signed(op, order)

  private def pattern(op: CompareOp): Nothing =
    throw new IllegalArgumentException(s"a pattern is not ordered: $op")

  private def on(columns: Vector[WideColumn], ordinal: Int, row: Int): Boolean =
    columns(ordinal).isPresent(row)

  private def intAt(column: WideColumn, row: Int): Int = column.cell(row) match
    case Cell.Int32(value) => value
    case other => throw new IllegalArgumentException(s"expected an int, found $other")

  private def longAt(column: WideColumn, row: Int): Long = column.cell(row) match
    case Cell.Int32(value) => value.toLong
    case Cell.Int64(value) => value
    case other => throw new IllegalArgumentException(s"expected an int or long, found $other")

  private def floatAt(column: WideColumn, row: Int): Float = column.cell(row) match
    case Cell.Int32(value) => value.toFloat
    case Cell.Int64(value) => value.toFloat
    case Cell.Float32(value) => value
    case other => throw new IllegalArgumentException(s"expected a float input, found $other")

  private def doubleAt(column: WideColumn, row: Int): Double = column.cell(row) match
    case Cell.Int32(value) => value.toDouble
    case Cell.Int64(value) => value.toDouble
    case Cell.Float32(value) => value.toDouble
    case Cell.Float64(value) => value
    case Cell.Decimal(_, scale, value) => DecimalRules.toDouble(value, scale)
    case other => throw new IllegalArgumentException(s"expected a numeric input, found $other")

  private def boolAt(column: WideColumn, row: Int): Boolean = column.cell(row) match
    case Cell.Bool(value) => value
    case other => throw new IllegalArgumentException(s"expected a bool, found $other")

  private def textAt(column: WideColumn, row: Int): String = column.cell(row) match
    case Cell.Utf8(value) => value
    case other => throw new IllegalArgumentException(s"expected a string, found $other")

  /** The chosen arm. A missing arm, or a null cell in that arm, yields null. */
  private def chosen(columns: Vector[WideColumn], arm: Option[Int], row: Int): Cell = arm match
    case None => Cell.Null
    case Some(ordinal) => columns(ordinal).cell(row)

  private def reject(field: ColumnField, cell: Cell): Nothing =
    throw new IllegalArgumentException(s"${field.name} produced $cell, expected ${field.kind}")
