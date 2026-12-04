package com.ewoodbury.scarlet.core

/**
 * Evaluates a [[ColumnExpr]] when every read column is a known scalar literal. A list literal, a
 * missing column, or an evaluation error stays unfolded, including divide by zero.
 *
 * Arithmetic, compares, and casts follow [[WideCompute]]. `AND` of false is false and `OR` of true
 * is true even when the other side is unknown.
 */
private[core] object LiteralFold:

  def expr(expr: ColumnExpr, cols: Vector[Option[ColumnLiteral]]): Option[ColumnLiteral] =
    try eval(expr, cols)
    catch case _: IllegalArgumentException | _: ArithmeticException => None

  def cellOf(literal: ColumnLiteral): Option[Cell] = literal match
    case ColumnLiteral.Int32(value) => Some(Cell.Int32(value))
    case ColumnLiteral.Int64(value) => Some(Cell.Int64(value))
    case ColumnLiteral.Float64(value) => Some(Cell.Float64(value))
    case ColumnLiteral.Bool(value) => Some(Cell.Bool(value))
    case ColumnLiteral.Decimal(precision, scale, value) =>
      Some(Cell.Decimal(precision, scale, value))
    case ColumnLiteral.Utf8(value) => Some(Cell.Utf8(value))
    case _ => None

  def same(left: ColumnLiteral, right: ColumnLiteral): Boolean = (left, right) match
    case (ColumnLiteral.Int32(a), ColumnLiteral.Int32(b)) => a == b
    case (ColumnLiteral.Int64(a), ColumnLiteral.Int64(b)) => a == b
    case (ColumnLiteral.Float64(a), ColumnLiteral.Float64(b)) => a == b
    case (ColumnLiteral.Bool(a), ColumnLiteral.Bool(b)) => a == b
    case (ColumnLiteral.Utf8(a), ColumnLiteral.Utf8(b)) => a.compareTo(b) == 0
    case (
          ColumnLiteral.Decimal(leftPrecision, leftScale, leftValue),
          ColumnLiteral.Decimal(rightPrecision, rightScale, rightValue),
        ) =>
      leftPrecision == rightPrecision && leftScale == rightScale && leftValue == rightValue
    case _ => false

  private def eval(expr: ColumnExpr, cols: Vector[Option[ColumnLiteral]]): Option[ColumnLiteral] =
    expr match
      case ColumnExpr.Lit(value) => scalar(value)
      case add @ ColumnExpr.Add(left, right) =>
        arithmetic(add, left, right, cols, DecimalRules.add, _ + _, _ + _, _ + _)
      case sub @ ColumnExpr.Sub(left, right) =>
        arithmetic(sub, left, right, cols, DecimalRules.subtract, _ - _, _ - _, _ - _)
      case mul @ ColumnExpr.Mul(left, right) =>
        arithmetic(mul, left, right, cols, DecimalRules.multiply, _ * _, _ * _, _ * _)
      case ColumnExpr.Div(left, right) => divide(left, right, cols)
      case ColumnExpr.Compare(op, left, right) =>
        for
          leftLit <- cols.lift(left).flatten.flatMap(scalar)
          rightLit <- cols.lift(right).flatten.flatMap(scalar)
          result <- compared(op, leftLit, rightLit)
        yield result
      case ColumnExpr.And(left, right) => junction(left, right, cols, and = true)
      case ColumnExpr.Or(left, right) => junction(left, right, cols, and = false)
      case ColumnExpr.Not(input) =>
        cols.lift(input).flatten.flatMap(scalar).collect { case ColumnLiteral.Bool(value) =>
          ColumnLiteral.Bool(!value)
        }
      case ColumnExpr.Cast(input, to) =>
        cols.lift(input).flatten.flatMap(scalar).flatMap(literal => cast(literal, to))
      case ColumnExpr.Len(input) =>
        cols.lift(input).flatten.flatMap(scalar).collect { case ColumnLiteral.Utf8(value) =>
          ColumnLiteral.Int32(TextRule.length(value))
        }
      case ColumnExpr.Upper(input) =>
        cols.lift(input).flatten.flatMap(scalar).collect { case ColumnLiteral.Utf8(value) =>
          ColumnLiteral.Utf8(TextRule.upper(value))
        }
      case ColumnExpr.Lower(input) =>
        cols.lift(input).flatten.flatMap(scalar).collect { case ColumnLiteral.Utf8(value) =>
          ColumnLiteral.Utf8(TextRule.lower(value))
        }
      case ColumnExpr.Trim(input, end, chars) =>
        foldedTrim(input, end, chars, cols)
      case ColumnExpr.Concat(left, right, _) =>
        foldedConcat(left, right, cols)
      case ColumnExpr.ConcatWs(sep, parts) =>
        foldedConcatWs(sep, parts, cols)
      case ColumnExpr.Left(input, count) =>
        foldedEnd(input, count, cols, TextRule.left)
      case ColumnExpr.Right(input, count) =>
        foldedEnd(input, count, cols, TextRule.right)
      case ColumnExpr.StartsWith(input, prefix) =>
        foldedAffix(input, prefix, cols, TextRule.startsWith)
      case ColumnExpr.EndsWith(input, suffix) =>
        foldedAffix(input, suffix, cols, TextRule.endsWith)
      case ColumnExpr.Contains(input, needle) =>
        foldedAffix(input, needle, cols, TextRule.contains)
      case ColumnExpr.Position(input, needle) =>
        foldedPosition(input, needle, cols)
      case ColumnExpr.Replace(input, from, to) =>
        foldedReplace(input, from, to, cols)
      case ColumnExpr.Translate(input, from, to) =>
        foldedTranslate(input, from, to, cols)
      case ColumnExpr.Ascii(input) =>
        cols.lift(input).flatten.flatMap(scalar).collect { case ColumnLiteral.Utf8(value) =>
          ColumnLiteral.Int32(TextRule.ascii(value))
        }
      case ColumnExpr.Chr(input) =>
        cols.lift(input).flatten.flatMap(scalar).collect { case ColumnLiteral.Int32(code) =>
          ColumnLiteral.Utf8(TextRule.chr(code))
        }
      case ColumnExpr.SplitPart(input, delim, index) =>
        foldedSplitPart(input, delim, index, cols)
      case ColumnExpr.Repeat(input, count) =>
        foldedRepeat(input, count, cols)
      case ColumnExpr.Reverse(input) =>
        cols.lift(input).flatten.flatMap(scalar).collect { case ColumnLiteral.Utf8(value) =>
          ColumnLiteral.Utf8(TextRule.reverse(value))
        }
      case ColumnExpr.Lpad(input, width, pad) =>
        foldedPad(input, width, pad, cols, TextRule.lpad)
      case ColumnExpr.Rpad(input, width, pad) =>
        foldedPad(input, width, pad, cols, TextRule.rpad)
      case ColumnExpr.IsNull(input) =>
        cols.lift(input).flatten.flatMap(scalar).map(_ => ColumnLiteral.Bool(false))
      case _ => None

  private def foldedPad(
      input: Int,
      width: Int,
      pad: Int,
      cols: Vector[Option[ColumnLiteral]],
      take: (String, Int, String) => String,
  ): Option[ColumnLiteral] =
    (
      cols.lift(input).flatten.flatMap(scalar),
      cols.lift(width).flatten.flatMap(scalar),
      cols.lift(pad).flatten.flatMap(scalar),
    ) match
      case (
            Some(ColumnLiteral.Utf8(text)),
            Some(ColumnLiteral.Int32(units)),
            Some(ColumnLiteral.Utf8(fill)),
          ) =>
        Some(ColumnLiteral.Utf8(take(text, units, fill)))
      case _ => None

  private def foldedSplitPart(
      input: Int,
      delim: Int,
      index: Int,
      cols: Vector[Option[ColumnLiteral]],
  ): Option[ColumnLiteral] =
    (
      cols.lift(input).flatten.flatMap(scalar),
      cols.lift(delim).flatten.flatMap(scalar),
      cols.lift(index).flatten.flatMap(scalar),
    ) match
      case (
            Some(ColumnLiteral.Utf8(text)),
            Some(ColumnLiteral.Utf8(sep)),
            Some(ColumnLiteral.Int32(at)),
          ) =>
        Some(ColumnLiteral.Utf8(TextRule.splitPart(text, sep, at.toLong)))
      case (
            Some(ColumnLiteral.Utf8(text)),
            Some(ColumnLiteral.Utf8(sep)),
            Some(ColumnLiteral.Int64(at)),
          ) =>
        Some(ColumnLiteral.Utf8(TextRule.splitPart(text, sep, at)))
      case _ => None

  private def foldedRepeat(
      input: Int,
      count: Int,
      cols: Vector[Option[ColumnLiteral]],
  ): Option[ColumnLiteral] =
    (cols.lift(input).flatten.flatMap(scalar), cols.lift(count).flatten.flatMap(scalar)) match
      case (Some(ColumnLiteral.Utf8(text)), Some(ColumnLiteral.Int32(units))) =>
        Some(ColumnLiteral.Utf8(TextRule.repeat(text, units.toLong)))
      case (Some(ColumnLiteral.Utf8(text)), Some(ColumnLiteral.Int64(units))) =>
        Some(ColumnLiteral.Utf8(TextRule.repeat(text, units)))
      case _ => None

  private def foldedReplace(
      input: Int,
      from: Int,
      to: Int,
      cols: Vector[Option[ColumnLiteral]],
  ): Option[ColumnLiteral] =
    (
      cols.lift(input).flatten.flatMap(scalar),
      cols.lift(from).flatten.flatMap(scalar),
      cols.lift(to).flatten.flatMap(scalar),
    ) match
      case (
            Some(ColumnLiteral.Utf8(text)),
            Some(ColumnLiteral.Utf8(search)),
            Some(ColumnLiteral.Utf8(put)),
          ) =>
        Some(ColumnLiteral.Utf8(TextRule.replace(text, search, put)))
      case _ => None

  private def foldedTranslate(
      input: Int,
      from: Int,
      to: Int,
      cols: Vector[Option[ColumnLiteral]],
  ): Option[ColumnLiteral] =
    (
      cols.lift(input).flatten.flatMap(scalar),
      cols.lift(from).flatten.flatMap(scalar),
      cols.lift(to).flatten.flatMap(scalar),
    ) match
      case (
            Some(ColumnLiteral.Utf8(text)),
            Some(ColumnLiteral.Utf8(search)),
            Some(ColumnLiteral.Utf8(put)),
          ) =>
        Some(ColumnLiteral.Utf8(TextRule.translate(text, search, put)))
      case _ => None

  private def foldedPosition(
      input: Int,
      needle: Int,
      cols: Vector[Option[ColumnLiteral]],
  ): Option[ColumnLiteral] =
    (cols.lift(input).flatten.flatMap(scalar), cols.lift(needle).flatten.flatMap(scalar)) match
      case (Some(ColumnLiteral.Utf8(text)), Some(ColumnLiteral.Utf8(part))) =>
        Some(ColumnLiteral.Int32(TextRule.position(text, part)))
      case _ => None

  private def foldedAffix(
      input: Int,
      pattern: Int,
      cols: Vector[Option[ColumnLiteral]],
      test: (String, String) => Boolean,
  ): Option[ColumnLiteral] =
    (cols.lift(input).flatten.flatMap(scalar), cols.lift(pattern).flatten.flatMap(scalar)) match
      case (Some(ColumnLiteral.Utf8(text)), Some(ColumnLiteral.Utf8(part))) =>
        Some(ColumnLiteral.Bool(test(text, part)))
      case _ => None

  private def foldedEnd(
      input: Int,
      count: Int,
      cols: Vector[Option[ColumnLiteral]],
      take: (String, Int) => String,
  ): Option[ColumnLiteral] =
    (cols.lift(input).flatten.flatMap(scalar), cols.lift(count).flatten.flatMap(scalar)) match
      case (Some(ColumnLiteral.Utf8(text)), Some(ColumnLiteral.Int32(units))) =>
        Some(ColumnLiteral.Utf8(take(text, units)))
      case (Some(ColumnLiteral.Utf8(text)), Some(ColumnLiteral.Int64(units))) =>
        Some(ColumnLiteral.Utf8(take(text, unitsOf(units))))
      case _ => None

  private def unitsOf(value: Long): Int =
    if value > Int.MaxValue then Int.MaxValue
    else if value < Int.MinValue then Int.MinValue
    else value.toInt

  private def foldedConcat(
      left: Int,
      right: Int,
      cols: Vector[Option[ColumnLiteral]],
  ): Option[ColumnLiteral] =
    (cols.lift(left).flatten.flatMap(scalar), cols.lift(right).flatten.flatMap(scalar)) match
      case (Some(ColumnLiteral.Utf8(leftValue)), Some(ColumnLiteral.Utf8(rightValue))) =>
        Some(ColumnLiteral.Utf8(TextRule.concat(leftValue, rightValue)))
      case _ => None

  private def foldedConcatWs(
      sep: Int,
      parts: Vector[Int],
      cols: Vector[Option[ColumnLiteral]],
  ): Option[ColumnLiteral] =
    cols.lift(sep).flatten.flatMap(scalar) match
      case Some(ColumnLiteral.Utf8(sepValue)) =>
        val folded = parts.map(at => cols.lift(at).flatten.flatMap(scalar))
        if folded.forall(_.isDefined) then
          val present = folded.collect { case Some(ColumnLiteral.Utf8(value)) => value }
          if present.sizeCompare(parts) == 0 then
            Some(ColumnLiteral.Utf8(TextRule.concatWs(sepValue, present)))
          else None
        else None
      case _ => None

  private def foldedTrim(
      input: Int,
      end: TextTrim,
      chars: Option[Int],
      cols: Vector[Option[ColumnLiteral]],
  ): Option[ColumnLiteral] =
    cols.lift(input).flatten.flatMap(scalar) match
      case Some(ColumnLiteral.Utf8(value)) =>
        chars match
          case None => Some(ColumnLiteral.Utf8(TextRule.trim(value, end)))
          case Some(at) =>
            cols.lift(at).flatten.flatMap(scalar).collect { case ColumnLiteral.Utf8(cut) =>
              ColumnLiteral.Utf8(TextRule.trim(value, end, cut))
            }
      case _ => None

  private def arithmetic(
      expr: ColumnExpr,
      left: Int,
      right: Int,
      cols: Vector[Option[ColumnLiteral]],
      decimals: (Long, Int, Int, Long, Int, Int) => (Long, ColumnKind),
      ints: (Int, Int) => Int,
      longs: (Long, Long) => Long,
      doubles: (Double, Double) => Double,
  ): Option[ColumnLiteral] =
    for
      leftLit <- cols.lift(left).flatten.flatMap(scalar)
      rightLit <- cols.lift(right).flatten.flatMap(scalar)
      kind <- ColumnExpr.resultKind(expr, fieldsOf(cols, left, leftLit, right, rightLit))
      result <- numeric(kind, leftLit, rightLit, decimals, ints, longs, doubles)
    yield result

  /** Kind comes from the real expression; Add is only used to ask [[ColumnExpr.wider]]. */
  private def numeric(
      kind: ColumnKind,
      left: ColumnLiteral,
      right: ColumnLiteral,
      decimals: (Long, Int, Int, Long, Int, Int) => (Long, ColumnKind),
      ints: (Int, Int) => Int,
      longs: (Long, Long) => Long,
      doubles: (Double, Double) => Double,
  ): Option[ColumnLiteral] = kind match
    case ColumnKind.Int32 =>
      for
        a <- asInt(left)
        b <- asInt(right)
      yield ColumnLiteral.Int32(ints(a, b))
    case ColumnKind.Int64 =>
      for
        a <- asLong(left)
        b <- asLong(right)
      yield ColumnLiteral.Int64(longs(a, b))
    case ColumnKind.Float64 =>
      for
        a <- asDouble(left)
        b <- asDouble(right)
      yield ColumnLiteral.Float64(doubles(a, b))
    case ColumnKind.Decimal(_, _) =>
      for
        (leftValue, leftPrecision, leftScale) <- asDecimal(left)
        (rightValue, rightPrecision, rightScale) <- asDecimal(right)
        (value, resultKind) =
          decimals(leftValue, leftPrecision, leftScale, rightValue, rightPrecision, rightScale)
        folded <- literalDecimal(value, resultKind)
      yield folded
    case _ => None

  private def divide(
      left: Int,
      right: Int,
      cols: Vector[Option[ColumnLiteral]],
  ): Option[ColumnLiteral] =
    for
      leftLit <- cols.lift(left).flatten.flatMap(scalar)
      rightLit <- cols.lift(right).flatten.flatMap(scalar)
      kind <- ColumnExpr.resultKind(
        ColumnExpr.Div(left, right),
        fieldsOf(cols, left, leftLit, right, rightLit),
      )
      result <- kind match
        case ColumnKind.Int32 =>
          for
            a <- asInt(leftLit)
            b <- asInt(rightLit)
            if b != 0
          yield ColumnLiteral.Int32(a / b)
        case ColumnKind.Int64 =>
          for
            a <- asLong(leftLit)
            b <- asLong(rightLit)
            if b != 0L
          yield ColumnLiteral.Int64(a / b)
        case ColumnKind.Float64 =>
          for
            a <- asDouble(leftLit)
            b <- asDouble(rightLit)
            if b != 0.0
          yield ColumnLiteral.Float64(a / b)
        case ColumnKind.Decimal(_, _) =>
          for
            (leftValue, leftPrecision, leftScale) <- asDecimal(leftLit)
            (rightValue, rightPrecision, rightScale) <- asDecimal(rightLit)
            if rightValue != 0L
            (value, resultKind) = DecimalRules.divide(
              leftValue,
              leftPrecision,
              leftScale,
              rightValue,
              rightPrecision,
              rightScale,
            )
            folded <- literalDecimal(value, resultKind)
          yield folded
        case _ => None
    yield result

  private def compared(
      op: CompareOp,
      left: ColumnLiteral,
      right: ColumnLiteral,
  ): Option[ColumnLiteral] =
    (left, right) match
      case (ColumnLiteral.Utf8(a), ColumnLiteral.Utf8(b)) =>
        Some(ColumnLiteral.Bool(CompareOp.text(op, a, b)))
      case (
            ColumnLiteral.Decimal(_, leftScale, leftValue),
            ColumnLiteral.Decimal(_, rightScale, rightValue),
          ) =>
        Some(
          ColumnLiteral.Bool(
            CompareOp.signed(
              op,
              DecimalRules.compare(leftValue, leftScale, rightValue, rightScale),
            ),
          ),
        )
      case _ =>
        ColumnExpr.wider(left.kind, right.kind).flatMap {
          case ColumnKind.Int32 =>
            for
              a <- asInt(left)
              b <- asInt(right)
            yield ColumnLiteral.Bool(ordered(op, a.compareTo(b)))
          case ColumnKind.Int64 =>
            for
              a <- asLong(left)
              b <- asLong(right)
            yield ColumnLiteral.Bool(ordered(op, a.compareTo(b)))
          case ColumnKind.Float64 =>
            for
              a <- asDouble(left)
              b <- asDouble(right)
            yield ColumnLiteral.Bool(ordered(op, a.compareTo(b)))
          case _ => None
        }

  private def ordered(op: CompareOp, order: Int): Boolean = op match
    case CompareOp.Like | CompareOp.Unlike =>
      throw new IllegalArgumentException("a pattern is not ordered")
    case _ => CompareOp.signed(op, order)

  private def junction(
      left: Int,
      right: Int,
      cols: Vector[Option[ColumnLiteral]],
      and: Boolean,
  ): Option[ColumnLiteral] =
    val leftLit = cols.lift(left).flatten.flatMap(scalar)
    val rightLit = cols.lift(right).flatten.flatMap(scalar)
    (leftLit, rightLit, and) match
      case (Some(ColumnLiteral.Bool(false)), _, true) => Some(ColumnLiteral.Bool(false))
      case (_, Some(ColumnLiteral.Bool(false)), true) => Some(ColumnLiteral.Bool(false))
      case (Some(ColumnLiteral.Bool(true)), _, false) => Some(ColumnLiteral.Bool(true))
      case (_, Some(ColumnLiteral.Bool(true)), false) => Some(ColumnLiteral.Bool(true))
      case (Some(ColumnLiteral.Bool(leftValue)), Some(ColumnLiteral.Bool(rightValue)), true) =>
        Some(ColumnLiteral.Bool(leftValue && rightValue))
      case (Some(ColumnLiteral.Bool(leftValue)), Some(ColumnLiteral.Bool(rightValue)), false) =>
        Some(ColumnLiteral.Bool(leftValue || rightValue))
      case _ => None

  private def cast(literal: ColumnLiteral, to: ColumnKind): Option[ColumnLiteral] =
    cellOf(literal).flatMap { cell =>
      (to, cell) match
        case (ColumnKind.Int32, Cell.Int32(value)) => Some(ColumnLiteral.Int32(value))
        case (ColumnKind.Int32, Cell.Int64(value)) => Some(ColumnLiteral.Int32(value.toInt))
        case (ColumnKind.Int32, Cell.Float64(value)) => Some(ColumnLiteral.Int32(value.toInt))
        case (ColumnKind.Int64, Cell.Int32(value)) => Some(ColumnLiteral.Int64(value.toLong))
        case (ColumnKind.Int64, Cell.Int64(value)) => Some(ColumnLiteral.Int64(value))
        case (ColumnKind.Int64, Cell.Float64(value)) => Some(ColumnLiteral.Int64(value.toLong))
        case (ColumnKind.Int64, Cell.Decimal(_, scale, value)) =>
          Some(ColumnLiteral.Int64(DecimalRules.toLong(value, scale)))
        case (ColumnKind.Float64, Cell.Int32(value)) => Some(ColumnLiteral.Float64(value.toDouble))
        case (ColumnKind.Float64, Cell.Int64(value)) => Some(ColumnLiteral.Float64(value.toDouble))
        case (ColumnKind.Float64, Cell.Float64(value)) => Some(ColumnLiteral.Float64(value))
        case (ColumnKind.Float64, Cell.Decimal(_, scale, value)) =>
          Some(ColumnLiteral.Float64(DecimalRules.toDouble(value, scale)))
        case (ColumnKind.Decimal(precision, scale), Cell.Int32(value)) =>
          Some(
            ColumnLiteral.Decimal(
              precision,
              scale,
              DecimalRules.fromLong(value.toLong, precision, scale),
            ),
          )
        case (ColumnKind.Decimal(precision, scale), Cell.Int64(value)) =>
          Some(
            ColumnLiteral.Decimal(precision, scale, DecimalRules.fromLong(value, precision, scale)),
          )
        case (ColumnKind.Utf8, Cell.Int32(value)) => Some(ColumnLiteral.Utf8(value.toString))
        case (ColumnKind.Utf8, Cell.Int64(value)) => Some(ColumnLiteral.Utf8(value.toString))
        case (ColumnKind.Utf8, Cell.Bool(value)) => Some(ColumnLiteral.Utf8(value.toString))
        case (ColumnKind.Utf8, Cell.Utf8(value)) => Some(ColumnLiteral.Utf8(value))
        case _ => None
    }

  private def literalDecimal(value: Long, kind: ColumnKind): Option[ColumnLiteral] = kind match
    case ColumnKind.Decimal(precision, scale) =>
      Some(ColumnLiteral.Decimal(precision, scale, value))
    case _ => None

  private def fieldsOf(
      cols: Vector[Option[ColumnLiteral]],
      left: Int,
      leftLit: ColumnLiteral,
      right: Int,
      rightLit: ColumnLiteral,
  ): Vector[ColumnField] =
    val width = math.max(cols.size, math.max(left, right) + 1)
    (0 until width).toVector.map { ordinal =>
      val kind =
        if ordinal == left then leftLit.kind
        else if ordinal == right then rightLit.kind
        else cols.lift(ordinal).flatten.map(_.kind).getOrElse(ColumnKind.Int32)
      ColumnField(s"c$ordinal", kind)
    }

  private def scalar(value: ColumnLiteral): Option[ColumnLiteral] = value match
    case _: ColumnLiteral.Int32s | _: ColumnLiteral.Int64s | _: ColumnLiteral.Float64s |
        _: ColumnLiteral.Bools | _: ColumnLiteral.Utf8s | _: ColumnLiteral.Decimals =>
      None
    case other => Some(other)

  private def asInt(literal: ColumnLiteral): Option[Int] = literal match
    case ColumnLiteral.Int32(value) => Some(value)
    case _ => None

  private def asLong(literal: ColumnLiteral): Option[Long] = literal match
    case ColumnLiteral.Int32(value) => Some(value.toLong)
    case ColumnLiteral.Int64(value) => Some(value)
    case _ => None

  private def asDouble(literal: ColumnLiteral): Option[Double] = literal match
    case ColumnLiteral.Int32(value) => Some(value.toDouble)
    case ColumnLiteral.Int64(value) => Some(value.toDouble)
    case ColumnLiteral.Float64(value) => Some(value)
    case ColumnLiteral.Decimal(_, scale, value) => Some(DecimalRules.toDouble(value, scale))
    case _ => None

  private def asDecimal(literal: ColumnLiteral): Option[(Long, Int, Int)] = literal match
    case ColumnLiteral.Int32(value) => Some((value.toLong, 10, 0))
    case ColumnLiteral.Int64(value) => Some((value, 18, 0))
    case ColumnLiteral.Decimal(precision, scale, value) => Some((value, precision, scale))
    case _ => None
