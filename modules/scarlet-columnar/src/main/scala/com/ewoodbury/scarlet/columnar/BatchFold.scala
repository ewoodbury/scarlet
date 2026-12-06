package com.ewoodbury.scarlet.columnar

import com.ewoodbury.scarlet.core.*

/**
 * Constant-folds one [[ColumnExpr]] by evaluating a one-row batch.
 *
 * [[WideExpr]] is the only arithmetic. A column that is not a scalar literal is not read: `AND` of
 * false and `OR` of true still fold, and anything else stays unfolded. Divide by zero and a list
 * literal stay unfolded.
 */
object BatchFold:

  /** Installs this fold for [[LiteralFold]]. Repeated calls keep the same function. */
  def bind(): Unit = LiteralFold.register(expr)

  def expr(expr: ColumnExpr, cols: Vector[Option[ColumnLiteral]]): Option[ColumnLiteral] =
    evaluate(expr, cols)

  private def evaluate(
      expr: ColumnExpr,
      cols: Vector[Option[ColumnLiteral]],
  ): Option[ColumnLiteral] = expr match
    case ColumnExpr.Lit(value) => scalar(value)
    case ColumnExpr.And(left, right) =>
      short(left, right, cols, and = true).orElse(whenKnown(expr, cols))
    case ColumnExpr.Or(left, right) =>
      short(left, right, cols, and = false).orElse(whenKnown(expr, cols))
    case other => whenKnown(other, cols)

  private def short(
      left: Int,
      right: Int,
      cols: Vector[Option[ColumnLiteral]],
      and: Boolean,
  ): Option[ColumnLiteral] =
    val leftBool = boolAt(left, cols)
    val rightBool = boolAt(right, cols)
    if and && (leftBool.contains(false) || rightBool.contains(false)) then
      Some(ColumnLiteral.Bool(false))
    else if !and && (leftBool.contains(true) || rightBool.contains(true)) then
      Some(ColumnLiteral.Bool(true))
    else None

  private def whenKnown(
      expr: ColumnExpr,
      cols: Vector[Option[ColumnLiteral]],
  ): Option[ColumnLiteral] =
    val needed = reads(expr)
    if needed.exists(ordinal => scalarAt(ordinal, cols).isEmpty) then None
    else
      val fields = cols.indices.toVector.map { ordinal =>
        val kind = scalarAt(ordinal, cols).map(_.kind).getOrElse(ColumnKind.Int32)
        ColumnField(s"c$ordinal", kind)
      }
      val columns = cols.indices.toVector.map(ordinal => columnAt(ordinal, cols))
      val batch = new ColumnBatch(columns.map(_.logicalType), columns, 1)
      val (outFields, out) = WideExpr.append(batch, fields, expr, "fold")
      val rows = WideBatch.decode(out, outFields)
      rows.headOption.flatMap(row => row.cells.lastOption).flatMap(literalOf)

  private def boolAt(ordinal: Int, cols: Vector[Option[ColumnLiteral]]): Option[Boolean] =
    scalarAt(ordinal, cols).collect { case ColumnLiteral.Bool(value) => value }

  private def scalarAt(ordinal: Int, cols: Vector[Option[ColumnLiteral]]): Option[ColumnLiteral] =
    cols.lift(ordinal).flatten.flatMap(scalar)

  private def scalar(value: ColumnLiteral): Option[ColumnLiteral] = value match
    case _: ColumnLiteral.Int32s | _: ColumnLiteral.Int64s | _: ColumnLiteral.Float64s |
        _: ColumnLiteral.Bools | _: ColumnLiteral.Utf8s | _: ColumnLiteral.Decimals =>
      None
    case other => Some(other)

  private def columnAt(ordinal: Int, cols: Vector[Option[ColumnLiteral]]): Column =
    scalarAt(ordinal, cols) match
      case Some(value) => present(value)
      case None =>
        Int32Column.of(Array(0), Validity.pack(1, _ => false), 1)

  private def present(value: ColumnLiteral): Column =
    val valid = Validity.allValid(1)
    value match
      case ColumnLiteral.Int32(number) => Int32Column.of(Array(number), valid, 1)
      case ColumnLiteral.Int64(number) => Int64Column.of(Array(number), valid, 1)
      case ColumnLiteral.Float64(number) => Float64Column.of(Array(number), valid, 1)
      case ColumnLiteral.Bool(flag) =>
        val byte: Byte = if flag then 1.toByte else 0.toByte
        BoolColumn.of(Array(byte), valid, 1)
      case ColumnLiteral.Decimal(precision, scale, number) =>
        DecimalColumn.of(precision, scale, Array(number), valid, 1)
      case ColumnLiteral.Utf8(text) =>
        require(text != null, "a string literal must not be null")
        DictUtf8Column.allValid(Array(text))
      case ColumnLiteral.Int32s(_) | ColumnLiteral.Int64s(_) | ColumnLiteral.Float64s(_) |
          ColumnLiteral.Bools(_) | ColumnLiteral.Utf8s(_) | ColumnLiteral.Decimals(_, _, _) =>
        throw new IllegalArgumentException("a list is not a computed column")

  private def literalOf(cell: Cell): Option[ColumnLiteral] = cell match
    case Cell.Int32(value) => Some(ColumnLiteral.Int32(value))
    case Cell.Int64(value) => Some(ColumnLiteral.Int64(value))
    case Cell.Float64(value) => Some(ColumnLiteral.Float64(value))
    case Cell.Bool(value) => Some(ColumnLiteral.Bool(value))
    case Cell.Decimal(precision, scale, value) =>
      Some(ColumnLiteral.Decimal(precision, scale, value))
    case Cell.Utf8(value) => Some(ColumnLiteral.Utf8(value))
    case Cell.Null | Cell.Float32(_) => None

  private def reads(expr: ColumnExpr): Vector[Int] = expr match
    case ColumnExpr.Add(left, right) => Vector(left, right)
    case ColumnExpr.Sub(left, right) => Vector(left, right)
    case ColumnExpr.Mul(left, right) => Vector(left, right)
    case ColumnExpr.Div(left, right) => Vector(left, right)
    case ColumnExpr.Lit(_) => Vector.empty
    case ColumnExpr.Compare(_, left, right) => Vector(left, right)
    case ColumnExpr.And(left, right) => Vector(left, right)
    case ColumnExpr.Or(left, right) => Vector(left, right)
    case ColumnExpr.Not(input) => Vector(input)
    case ColumnExpr.Cast(input, _) => Vector(input)
    case ColumnExpr.Len(input) => Vector(input)
    case ColumnExpr.Substr(input, _, _) => Vector(input)
    case ColumnExpr.Host(input) => Vector(input)
    case ColumnExpr.Upper(input) => Vector(input)
    case ColumnExpr.Lower(input) => Vector(input)
    case ColumnExpr.Trim(input, _, chars) => Vector(input) ++ chars.toVector
    case ColumnExpr.Concat(left, right, _) => Vector(left, right)
    case ColumnExpr.ConcatWs(sep, parts) => sep +: parts
    case ColumnExpr.Left(input, count) => Vector(input, count)
    case ColumnExpr.Right(input, count) => Vector(input, count)
    case ColumnExpr.StartsWith(input, prefix) => Vector(input, prefix)
    case ColumnExpr.EndsWith(input, suffix) => Vector(input, suffix)
    case ColumnExpr.Contains(input, needle) => Vector(input, needle)
    case ColumnExpr.Position(input, needle) => Vector(input, needle)
    case ColumnExpr.Replace(input, from, to) => Vector(input, from, to)
    case ColumnExpr.Translate(input, from, to) => Vector(input, from, to)
    case ColumnExpr.Ascii(input) => Vector(input)
    case ColumnExpr.Chr(input) => Vector(input)
    case ColumnExpr.SplitPart(input, delim, index) => Vector(input, delim, index)
    case ColumnExpr.Repeat(input, count) => Vector(input, count)
    case ColumnExpr.Reverse(input) => Vector(input)
    case ColumnExpr.Lpad(input, width, pad) => Vector(input, width, pad)
    case ColumnExpr.Rpad(input, width, pad) => Vector(input, width, pad)
    case ColumnExpr.Minute(input) => Vector(input)
    case ColumnExpr.TruncMinute(input) => Vector(input)
    case ColumnExpr.Year(input) => Vector(input)
    case ColumnExpr.Month(input) => Vector(input)
    case ColumnExpr.Day(input) => Vector(input)
    case ColumnExpr.Hour(input) => Vector(input)
    case ColumnExpr.Second(input) => Vector(input)
    case ColumnExpr.Dow(input) => Vector(input)
    case ColumnExpr.Doy(input) => Vector(input)
    case ColumnExpr.Quarter(input) => Vector(input)
    case ColumnExpr.Week(input) => Vector(input)
    case ColumnExpr.Isodow(input) => Vector(input)
    case ColumnExpr.Isoyear(input) => Vector(input)
    case ColumnExpr.Case(condition, thenArm, elseArm) =>
      Vector(condition) ++ thenArm.toVector ++ elseArm.toVector
    case ColumnExpr.IsNull(input) => Vector(input)
    case ColumnExpr.IsTrue(input) => Vector(input)
