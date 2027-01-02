package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.Check.require
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, ColumnLiteral, LiteralFold}

/**
 * Constant-folds one [[com.ewoodbury.scarlet.core.internal.ColumnExpr]] by evaluating a one-row
 * batch.
 *
 * [[WideExpr]] is the only arithmetic. A column that is not a scalar literal is not read: `AND` of
 * false and `OR` of true still fold, and anything else stays unfolded. Divide by zero and a list
 * literal stay unfolded.
 */
private[scarlet] object BatchFold:

  /**
   * Installs this fold for [[com.ewoodbury.scarlet.core.internal.LiteralFold]]. Repeated calls
   * keep the same function.
   */
  def bind(): Unit = LiteralFold.register(expr)

  def expr(expr: ColumnExpr, cols: Vector[Option[ColumnLiteral]]): Option[ColumnLiteral] =
    evaluate(expr, cols)

  private def evaluate(
      expr: ColumnExpr,
      cols: Vector[Option[ColumnLiteral]],
  ): Option[ColumnLiteral] = expr match
    case ColumnExpr.Lit(value) => scalar(value)
    case _: ColumnExpr.ListLit | _: ColumnExpr.ListBuild => None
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
    if containsUserCall(expr) then None
    else
      val needed = ColumnExpr.operands(expr)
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

  private def containsUserCall(expr: ColumnExpr): Boolean = expr match
    case _: ColumnExpr.UserCall => true
    case _ => false

  private def boolAt(ordinal: Int, cols: Vector[Option[ColumnLiteral]]): Option[Boolean] =
    scalarAt(ordinal, cols).collect { case ColumnLiteral.Bool(value) => value }

  private def scalarAt(ordinal: Int, cols: Vector[Option[ColumnLiteral]]): Option[ColumnLiteral] =
    cols.lift(ordinal).flatten.flatMap(scalar)

  private def scalar(value: ColumnLiteral): Option[ColumnLiteral] = value match
    case _: ColumnLiteral.Int32s | _: ColumnLiteral.Int64s | _: ColumnLiteral.Float64s |
        _: ColumnLiteral.Float32s | _: ColumnLiteral.Bools | _: ColumnLiteral.Utf8s |
        _: ColumnLiteral.Dates | _: ColumnLiteral.Timestamps | _: ColumnLiteral.Times |
        _: ColumnLiteral.Binaries | _: ColumnLiteral.Uuids | _: ColumnLiteral.Decimals =>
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
      case ColumnLiteral.Float32(number) => Float32Column.of(Array(number), valid, 1)
      case ColumnLiteral.Bool(flag) =>
        val byte: Byte = if flag then 1.toByte else 0.toByte
        BoolColumn.of(Array(byte), valid, 1)
      case ColumnLiteral.Decimal(precision, scale, number) =>
        DecimalColumn.of(precision, scale, Array(number), valid, 1)
      case ColumnLiteral.WideDecimal(precision, scale, number) =>
        Decimal128.build(precision, scale, 1)(_ => number)
      case ColumnLiteral.Utf8(text) =>
        require(text != null, "a string literal must not be null")
        DictUtf8Column.allValid(Array(text))
      case ColumnLiteral.Date(days) => DateColumn.of(Array(days), valid, 1)
      case ColumnLiteral.Timestamp(micros) => TimestampColumn.of(Array(micros), valid, 1)
      case ColumnLiteral.Time(micros) => TimeColumn.of(Array(micros), valid, 1)
      case ColumnLiteral.Binary(value) =>
        val bytes = value.toArray
        BinaryColumn.of(Array(0, bytes.length), bytes, valid, 1)
      case ColumnLiteral.Uuid(msb, lsb) => UuidColumn.of(Array(msb), Array(lsb), valid, 1)
      case ColumnLiteral.Int32s(_) | ColumnLiteral.Int64s(_) | ColumnLiteral.Float64s(_) |
          ColumnLiteral.Float32s(_) | ColumnLiteral.Bools(_) | ColumnLiteral.Utf8s(_) |
          ColumnLiteral.Dates(_) | ColumnLiteral.Timestamps(_) | ColumnLiteral.Times(_) |
          ColumnLiteral.Binaries(_) | ColumnLiteral.Uuids(_, _) |
          ColumnLiteral.Decimals(_, _, _) =>
        throw new IllegalArgumentException("a list is not a computed column")

  private def literalOf(cell: Cell): Option[ColumnLiteral] = cell match
    case Cell.Int32(value) => Some(ColumnLiteral.Int32(value))
    case Cell.Int64(value) => Some(ColumnLiteral.Int64(value))
    case Cell.Float64(value) => Some(ColumnLiteral.Float64(value))
    case Cell.Float32(value) => Some(ColumnLiteral.Float32(value))
    case Cell.Bool(value) => Some(ColumnLiteral.Bool(value))
    case Cell.Decimal(precision, scale, value) =>
      Some(ColumnLiteral.Decimal(precision, scale, value))
    case Cell.WideDecimal(precision, scale, value) =>
      Some(ColumnLiteral.WideDecimal(precision, scale, value))
    case Cell.Utf8(value) => Some(ColumnLiteral.Utf8(value))
    case Cell.Date(value) => Some(ColumnLiteral.Date(value))
    case Cell.Timestamp(value) => Some(ColumnLiteral.Timestamp(value))
    case Cell.Time(value) => Some(ColumnLiteral.Time(value))
    case Cell.Binary(value) => Some(ColumnLiteral.Binary(value))
    case Cell.Uuid(msb, lsb) => Some(ColumnLiteral.Uuid(msb, lsb))
    case _: Cell.Struct | _: Cell.List | _: Cell.Map => None
    case Cell.Null => None
