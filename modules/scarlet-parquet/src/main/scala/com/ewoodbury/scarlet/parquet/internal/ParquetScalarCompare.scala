package com.ewoodbury.scarlet.parquet.internal

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/** Scalar comparison and compiled row evaluation, moved from ParquetPredicateEval. */
private[parquet] object ParquetScalarCompare:

  private val False: Byte = ParquetPredicateEval.False
  private val True: Byte = ParquetPredicateEval.True
  private val Unknown: Byte = ParquetPredicateEval.Unknown

  /** Column-to-column compare over `Int` arrays: a null on either side never matches. */
  private def intPair(
      leftValues: Array[Int],
      leftPresent: Array[Boolean],
      rightValues: Array[Int],
      rightPresent: Array[Boolean],
      op: TableCompareOp,
  ): Int => Byte = row =>
    if !leftPresent(row) || !rightPresent(row) then False
    else orderedByte(op, Integer.compare(leftValues(row), rightValues(row)))

  /** Column-to-column compare over `Long` arrays: a null on either side never matches. */
  private def longPair(
      leftValues: Array[Long],
      leftPresent: Array[Boolean],
      rightValues: Array[Long],
      rightPresent: Array[Boolean],
      op: TableCompareOp,
  ): Int => Byte = row =>
    if !leftPresent(row) || !rightPresent(row) then False
    else orderedByte(op, java.lang.Long.compare(leftValues(row), rightValues(row)))

  private[parquet] def pairEval(
      compare: ScanColumnCompare,
      columns: Map[String, WideColumn],
  ): Int => Byte =
    (columns.get(compare.left), columns.get(compare.right)) match
      case (Some(left: WideInt32), Some(right: WideInt32)) =>
        intPair(left.values, left.present, right.values, right.present, compare.op)
      case (Some(left: WideInt64), Some(right: WideInt64)) =>
        longPair(left.values, left.present, right.values, right.present, compare.op)
      case (Some(left: WideInt32), Some(right: WideInt64)) =>
        row =>
          if !left.present(row) || !right.present(row) then False
          else
            orderedByte(
              compare.op,
              java.lang.Long.compare(left.values(row).toLong, right.values(row)),
            )
      case (Some(left: WideInt64), Some(right: WideInt32)) =>
        row =>
          if !left.present(row) || !right.present(row) then False
          else
            orderedByte(
              compare.op,
              java.lang.Long.compare(left.values(row), right.values(row).toLong),
            )
      case (Some(left: WideDate), Some(right: WideDate)) =>
        intPair(left.values, left.present, right.values, right.present, compare.op)
      case (Some(left: WideTimestamp), Some(right: WideTimestamp)) =>
        longPair(left.values, left.present, right.values, right.present, compare.op)
      case (Some(left: WideTime), Some(right: WideTime)) =>
        longPair(left.values, left.present, right.values, right.present, compare.op)
      case (Some(left: WideFloat64), Some(right: WideFloat64)) =>
        row =>
          if !left.present(row) || !right.present(row) then False
          else
            val value = left.values(row)
            val other = right.values(row)
            if java.lang.Double.isNaN(value) || java.lang.Double.isNaN(other) then Unknown
            else floatByte(compare.op, value, other)
      case (Some(left: WideFloat32), Some(right: WideFloat32)) =>
        row =>
          if !left.present(row) || !right.present(row) then False
          else
            val value = left.values(row).toDouble
            val other = right.values(row).toDouble
            if java.lang.Double.isNaN(value) || java.lang.Double.isNaN(other) then Unknown
            else floatByte(compare.op, value, other)
      case (Some(left: WideFloat64), Some(right: WideFloat32)) =>
        row =>
          if !left.present(row) || !right.present(row) then False
          else
            val value = left.values(row)
            val other = right.values(row).toDouble
            if java.lang.Double.isNaN(value) || java.lang.Double.isNaN(other) then Unknown
            else floatByte(compare.op, value, other)
      case (Some(left: WideFloat32), Some(right: WideFloat64)) =>
        row =>
          if !left.present(row) || !right.present(row) then False
          else
            val value = left.values(row).toDouble
            val other = right.values(row)
            if java.lang.Double.isNaN(value) || java.lang.Double.isNaN(other) then Unknown
            else floatByte(compare.op, value, other)
      case (Some(left: WideInt128), Some(right: WideInt128)) =>
        row =>
          if !left.present(row) || !right.present(row) then False
          else
            val leftScale = left.field.kind match
              case ColumnKind.Decimal(_, scale) => scale
              case _ => 0
            val rightScale = right.field.kind match
              case ColumnKind.Decimal(_, scale) => scale
              case _ => 0
            orderedByte(
              compare.op,
              Decimal38.compare(
                Decimal38.big(left.highs(row), left.lows(row)),
                leftScale,
                Decimal38.big(right.highs(row), right.lows(row)),
                rightScale,
              ),
            )
      case _ => _ => Unknown

  /** A compiled row evaluator over decoded columns; no boxed cell or Option per row. */
  private[parquet] trait RowEval:
    def eval(row: Int): Byte

  private object UnknownEval extends RowEval:
    def eval(row: Int): Byte = Unknown

  private def boolByte(flag: Boolean): Byte = if flag then True else False

  private def orderedByte(op: TableCompareOp, order: Int): Byte = op match
    case TableCompareOp.Gt => boolByte(order > 0)
    case TableCompareOp.Ge => boolByte(order >= 0)
    case TableCompareOp.Lt => boolByte(order < 0)
    case TableCompareOp.Le => boolByte(order <= 0)
    case TableCompareOp.Eq => boolByte(order == 0)
    case TableCompareOp.Ne => boolByte(order != 0)
    case TableCompareOp.Like | TableCompareOp.Unlike => Unknown

  private def textByte(op: TableCompareOp, value: String, constant: String): Byte =
    op match
      case TableCompareOp.Gt => boolByte(TextRule.compare(value, constant) > 0)
      case TableCompareOp.Ge => boolByte(TextRule.compare(value, constant) >= 0)
      case TableCompareOp.Lt => boolByte(TextRule.compare(value, constant) < 0)
      case TableCompareOp.Le => boolByte(TextRule.compare(value, constant) <= 0)
      case TableCompareOp.Eq => boolByte(value == constant)
      case TableCompareOp.Ne => boolByte(value != constant)
      case TableCompareOp.Like => boolByte(LikeMatch.matches(value, constant))
      case TableCompareOp.Unlike => boolByte(!LikeMatch.matches(value, constant))

  private def floatByte(op: TableCompareOp, value: Double, constant: Double): Byte =
    op match
      case TableCompareOp.Gt => boolByte(value > constant)
      case TableCompareOp.Ge => boolByte(value >= constant)
      case TableCompareOp.Lt => boolByte(value < constant)
      case TableCompareOp.Le => boolByte(value <= constant)
      case TableCompareOp.Eq => boolByte(value == constant)
      case TableCompareOp.Ne => boolByte(value != constant)
      case TableCompareOp.Like | TableCompareOp.Unlike => Unknown

  private def decimalCompareEval(
      values: Array[Long],
      present: Array[Boolean],
      valueScale: Int,
      literal: Cell,
      op: TableCompareOp,
      presentResult: (Array[Boolean], Int, Byte) => Byte,
  ): RowEval =
    val lit = Decimal38
      .decimalOf(literal)
      .getOrElse(
        throw new IllegalArgumentException(s"$literal is not a decimal"),
      )
    new RowEval:
      def eval(row: Int): Byte =
        val value = Decimal38.big(values(row) >> 63, values(row))
        presentResult(
          present,
          row,
          orderedByte(op, Decimal38.compare(value, valueScale, lit.unscaledValue, lit.scale)),
        )

  private def wideDecimalCompareEval(
      found: WideInt128,
      valueScale: Int,
      literal: Cell,
      op: TableCompareOp,
      presentResult: (Array[Boolean], Int, Byte) => Byte,
  ): RowEval =
    val lit = Decimal38
      .decimalOf(literal)
      .getOrElse(
        throw new IllegalArgumentException(s"$literal is not a decimal"),
      )
    new RowEval:
      def eval(row: Int): Byte =
        val value = Decimal38.big(found.highs(row), found.lows(row))
        presentResult(
          found.present,
          row,
          orderedByte(op, Decimal38.compare(value, valueScale, lit.unscaledValue, lit.scale)),
        )

  def compiled(predicate: TablePredicate, columns: Map[String, WideColumn]): RowEval =
    predicate match
      case TablePredicate.Compare(column, op, literal) =>
        columns.get(column).map(compareEval(_, op, literal)).getOrElse(UnknownEval)
      case TablePredicate.IsNull(column) =>
        columns.get(column) match
          case Some(found) =>
            new RowEval:
              def eval(row: Int): Byte =
                if found.isPresent(row) then False else True
          case None => UnknownEval
      case TablePredicate.IsNotNull(column) =>
        columns.get(column) match
          case Some(found) =>
            new RowEval:
              def eval(row: Int): Byte =
                if found.isPresent(row) then True else False
          case None => UnknownEval
      case TablePredicate.And(left, right) =>
        val leftEval = compiled(left, columns)
        val rightEval = compiled(right, columns)
        new RowEval:
          def eval(row: Int): Byte =
            val first = leftEval.eval(row)
            val second = rightEval.eval(row)
            if first == False || second == False then False
            else if first == True && second == True then True
            else Unknown
      case TablePredicate.Or(left, right) =>
        val leftEval = compiled(left, columns)
        val rightEval = compiled(right, columns)
        new RowEval:
          def eval(row: Int): Byte =
            val first = leftEval.eval(row)
            val second = rightEval.eval(row)
            if first == True || second == True then True
            else if first == False && second == False then False
            else Unknown
      case TablePredicate.Not(input) =>
        val inner = compiled(input, columns)
        new RowEval:
          def eval(row: Int): Byte =
            inner.eval(row) match
              case False => True
              case True => False
              case _ => Unknown

  private def compareEval(
      column: WideColumn,
      op: TableCompareOp,
      literal: Cell,
  ): RowEval =
    val kind = column.field.kind
    val absence = kind != ColumnKind.Bool && op == TableCompareOp.Ne &&
      literal == Cell.Bool(false)
    val nullResult: Byte = if absence then True else False
    def presentResult(present: Array[Boolean], row: Int, value: Byte): Byte =
      if !present(row) then nullResult
      else if absence then False
      else value
    (kind, column, literal) match
      case (ColumnKind.Int32, found: WideInt32, Cell.Int32(constant)) =>
        val values = found.values
        val present = found.present
        new RowEval:
          def eval(row: Int): Byte =
            presentResult(present, row, orderedByte(op, Integer.compare(values(row), constant)))
      case (ColumnKind.Int64, found: WideInt64, Cell.Int64(constant)) =>
        val values = found.values
        val present = found.present
        new RowEval:
          def eval(row: Int): Byte =
            presentResult(
              present,
              row,
              orderedByte(op, java.lang.Long.compare(values(row), constant)),
            )
      case (ColumnKind.Float64, found: WideFloat64, Cell.Float64(constant)) =>
        new RowEval:
          def eval(row: Int): Byte =
            presentResult(
              found.present,
              row,
              if java.lang.Double.isNaN(found.values(row)) || java.lang.Double.isNaN(constant)
              then Unknown
              else floatByte(op, found.values(row), constant),
            )
      case (ColumnKind.Float32, found: WideFloat32, Cell.Float32(constant)) =>
        new RowEval:
          def eval(row: Int): Byte =
            presentResult(
              found.present,
              row,
              if java.lang.Float.isNaN(found.values(row)) || java.lang.Float.isNaN(constant)
              then Unknown
              else floatByte(op, found.values(row).toDouble, constant.toDouble),
            )
      case (ColumnKind.Bool, found: WideBool, Cell.Bool(constant)) =>
        val values = found.values
        val present = found.present
        new RowEval:
          def eval(row: Int): Byte =
            presentResult(
              present,
              row,
              op match
                case TableCompareOp.Eq => boolByte(values(row) == constant)
                case TableCompareOp.Ne => boolByte(values(row) != constant)
                case _ => Unknown,
            )
      case (ColumnKind.Utf8, found: WideUtf8, Cell.Utf8(constant)) =>
        val values = found.values
        val present = found.present
        new RowEval:
          def eval(row: Int): Byte =
            presentResult(present, row, textByte(op, values(row), constant))
      case (
            ColumnKind.Decimal(_, valueScale),
            found: WideInt64,
            literal @ (Cell.Decimal(_, _, _) | Cell.WideDecimal(_, _, _)),
          ) =>
        decimalCompareEval(found.values, found.present, valueScale, literal, op, presentResult)
      case (
            ColumnKind.Decimal(_, valueScale),
            found: WideInt128,
            literal @ (Cell.Decimal(_, _, _) | Cell.WideDecimal(_, _, _)),
          ) =>
        wideDecimalCompareEval(found, valueScale, literal, op, presentResult)
      case (ColumnKind.Date, found: WideDate, Cell.Date(constant)) =>
        val values = found.values
        val present = found.present
        new RowEval:
          def eval(row: Int): Byte =
            presentResult(present, row, orderedByte(op, Integer.compare(values(row), constant)))
      case (ColumnKind.Timestamp, found: WideTimestamp, Cell.Timestamp(constant)) =>
        val values = found.values
        val present = found.present
        new RowEval:
          def eval(row: Int): Byte =
            presentResult(
              present,
              row,
              orderedByte(op, java.lang.Long.compare(values(row), constant)),
            )
      case (ColumnKind.Time, found: WideTime, Cell.Time(constant)) =>
        val values = found.values
        val present = found.present
        new RowEval:
          def eval(row: Int): Byte =
            presentResult(
              present,
              row,
              orderedByte(op, java.lang.Long.compare(values(row), constant)),
            )
      case (ColumnKind.Binary, found: WideBinary, Cell.Binary(constant)) =>
        val values = found.values
        val present = found.present
        new RowEval:
          def eval(row: Int): Byte =
            presentResult(
              present,
              row,
              op match
                case TableCompareOp.Eq => boolByte(values(row) == constant)
                case TableCompareOp.Ne => boolByte(values(row) != constant)
                case _ => Unknown,
            )
      case (ColumnKind.Uuid, found: WideUuid, Cell.Uuid(constantMsb, constantLsb)) =>
        val msbs = found.msbs
        val lssbs = found.lssbs
        val present = found.present
        new RowEval:
          def eval(row: Int): Byte =
            presentResult(
              present,
              row,
              op match
                case TableCompareOp.Eq =>
                  boolByte(msbs(row) == constantMsb && lssbs(row) == constantLsb)
                case TableCompareOp.Ne =>
                  boolByte(msbs(row) != constantMsb || lssbs(row) != constantLsb)
                case _ => Unknown,
            )
      case _ => UnknownEval

  private[parquet] def compare(
      column: WideColumn,
      op: TableCompareOp,
      literal: Cell,
      row: Int,
  ): Option[Boolean] =
    val kind = column.field.kind
    val absence = kind != ColumnKind.Bool && op == TableCompareOp.Ne && literal == Cell.Bool(false)
    if !column.isPresent(row) then Some(absence)
    else if absence then Some(false)
    else
      (kind, column, literal) match
        case (ColumnKind.Int32, found: WideInt32, Cell.Int32(constant)) =>
          signed(op, java.lang.Integer.compare(found.values(row), constant))
        case (ColumnKind.Int64, found: WideInt64, Cell.Int64(constant)) =>
          signed(op, java.lang.Long.compare(found.values(row), constant))
        case (ColumnKind.Float64, found: WideFloat64, Cell.Float64(constant)) =>
          val value = found.values(row)
          if java.lang.Double.isNaN(value) || java.lang.Double.isNaN(constant) then None
          else floatCompare(op, value, constant)
        case (ColumnKind.Float32, found: WideFloat32, Cell.Float32(constant)) =>
          val value = found.values(row)
          if java.lang.Float.isNaN(value) || java.lang.Float.isNaN(constant) then None
          else floatCompare(op, value.toDouble, constant.toDouble)
        case (ColumnKind.Bool, found: WideBool, Cell.Bool(constant)) =>
          val value = found.values(row)
          op match
            case TableCompareOp.Eq => Some(value == constant)
            case TableCompareOp.Ne => Some(value != constant)
            case _ => None
        case (ColumnKind.Utf8, found: WideUtf8, Cell.Utf8(constant)) =>
          textCompare(op, found.values(row), constant)
        case (
              ColumnKind.Decimal(_, valueScale),
              found: WideInt64,
              literal @ (Cell.Decimal(_, _, _) | Cell.WideDecimal(_, _, _)),
            ) =>
          Decimal38.decimalOf(literal).flatMap { value =>
            val order = Decimal38.compare(
              java.math.BigInteger.valueOf(found.values(row)),
              valueScale,
              value.unscaledValue,
              value.scale,
            )
            signed(op, order)
          }
        case (
              ColumnKind.Decimal(_, valueScale),
              found: WideInt128,
              literal @ (Cell.Decimal(_, _, _) | Cell.WideDecimal(_, _, _)),
            ) =>
          Decimal38.decimalOf(literal).flatMap { value =>
            val order = Decimal38.compare(
              Decimal38.big(found.highs(row), found.lows(row)),
              valueScale,
              value.unscaledValue,
              value.scale,
            )
            signed(op, order)
          }
        case (ColumnKind.Date, found: WideDate, Cell.Date(constant)) =>
          signed(op, java.lang.Integer.compare(found.values(row), constant))
        case (ColumnKind.Timestamp, found: WideTimestamp, Cell.Timestamp(constant)) =>
          signed(op, java.lang.Long.compare(found.values(row), constant))
        case (ColumnKind.Time, found: WideTime, Cell.Time(constant)) =>
          signed(op, java.lang.Long.compare(found.values(row), constant))
        case (ColumnKind.Binary, found: WideBinary, Cell.Binary(constant)) =>
          val value = found.values(row)
          op match
            case TableCompareOp.Eq => Some(value == constant)
            case TableCompareOp.Ne => Some(value != constant)
            case _ => None
        case (
              ColumnKind.Uuid,
              found: WideUuid,
              Cell.Uuid(constantMsb, constantLsb),
            ) =>
          val msb = found.msbs(row)
          val lsb = found.lssbs(row)
          op match
            case TableCompareOp.Eq => Some(msb == constantMsb && lsb == constantLsb)
            case TableCompareOp.Ne => Some(msb != constantMsb || lsb != constantLsb)
            case _ => None
        case _ => None

  private def signed(op: TableCompareOp, order: Int): Option[Boolean] = op match
    case TableCompareOp.Gt => Some(order > 0)
    case TableCompareOp.Ge => Some(order >= 0)
    case TableCompareOp.Lt => Some(order < 0)
    case TableCompareOp.Le => Some(order <= 0)
    case TableCompareOp.Eq => Some(order == 0)
    case TableCompareOp.Ne => Some(order != 0)
    case TableCompareOp.Like | TableCompareOp.Unlike => None

  private def floatCompare(
      op: TableCompareOp,
      value: Double,
      constant: Double,
  ): Option[Boolean] = op match
    case TableCompareOp.Gt => Some(value > constant)
    case TableCompareOp.Ge => Some(value >= constant)
    case TableCompareOp.Lt => Some(value < constant)
    case TableCompareOp.Le => Some(value <= constant)
    case TableCompareOp.Eq => Some(value == constant)
    case TableCompareOp.Ne => Some(value != constant)
    case TableCompareOp.Like | TableCompareOp.Unlike => None

  private[parquet] def textCompare(
      op: TableCompareOp,
      value: String,
      constant: String,
  ): Option[Boolean] = op match
    case TableCompareOp.Gt => Some(TextRule.compare(value, constant) > 0)
    case TableCompareOp.Ge => Some(TextRule.compare(value, constant) >= 0)
    case TableCompareOp.Lt => Some(TextRule.compare(value, constant) < 0)
    case TableCompareOp.Le => Some(TextRule.compare(value, constant) <= 0)
    case TableCompareOp.Eq => Some(value == constant)
    case TableCompareOp.Ne => Some(value != constant)
    case TableCompareOp.Like => Some(LikeMatch.matches(value, constant))
    case TableCompareOp.Unlike => Some(!LikeMatch.matches(value, constant))
