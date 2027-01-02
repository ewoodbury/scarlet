package com.ewoodbury.scarlet.sql.internal

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.*

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * List literals `[a, b]`, `ARRAY[a, b]`, and `list_value(...)` / `list_pack(...)`.
 *
 * The elements share one type. A null takes its sibling's type; nested lists unify recursively;
 * int and long widen to long; a float beside a number widens to float and a double to double; a
 * decimal beside an int widens its precision to hold an int at the decimal's scale, and two
 * decimals take the wider scale and whole part. Mixed families that DuckDB rejects refuse.
 *
 * A list whose elements are all constants binds to one constant list column, repeated for every
 * row. A list with a column or computed element binds the elements to ordinals and builds one
 * fixed-arity list per row from batches, without per-row objects.
 */
private[sql] object SqlList:

  private sealed trait Shape
  private case object UnknownShape extends Shape
  private final case class KnownShape(kind: ColumnKind) extends Shape
  private final case class ListShape(element: Shape) extends Shape

  private sealed trait Element
  private final case class Constant(cell: Cell, shape: Shape) extends Element
  private final case class Variable(ordinal: Int, shape: Shape) extends Element

  def mentioned(function: Function): Boolean =
    function.getName != null && {
      val name = function.getName.toLowerCase(java.util.Locale.ROOT)
      name == "list_value" || name == "list_pack"
    }

  def bindFunction(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.scalarFunction(function)
    if !mentioned(function) then SqlConvert.unsupported(function)
    val args = SqlConvert.arguments(function)
    bindElements(args, frame)

  def bindLiteral(array: ArrayConstructor, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if array.getDataType != null then SqlConvert.unsupported(array)
    bindElements(arrayItems(array), frame)

  private def arrayItems(array: ArrayConstructor): List[Expression] =
    Option(array.getExpressions) match
      case Some(list) => list.asScala.toList.map(value => value: Expression)
      case None => Nil

  private def bindElements(
      expressions: List[Expression],
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    val (afterArgs, elements) =
      expressions.foldLeft((frame, Vector.empty[Element])) { case ((current, acc), expr) =>
        constant(expr) match
          case Some((cell, shape)) => (current, acc :+ Constant(cell, shape))
          case None =>
            val (next, ordinal) = SqlExpr.side(expr, current)
            val shape = shapeOfKind(SqlConvert.kindAt(next, ordinal))
            (next, acc :+ Variable(ordinal, shape))
      }
    val unified = unifyAll(elements.map {
      case Constant(_, shape) => shape
      case Variable(_, shape) => shape
    }).getOrElse {
      throw ScarletFailure.unsupported("list elements must share one type")
    }
    val elementKind = kindOfShape(unified)
    val listKind: ColumnKind.List = ColumnKind.List(elementKind)
    if elements.forall(_.isInstanceOf[Constant]) then
      val values = elements.collect { case Constant(cell, _) =>
        convertCell(cell, unified)
      }
      afterArgs.bind(ColumnExpr.ListLit(listKind, values))
    else
      val (done, ordinals) =
        elements.foldLeft((afterArgs, Vector.empty[Int])) { case ((current, acc), element) =>
          val (next, ordinal) = element match
            case Constant(cell, _) =>
              bindConstant(convertCell(cell, unified), unified, current)
            case Variable(ordinal, _) =>
              castOrdinal(current, ordinal, elementKind)
          (next, acc :+ ordinal)
        }
      done.bind(ColumnExpr.ListBuild(listKind, ordinals))

  private def castOrdinal(
      frame: SqlConvert.Frame,
      ordinal: Int,
      target: ColumnKind,
  ): (SqlConvert.Frame, Int) =
    val from = SqlConvert.kindAt(frame, ordinal)
    if from == target then (frame, ordinal)
    else
      (from, target) match
        case (short: ColumnKind.Decimal, to: ColumnKind.Decimal) =>
          SqlDecimal.resize(frame, ordinal, short, to)
        case _ => frame.bind(ColumnExpr.Cast(ordinal, target))

  private def bindConstant(
      cell: Cell,
      shape: Shape,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    val kind = kindOfShape(shape)
    cell match
      case Cell.Null => SqlParams.nullColumn(kind, frame)
      case Cell.List(values) =>
        shape match
          case ListShape(_) =>
            val listKind = kindOfShape(shape) match
              case list: ColumnKind.List => list
              case other => throw ScarletFailure.unsupported(s"$other is not a list")
            frame.bind(ColumnExpr.ListLit(listKind, values))
          case _ => throw ScarletFailure.unsupported(s"$kind is not a list")
      case other =>
        val literal = literalOfCell(other).getOrElse {
          throw ScarletFailure.unsupported(s"a list element of $kind is not supported")
        }
        frame.bind(ColumnExpr.Lit(literal))

  private def constant(expr: Expression): Option[(Cell, Shape)] =
    SqlConvert.unwrap(expr) match
      case _: NullValue => Some((Cell.Null, UnknownShape))
      case value: LongValue =>
        val literal = SqlExpr.intLiteral(value.getValue)
        Some((cellOfLiteral(literal), shapeOfKind(literal.kind)))
      case value: BooleanValue =>
        Some((Cell.Bool(value.getValue), KnownShape(ColumnKind.Bool)))
      case value: StringValue =>
        Option(value.getValue).map(text =>
          (Cell.Utf8(text.replace("''", "'")), KnownShape(ColumnKind.Utf8)),
        )
      case value: DoubleValue =>
        val literal = DecimalLiteral.parse(value.toString)
        Some((cellOfLiteral(literal), shapeOfKind(literal.kind)))
      case signed: SignedExpression if signed.getSign == '-' || signed.getSign == '+' =>
        val negative = signed.getSign == '-'
        signed.getExpression match
          case inner: LongValue =>
            val number =
              if negative then
                try Math.negateExact(inner.getValue)
                catch case _: ArithmeticException => return None
              else inner.getValue
            val literal = SqlExpr.intLiteral(number)
            Some((cellOfLiteral(literal), shapeOfKind(literal.kind)))
          case inner: DoubleValue =>
            val parsed = DecimalLiteral.parse(inner.toString)
            val literal = if negative then DecimalLiteral.negate(parsed) else parsed
            Some((cellOfLiteral(literal), shapeOfKind(literal.kind)))
          case _ => None
      case array: ArrayConstructor => constantList(arrayItems(array))
      case function: Function if mentioned(function) =>
        constantList(SqlConvert.arguments(function))
      case _ => None

  private def constantList(expressions: List[Expression]): Option[(Cell, Shape)] =
    val parts = expressions.map(constant)
    if parts.exists(_.isEmpty) then None
    else
      val found = parts.flatten
      val shapes = found.map(_._2).toVector
      unifyAll(shapes).map { unified =>
        val cells = found.map((cell, _) => convertCell(cell, unified)).toVector
        (Cell.List(cells), ListShape(unified))
      }

  private def cellOfLiteral(literal: ColumnLiteral): Cell =
    LiteralFold
      .cellOf(literal)
      .getOrElse(
        throw ScarletFailure.unsupported("this literal is not supported in a list"),
      )

  private def literalOfCell(cell: Cell): Option[ColumnLiteral] = cell match
    case Cell.Int32(value) => Some(ColumnLiteral.Int32(value))
    case Cell.Int64(value) => Some(ColumnLiteral.Int64(value))
    case Cell.Float32(value) => Some(ColumnLiteral.Float32(value))
    case Cell.Float64(value) => Some(ColumnLiteral.Float64(value))
    case Cell.Bool(value) => Some(ColumnLiteral.Bool(value))
    case Cell.Utf8(value) => Some(ColumnLiteral.Utf8(value))
    case Cell.Date(value) => Some(ColumnLiteral.Date(value))
    case Cell.Timestamp(value) => Some(ColumnLiteral.Timestamp(value))
    case Cell.Time(value) => Some(ColumnLiteral.Time(value))
    case Cell.Decimal(precision, scale, value) =>
      Some(ColumnLiteral.Decimal(precision, scale, value))
    case Cell.WideDecimal(precision, scale, value) =>
      Some(ColumnLiteral.WideDecimal(precision, scale, value))
    case Cell.Binary(value) => Some(ColumnLiteral.Binary(value))
    case Cell.Uuid(msb, lsb) => Some(ColumnLiteral.Uuid(msb, lsb))
    case _ => None

  private def shapeOfKind(kind: ColumnKind): Shape = kind match
    case ColumnKind.List(element) => ListShape(shapeOfKind(element))
    case other => KnownShape(other)

  private def kindOfShape(shape: Shape): ColumnKind = shape match
    case UnknownShape => ColumnKind.Int32
    case KnownShape(kind) => kind
    case ListShape(element) => ColumnKind.List(kindOfShape(element))

  private def unifyAll(shapes: Vector[Shape]): Option[Shape] =
    shapes.foldLeft[Option[Shape]](Some(UnknownShape)) { (acc, shape) =>
      acc.flatMap(unify(_, shape))
    }

  private def unify(left: Shape, right: Shape): Option[Shape] = (left, right) match
    case (UnknownShape, other) => Some(other)
    case (other, UnknownShape) => Some(other)
    case (ListShape(a), ListShape(b)) => unify(a, b).map(ListShape.apply)
    case (KnownShape(a), KnownShape(b)) => unifyKnown(a, b).map(KnownShape.apply)
    case _ => None

  private def unifyKnown(left: ColumnKind, right: ColumnKind): Option[ColumnKind] =
    if left == right then Some(left)
    else
      (left, right) match
        case (ColumnKind.Int32, ColumnKind.Int64) | (ColumnKind.Int64, ColumnKind.Int32) =>
          Some(ColumnKind.Int64)
        case (ColumnKind.Float64, other) if numeric(other) => Some(ColumnKind.Float64)
        case (other, ColumnKind.Float64) if numeric(other) => Some(ColumnKind.Float64)
        case (ColumnKind.Float32, other) if numeric(other) => Some(ColumnKind.Float32)
        case (other, ColumnKind.Float32) if numeric(other) => Some(ColumnKind.Float32)
        case (a, b) if decimalPart(a).isDefined && decimalPart(b).isDefined =>
          unifyDecimal(decimalPart(a).get, decimalPart(b).get)
        case _ => None

  private def numeric(kind: ColumnKind): Boolean = decimalPart(kind).isDefined ||
    (kind match
      case ColumnKind.Float32 | ColumnKind.Float64 => true
      case _ => false)

  private def decimalPart(kind: ColumnKind): Option[(Int, Int)] = kind match
    case ColumnKind.Int32 => Some((DecimalRules.Int32Precision, 0))
    case ColumnKind.Int64 => Some((DecimalRules.MaxPrecision + 1, 0))
    case ColumnKind.Decimal(precision, scale) => Some((precision, scale))
    case _ => None

  private def unifyDecimal(left: (Int, Int), right: (Int, Int)): Option[ColumnKind] =
    val (leftPrecision, leftScale) = left
    val (rightPrecision, rightScale) = right
    val scale = math.max(leftScale, rightScale)
    val whole = math.max(leftPrecision - leftScale, rightPrecision - rightScale)
    val raw = whole + scale
    if raw > Decimal38.MaxPrecision || scale > Decimal38.MaxPrecision then None
    else
      val precision = math.min(DecimalRules.MaxPrecision, raw)
      if precision < scale then None else Some(ColumnKind.Decimal(precision, scale))

  private def convertCell(cell: Cell, shape: Shape): Cell = shape match
    case UnknownShape => cell
    case ListShape(element) =>
      cell match
        case Cell.Null => Cell.Null
        case Cell.List(values) => Cell.List(values.map(convertCell(_, element)))
        case _ => throw ScarletFailure.unsupported("list elements must share one type")
    case KnownShape(kind) =>
      if cell == Cell.Null then Cell.Null
      else
        val from = kindOfCell(cell).getOrElse(
          throw ScarletFailure.unsupported("this list element is not supported"),
        )
        if from == kind then cell
        else convertKnown(cell, from, kind)

  private def kindOfCell(cell: Cell): Option[ColumnKind] = cell match
    case Cell.Int32(_) => Some(ColumnKind.Int32)
    case Cell.Int64(_) => Some(ColumnKind.Int64)
    case Cell.Float32(_) => Some(ColumnKind.Float32)
    case Cell.Float64(_) => Some(ColumnKind.Float64)
    case Cell.Bool(_) => Some(ColumnKind.Bool)
    case Cell.Utf8(_) => Some(ColumnKind.Utf8)
    case Cell.Decimal(precision, scale, _) => Some(ColumnKind.Decimal(precision, scale))
    case Cell.WideDecimal(precision, scale, _) => Some(ColumnKind.Decimal(precision, scale))
    case Cell.Date(_) => Some(ColumnKind.Date)
    case Cell.Timestamp(_) => Some(ColumnKind.Timestamp)
    case Cell.Time(_) => Some(ColumnKind.Time)
    case Cell.Binary(_) => Some(ColumnKind.Binary)
    case Cell.Uuid(_, _) => Some(ColumnKind.Uuid)
    case _ => None

  private def convertKnown(cell: Cell, from: ColumnKind, to: ColumnKind): Cell =
    (cell, to) match
      case (Cell.Int32(value), ColumnKind.Int64) => Cell.Int64(value.toLong)
      case (Cell.Int32(value), ColumnKind.Float32) => Cell.Float32(value.toFloat)
      case (Cell.Int32(value), ColumnKind.Float64) => Cell.Float64(value.toDouble)
      case (Cell.Int32(value), ColumnKind.Decimal(p, s)) =>
        Cell.Decimal(p, s, DecimalRules.fromLong(value.toLong, p, s))
      case (Cell.Int64(value), ColumnKind.Float32) => Cell.Float32(value.toFloat)
      case (Cell.Int64(value), ColumnKind.Float64) => Cell.Float64(value.toDouble)
      case (Cell.Int64(value), ColumnKind.Decimal(p, s)) =>
        Cell.Decimal(p, s, DecimalRules.fromLong(value, p, s))
      case (Cell.Float32(value), ColumnKind.Float64) => Cell.Float64(value.toDouble)
      case (Cell.Float64(value), ColumnKind.Float32) => Cell.Float32(value.toFloat)
      case (Cell.Decimal(_, scale, value), ColumnKind.Float32) =>
        Cell.Float32(DecimalRules.toDouble(value, scale).toFloat)
      case (Cell.Decimal(_, scale, value), ColumnKind.Float64) =>
        Cell.Float64(DecimalRules.toDouble(value, scale))
      case (Cell.Decimal(_, scale, value), ColumnKind.Decimal(p, s)) =>
        decimalAt(value, scale, p, s)
      case (Cell.WideDecimal(_, scale, value), ColumnKind.Float64) =>
        Cell.Float64(new java.math.BigDecimal(value, scale).doubleValue)
      case (Cell.WideDecimal(_, scale, value), ColumnKind.Decimal(p, s)) =>
        val exact =
          new java.math.BigDecimal(value, scale).setScale(s, java.math.RoundingMode.HALF_UP)
        try Cell.Decimal(p, s, exact.unscaledValue.longValueExact())
        catch case _: ArithmeticException => throw ScarletFailure.user(s"$value does not fit $to")
      case _ =>
        throw ScarletFailure.unsupported(s"cannot use a $from list element as $to")

  private def decimalAt(value: Long, scale: Int, precision: Int, targetScale: Int): Cell =
    val exact = new java.math.BigDecimal(java.math.BigInteger.valueOf(value), scale)
    val scaled = exact.setScale(targetScale, java.math.RoundingMode.HALF_UP)
    val unscaled = scaled.unscaledValue.longValueExact()
    if DecimalRules.fits(unscaled, precision) then Cell.Decimal(precision, targetScale, unscaled)
    else throw ScarletFailure.user(s"$exact does not fit decimal($precision, $targetScale)")
