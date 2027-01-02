package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.arithmetic.{
  Addition,
  Division,
  IntegerDivision,
  Multiplication,
  Subtraction,
}
import net.sf.jsqlparser.schema.{Column, Table}

/**
 * A sum scaled by a fractional literal.
 *
 * `sum / literal` and `sum * literal` stay decimal. `literal * sum / sum` multiplies, then
 * divides, and stays decimal. `sum / sum` is not this shape. An integer literal stays out, so an
 * int sum divided by an int still names its node.
 */
private[sql] object SqlFormula:

  enum Formula:
    case Over(sum: Expression, divisor: Expression)
    case Times(sum: Expression, factor: Expression)
    case Share(numer: Expression, denom: Expression, factor: Expression)

  def matches(expr: Expression): Boolean = read(expr).isDefined

  def read(expr: Expression): Option[Formula] = SqlConvert.unwrap(expr) match
    case div: Division => over(div).orElse(share(div))
    case mul: Multiplication => times(mul)
    case _ => None

  def sums(formula: Formula): List[Expression] = formula match
    case Formula.Over(sum, _) => List(sum)
    case Formula.Times(sum, _) => List(sum)
    case Formula.Share(numer, denom, _) => List(numer, denom)

  /** The same column, the same number, or the same arithmetic tree. */
  def same(left: Expression, right: Expression): Boolean =
    (SqlConvert.unwrap(left), SqlConvert.unwrap(right)) match
      case (leftColumn: Column, rightColumn: Column) => sameColumn(leftColumn, rightColumn)
      case (leftBinary: BinaryExpression, rightBinary: BinaryExpression)
          if arithmetic(leftBinary) && leftBinary.getClass == rightBinary.getClass =>
        same(leftBinary.getLeftExpression, rightBinary.getLeftExpression) &&
        same(leftBinary.getRightExpression, rightBinary.getRightExpression)
      case (leftValue: LongValue, rightValue: LongValue) =>
        leftValue.getValue == rightValue.getValue
      case (leftValue: DoubleValue, rightValue: DoubleValue) =>
        java.lang.Double.compare(leftValue.getValue, rightValue.getValue) == 0
      case _ => false

  private def over(div: Division): Option[Formula] =
    sumArg(div.getLeftExpression).filter(_ => fraction(div.getRightExpression)).map { sum =>
      Formula.Over(sum, div.getRightExpression)
    }

  private def share(div: Division): Option[Formula] =
    sumArg(div.getRightExpression).flatMap { denom =>
      SqlConvert.unwrap(div.getLeftExpression) match
        case mul: Multiplication =>
          product(mul).map { (factor, numer) => Formula.Share(numer, denom, factor) }
        case _ => None
    }

  private def times(mul: Multiplication): Option[Formula] =
    product(mul).map { (factor, sum) => Formula.Times(sum, factor) }

  /** Fractional literal, then the sum's argument. Either side may hold the literal. */
  private def product(mul: Multiplication): Option[(Expression, Expression)] =
    pair(mul.getLeftExpression, mul.getRightExpression).orElse(
      pair(mul.getRightExpression, mul.getLeftExpression),
    )

  private def pair(
      factor: Expression,
      aggregate: Expression,
  ): Option[(Expression, Expression)] =
    sumArg(aggregate).filter(_ => fraction(factor)).map(arg => (factor, arg))

  private def sumArg(expr: Expression): Option[Expression] = SqlConvert.unwrap(expr) match
    case function: Function if sumFunction(function) =>
      SqlConvert.arguments(function) match
        case List(arg) => Some(arg)
        case _ => None
    case _ => None

  private def sumFunction(function: Function): Boolean =
    val name = function.getName
    name != null && name.equalsIgnoreCase("sum") && !function.isDistinct &&
    !function.isUnique

  /** Only `+`, `-`, `*`, and `/` compare structurally; other binary operators do not. */
  private def arithmetic(expr: BinaryExpression): Boolean = expr match
    case _: Addition | _: Subtraction | _: Multiplication | _: Division | _: IntegerDivision =>
      true
    case _ => false

  private def fraction(expr: Expression): Boolean = SqlConvert.unwrap(expr) match
    case _: DoubleValue => true
    case signed: SignedExpression =>
      (signed.getSign == '-' || signed.getSign == '+') &&
      signed.getExpression.isInstanceOf[DoubleValue]
    case _ => false

  private def sameColumn(left: Column, right: Column): Boolean =
    val leftName = SqlNames.column(left)
    val rightName = SqlNames.column(right)
    leftName != null && rightName != null && leftName.equalsIgnoreCase(rightName) &&
    sameQualifier(left.getTable, right.getTable)

  private def sameQualifier(left: Table, right: Table): Boolean =
    val leftName = Option(left).flatMap(t => Option(SqlNames.table(t))).filter(_.nonEmpty)
    val rightName = Option(right).flatMap(t => Option(SqlNames.table(t))).filter(_.nonEmpty)
    (leftName, rightName) match
      case (None, None) => true
      case (Some(l), Some(r)) => l.equalsIgnoreCase(r)
      case _ => false
