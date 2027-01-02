package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.arithmetic.*

import com.ewoodbury.scarlet.core.internal.ScarletFailure

/** Parsing for `median`, `quantile_cont`, `quantile_disc`, and ordered-set percentiles. */
private[sql] object SqlQuantile:

  private val names: Set[String] =
    Set("median", "quantile_cont", "quantile_disc", "percentile_cont", "percentile_disc")

  final case class Call(
      name: String,
      value: Expression,
      probability: Double,
      discrete: Boolean,
      descending: Boolean,
  )

  def nameOf(expr: Expression): Option[String] =
    SqlConvert.unwrap(expr) match
      case function: Function =>
        Option(function.getName)
          .map(_.toLowerCase(Locale.ROOT))
          .filter(names.contains)
      case analytic: AnalyticExpression if analytic.getType == AnalyticType.WITHIN_GROUP =>
        Option(analytic.getName)
          .map(_.toLowerCase(Locale.ROOT))
          .filter(names.contains)
      case _ => None

  def of(expr: Expression): Option[Call] =
    nameOf(expr).map { name =>
      SqlConvert.unwrap(expr) match
        case function: Function => functionCall(function, name)
        case analytic: AnalyticExpression => withinGroup(analytic, name)
        case _ => throw SqlConvert.unsupported(expr)
    }

  private def functionCall(function: Function, name: String): Call =
    val args = SqlConvert.arguments(function)
    name match
      case "median" =>
        args match
          case List(expr) => Call(name, expr, 0.5, discrete = false, descending = false)
          case _ => throw SqlConvert.unsupported(function)
      case "quantile_cont" | "quantile_disc" =>
        args match
          case List(expr, p) =>
            val probability = parseProbability(p, name, -1.0, 1.0, allowNegative = true)
            Call(name, expr, probability, discrete = name == "quantile_disc", descending = false)
          case _ => throw SqlConvert.unsupported(function)
      case _ => throw SqlConvert.unsupported(function)

  private def withinGroup(analytic: AnalyticExpression, name: String): Call =
    if name != "percentile_cont" && name != "percentile_disc" then
      throw SqlConvert.unsupported(analytic)
    val order = Option(analytic.getOrderByElements).toList.flatMap(_.asScala)
    if order.size != 1 then throw SqlConvert.unsupported(analytic)
    val element = order.headOption.getOrElse(throw SqlConvert.unsupported(analytic))
    val value = Option(element.getExpression).getOrElse(throw SqlConvert.unsupported(analytic))
    val p = Option(analytic.getExpression).getOrElse(throw SqlConvert.unsupported(analytic))
    val probability = parseProbability(p, name, 0.0, 1.0, allowNegative = false)
    Call(
      name,
      value,
      probability,
      discrete = name == "percentile_disc",
      descending = !element.isAsc,
    )

  private def parseProbability(
      expr: Expression,
      name: String,
      low: Double,
      high: Double,
      allowNegative: Boolean,
  ): Double =
    val value = number(expr, name)
    if value.isNaN || value < low || value > high then
      throw ScarletFailure.unsupported(s"$name parameter must be in [$low, $high]")
    if allowNegative && value < 0.0 then value + 1.0 else value

  private def number(expr: Expression, name: String): Double =
    SqlConvert.unwrap(expr) match
      case value: DoubleValue => new java.math.BigDecimal(value.toString).doubleValue()
      case value: LongValue => value.getValue.toDouble
      case signed: SignedExpression =>
        val inner = number(signed.getExpression, name)
        signed.getSign match
          case '-' => -inner
          case '+' => inner
          case _ => throw ScarletFailure.unsupported(s"$name parameter must be a constant number")
      case cast: CastExpression => number(cast.getLeftExpression, name)
      case add: Addition => operate(add.getLeftExpression, add.getRightExpression, name, _ + _)
      case sub: Subtraction =>
        operate(sub.getLeftExpression, sub.getRightExpression, name, _ - _)
      case mul: Multiplication =>
        operate(mul.getLeftExpression, mul.getRightExpression, name, _ * _)
      case div: Division =>
        operate(div.getLeftExpression, div.getRightExpression, name, _ / _)
      case _: NullValue =>
        throw ScarletFailure.unsupported(s"$name parameter must not be null")
      case _ => throw ScarletFailure.unsupported(s"$name parameter must be a constant number")

  private def operate(
      left: Expression,
      right: Expression,
      name: String,
      op: (Double, Double) => Double,
  ): Double = op(number(left, name), number(right, name))
