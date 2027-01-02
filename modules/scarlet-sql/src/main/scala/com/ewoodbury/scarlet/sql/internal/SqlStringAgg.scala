package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.statement.select.OrderByElement

import com.ewoodbury.scarlet.core.internal.ScarletFailure

/** Argument and order parsing for `string_agg` and `listagg`. */
private[sql] object SqlStringAgg:

  final case class Spec(
      value: Expression,
      separator: Option[String],
      orders: Vector[(Expression, Boolean, Boolean)],
  )

  def spec(function: Function): Spec =
    val lower = Option(function.getName).getOrElse("string_agg").toLowerCase(Locale.ROOT)
    val (value, separator) = SqlConvert.arguments(function) match
      case List(only) => (only, Some(","))
      case List(only, sep) => (only, separatorOf(sep, lower))
      case _ => SqlConvert.unsupported(function)
    val orders = Option(function.getOrderByElements).toVector
      .flatMap(_.asScala)
      .map { element =>
        val expr = Option(element.getExpression).getOrElse(SqlConvert.unsupported(function))
        val descending = !element.isAsc
        val nullsFirst = element.getNullOrdering == OrderByElement.NullOrdering.NULLS_FIRST
        (expr, descending, nullsFirst)
      }
    Spec(value, separator, orders)

  private def separatorOf(expr: Expression, lower: String): Option[String] =
    SqlConvert.unwrap(expr) match
      case value: StringValue => Some(value.getValue.replace("''", "'"))
      case _: NullValue => None
      case _ => throw ScarletFailure.unsupported(s"$lower separator is not supported")
