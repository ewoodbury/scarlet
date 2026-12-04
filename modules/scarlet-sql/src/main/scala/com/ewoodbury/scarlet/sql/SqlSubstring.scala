package com.ewoodbury.scarlet.sql

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.relational.NamedExpressionList
import net.sf.jsqlparser.parser.CCJSqlParserUtil
import net.sf.jsqlparser.statement.Statement

import com.ewoodbury.scarlet.core.*

/**
 * `substring` and `substr` of a UTF-8 column.
 *
 * The FROM / FOR form, the comma form, and a missing length (FROM without FOR, or one start
 * argument) share [[ColumnExpr.Substr]]. Start is a 1-based literal at least 1. Length, when
 * present, is a non-negative literal. Both count UTF-16 code units. A missing length returns the
 * rest of the string. A start below 1, a negative length, a non-literal bound, or `substring(s FOR
 * n)` without FROM still names that node.
 */
private[sql] object SqlSubstring:

  def mentioned(function: Function): Boolean =
    val name = function.getName
    name != null && (named(name, "substring") || named(name, "substr"))

  def expressions(function: Function): List[Expression] =
    val named = function.getNamedParameters
    if named == null then SqlConvert.arguments(function) else expressionsOf(named)

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if function.isDistinct || function.isUnique || !mentioned(function) then
      SqlConvert.unsupported(function)
    val named = function.getNamedParameters
    if named == null then bindArgs(function, frame) else bindNamed(function, named, frame)

  def parse(statement: String): Statement =
    try CCJSqlParserUtil.parse(statement)
    catch
      case failed: net.sf.jsqlparser.JSQLParserException =>
        if fromMissing(statement) then
          throw new IllegalArgumentException("Function is not supported", failed)
        else throw new IllegalArgumentException(failed.getMessage, failed)

  private def bindNamed(
      function: Function,
      named: NamedExpressionList[?],
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    val names = named.getNames
    val args = expressionsOf(named)
    if names == null || args.isEmpty || names.size != args.size then
      SqlConvert.unsupported(function)
    val fromName = names.get(1)
    if fromName == null || !fromName.equalsIgnoreCase("from") then SqlConvert.unsupported(function)
    args match
      case List(source, startExpr) =>
        place(function, source, bound(startExpr, lower = 1L), Int.MaxValue, frame)
      case List(source, startExpr, lengthExpr) =>
        val forName = names.get(2)
        if forName == null || !forName.equalsIgnoreCase("for") then
          SqlConvert.unsupported(function)
        place(function, source, bound(startExpr, lower = 1L), bound(lengthExpr, lower = 0L), frame)
      case _ => SqlConvert.unsupported(function)

  private def bindArgs(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.arguments(function) match
      case List(source, startExpr) =>
        place(function, source, bound(startExpr, lower = 1L), Int.MaxValue, frame)
      case List(source, startExpr, lengthExpr) =>
        place(function, source, bound(startExpr, lower = 1L), bound(lengthExpr, lower = 0L), frame)
      case _ => SqlConvert.unsupported(function)

  private def place(
      function: Function,
      source: Expression,
      start: Int,
      units: Int,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    val (placed, ordinal) = SqlString.sideText(source, frame)
    val name = Option(function.getName).getOrElse("substring")
    SqlConvert.kindAt(placed, ordinal) match
      case ColumnKind.Utf8 => placed.bind(ColumnExpr.Substr(ordinal, start, units))
      case other => throw new IllegalArgumentException(s"$name of $other is not supported")

  private def named(name: String, expected: String): Boolean =
    name != null && name.equalsIgnoreCase(expected)

  private def expressionsOf(named: NamedExpressionList[?]): List[Expression] =
    val raw = named.getExpressions
    if raw == null then Nil
    else raw.asScala.toList.collect { case expression: Expression => expression }

  private def bound(expr: Expression, lower: Long): Int =
    val node = SqlConvert.unwrap(expr)
    val value = node match
      case literal: LongValue => literal.getValue
      case other => SqlConvert.unsupported(other)
    if value < lower || value > Int.MaxValue.toLong then SqlConvert.unsupported(node)
    value.toInt

  private val call = "(?i)substring\\s*\\(([^)]*)\\)".r
  private val fromWord = "(?i)\\bfrom\\b".r
  private val forWord = "(?i)\\bfor\\b".r

  private def fromMissing(statement: String): Boolean =
    call.findFirstMatchIn(statement) match
      case Some(found) =>
        val body = found.group(1)
        forWord.findFirstIn(body).isDefined && fromWord.findFirstIn(body).isEmpty
      case None => false
