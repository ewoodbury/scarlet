package com.ewoodbury.scarlet.sql

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.relational.NamedExpressionList
import net.sf.jsqlparser.parser.CCJSqlParserUtil
import net.sf.jsqlparser.statement.Statement

import com.ewoodbury.scarlet.core.*

/**
 * `substring(column from start for length)`.
 *
 * Start is a 1-based literal and length is a non-negative literal. Both count UTF-16 code units. A
 * comma form, a missing FROM or FOR, a non-literal bound, a start below 1, or a negative length
 * names that node.
 */
private[sql] object SqlSubstring:

  def mentioned(function: Function): Boolean =
    val name = function.getName
    name != null && name.equalsIgnoreCase("substring")

  def expressions(function: Function): List[Expression] =
    val named = function.getNamedParameters
    if named == null then SqlConvert.arguments(function) else expressionsOf(named)

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if function.isDistinct || function.isUnique || !mentioned(function) then
      SqlConvert.unsupported(function)
    val named = function.getNamedParameters
    if named == null then SqlConvert.unsupported(function)
    val names = named.getNames
    if names == null || names.size != 3 then SqlConvert.unsupported(function)
    val fromName = names.get(1)
    val forName = names.get(2)
    if fromName == null || !fromName.equalsIgnoreCase("from") || forName == null ||
      !forName.equalsIgnoreCase("for")
    then SqlConvert.unsupported(function)
    val args = expressionsOf(named)
    if args.size != 3 then SqlConvert.unsupported(function)
    val source = args.lift(0).getOrElse(SqlConvert.unsupported(function))
    val startExpr = args.lift(1).getOrElse(SqlConvert.unsupported(function))
    val lengthExpr = args.lift(2).getOrElse(SqlConvert.unsupported(function))
    val start = bound(startExpr, lower = 1L)
    val units = bound(lengthExpr, lower = 0L)
    val (placed, ordinal) = SqlExpr.side(source, frame)
    SqlConvert.kindAt(placed, ordinal) match
      case ColumnKind.Utf8 => placed.bind(ColumnExpr.Substr(ordinal, start, units))
      case other => throw new IllegalArgumentException(s"substring of $other is not supported")

  def parse(statement: String): Statement =
    try CCJSqlParserUtil.parse(statement)
    catch
      case failed: net.sf.jsqlparser.JSQLParserException =>
        if fromMissing(statement) then
          throw new IllegalArgumentException("Function is not supported", failed)
        else throw new IllegalArgumentException(failed.getMessage, failed)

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
