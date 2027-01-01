package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.relational.NamedExpressionList
import net.sf.jsqlparser.statement.Statement

import com.ewoodbury.scarlet.core.internal.{ColumnExpr, CompareOp, ScarletFailure}

/**
 * `substring` and `substr` of a UTF-8 column.
 *
 * The FROM / FOR form, the comma form, and a missing length (FROM without FOR, or one start
 * argument) share [[ColumnExpr.Substr]]. Start and length are literals; a negative start counts
 * from the end of the string, a start of 0 is just before the first character, and a negative
 * length takes the range ending just before the start. Both count UTF-16 code units. A missing
 * length returns the rest of the string. A non-literal bound names that value, as does a negative
 * start together with a negative length. `substring(s FOR n)` without FROM starts at 1, as in
 * DuckDB, by rewriting the call before parsing. A null source, start, or length is null.
 */
private[sql] object SqlSubstring:

  def mentioned(function: Function): Boolean =
    val name = function.getName
    SqlString.named(name, "substring") || SqlString.named(name, "substr")

  def expressions(function: Function): List[Expression] =
    val named = function.getNamedParameters
    if named == null then SqlConvert.arguments(function) else SqlString.namedExpressions(named)

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.scalarFunction(function)
    if !mentioned(function) then SqlConvert.unsupported(function)
    val named = function.getNamedParameters
    if named == null then bindArgs(function, frame) else bindNamed(function, named, frame)

  def parse(statement: String): Statement =
    try SqlParse.load(statement)
    catch
      case failed: net.sf.jsqlparser.JSQLParserException =>
        rewriteForOnly(statement).orElse(rewriteWindowQualify(statement)) match
          case Some(rewritten) =>
            try SqlParse.load(rewritten)
            catch
              case _: net.sf.jsqlparser.JSQLParserException =>
                throw ScarletFailure.user(failed.getMessage, failed)
          case None => throw ScarletFailure.user(failed.getMessage, failed)

  /**
   * DuckDB writes `WINDOW` before `QUALIFY`; the parser needs `QUALIFY` first. Swap the two
   * top-level clauses when the first parse fails, so the named window still binds.
   */
  private def rewriteWindowQualify(statement: String): Option[String] =
    val depths = statement.indices.foldLeft((0, Vector(0))) { case ((depth, seen), index) =>
      val next = statement.charAt(index) match
        case '(' => depth + 1
        case ')' if depth > 0 => depth - 1
        case _ => depth
      (next, seen :+ next)
    }
    val depthAt = depths._2.toArray
    def top(word: String): Option[Int] =
      ((("""(?i)\b""" + word + """\b""").r))
        .findFirstMatchIn(statement)
        .filter(m => depthAt(m.start) == 0)
        .map(_.start)
    (top("window"), top("qualify")) match
      case (Some(windowAt), Some(qualifyAt)) if windowAt < qualifyAt =>
        val tailStart = topAfter(statement, qualifyAt, depthAt)
        Some(
          statement.substring(0, windowAt) +
            statement.substring(qualifyAt, tailStart) +
            statement.substring(windowAt, qualifyAt) +
            statement.substring(tailStart),
        )
      case _ => None

  private def topAfter(statement: String, from: Int, depthAt: Array[Int]): Int =
    val next = Vector("order", "limit", "offset", "fetch", ";").flatMap { word =>
      ((("""(?i)\b""" + word + """\b""").r))
        .findAllMatchIn(statement)
        .toList
        .filter(m => m.start > from && depthAt(m.start) == 0)
        .map(_.start)
    }
    next.minOption.getOrElse(statement.length)

  /**
   * `substring(s FOR n)` means `substring(s FROM 1 FOR n)` in DuckDB, but the parser needs a FROM.
   * Rewrite the one call when its body has no nested parentheses, so the FOR form binds the same
   * way as the FROM/FOR form. Returns None when the statement is not that shape.
   */
  private def rewriteForOnly(statement: String): Option[String] =
    call.findFirstMatchIn(statement).flatMap { found =>
      val body = found.group(1)
      if body.contains('(') || body.contains(')') then None
      else
        forWord.findFirstMatchIn(body).flatMap { forMatch =>
          if fromWord.findFirstIn(body).isEmpty then
            val head = body.substring(0, forMatch.start)
            val tail = body.substring(forMatch.start)
            Some(
              statement.substring(0, found.start) +
                found.group(0).replace(body, head + "from 1 " + tail) +
                statement.substring(found.end),
            )
          else None
        }
    }

  private def bindNamed(
      function: Function,
      named: NamedExpressionList[?],
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    val names = named.getNames
    val args = SqlString.namedExpressions(named)
    if names == null || args.isEmpty || names.size != args.size then
      SqlConvert.unsupported(function)
    val fromName = names.get(1)
    if fromName == null || !fromName.equalsIgnoreCase("from") then SqlConvert.unsupported(function)
    if args.length == 3 then
      val forName = names.get(2)
      if forName == null || !forName.equalsIgnoreCase("for") then SqlConvert.unsupported(function)
    placeArity(function, args, frame)

  private def bindArgs(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    placeArity(function, SqlConvert.arguments(function), frame)

  private def placeArity(
      function: Function,
      args: List[Expression],
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    if args.nonEmpty && args.exists(SqlString.isNull) then SqlString.nullText(frame)
    else
      args match
        case List(source, startExpr) =>
          place(function, source, bound(startExpr), Int.MaxValue, frame)
        case List(source, startExpr, lengthExpr) =>
          place(function, source, bound(startExpr), bound(lengthExpr), frame)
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
    SqlString.requireUtf8(placed, ordinal, name)
    if start < 0 then
      if units < 0 then SqlConvert.unsupported(function)
      // A negative start counts from the end: the suffix of -start characters, then the
      // first `units` of it when a length was given. When -start exceeds the string's length
      // the start falls before the first character, so the length shrinks by the overrun
      // `-start - length`, floored at zero, before taking from the suffix.
      val (counted, countOrdinal) =
        placed.bind(ColumnExpr.Lit(SqlExpr.intLiteral(-start.toLong)))
      val (suffixed, suffixOrdinal) = counted.bind(ColumnExpr.Right(ordinal, countOrdinal))
      if units == Int.MaxValue then (suffixed, suffixOrdinal)
      else
        val (lengthFrame, lengthAt) = suffixed.bind(ColumnExpr.Len(ordinal))
        val (overflowFrame, overflow) = lengthFrame.bind(ColumnExpr.Sub(countOrdinal, lengthAt))
        val (zeroFrame, zero) = overflowFrame.bind(ColumnExpr.Lit(SqlExpr.intLiteral(0L)))
        val (flagged, positive) =
          zeroFrame.bind(ColumnExpr.Compare(CompareOp.Gt, overflow, zero))
        val (clampedFrame, clamped) =
          flagged.bind(ColumnExpr.Case(positive, Some(overflow), Some(zero)))
        val (unitsFrame, unitsAt) =
          clampedFrame.bind(ColumnExpr.Lit(SqlExpr.intLiteral(units.toLong)))
        val (takenRawFrame, takenRaw) = unitsFrame.bind(ColumnExpr.Sub(unitsAt, clamped))
        val (negativeFlagged, negative) =
          takenRawFrame.bind(ColumnExpr.Compare(CompareOp.Lt, takenRaw, zero))
        val (takenFrame, taken) =
          negativeFlagged.bind(ColumnExpr.Case(negative, Some(zero), Some(takenRaw)))
        takenFrame.bind(ColumnExpr.Left(suffixOrdinal, taken))
    else
      val (first, taken) = normalize(start, units)
      placed.bind(ColumnExpr.Substr(ordinal, first, taken))

  /**
   * A start of 0 is just before the first character, and a negative length takes the range ending
   * just before the start. Both rewrite to a start at least 1 and a length at least 0.
   */
  private def normalize(start: Int, units: Int): (Int, Int) =
    if units < 0 then
      val first = start + units
      val taken = -units
      if first >= 1 then (first, taken)
      else (1, math.max(0, taken - (1 - first)))
    else if start == 0 then (1, math.max(0, units - 1))
    else (start, units)

  private def bound(expr: Expression): Int =
    val node = SqlConvert.unwrap(expr)
    val value = node match
      case literal: LongValue => literal.getValue
      case signed: SignedExpression if signed.getSign == '-' =>
        signed.getExpression match
          case literal: LongValue => -literal.getValue
          case other => SqlConvert.unsupported(other)
      case other => SqlConvert.unsupported(other)
    if value < -Int.MaxValue.toLong || value > Int.MaxValue.toLong then
      SqlConvert.unsupported(node)
    value.toInt

  private lazy val call = "(?i)substring\\s*\\(([^)]*)\\)".r
  private lazy val fromWord = "(?i)\\bfrom\\b".r
  private lazy val forWord = "(?i)\\bfor\\b".r
