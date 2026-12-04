package com.ewoodbury.scarlet.sql

import net.sf.jsqlparser.expression.Function

import com.ewoodbury.scarlet.core.*

/**
 * `TRANSLATE` of three UTF-8 strings.
 *
 * Mapping is by Unicode code point. A repeated from character keeps the first mapping. A shorter
 * to list deletes the leftover from characters. A longer to list ignores the extra. An empty from
 * leaves the string. A null side is null. A non-string argument names the kind.
 */
private[sql] object SqlTranslate:

  def mentioned(function: Function): Boolean =
    val name = function.getName
    name != null && SqlString.named(name, "translate")

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if function.isDistinct || function.isUnique || !mentioned(function) then
      SqlConvert.unsupported(function)
    SqlConvert.arguments(function) match
      case List(source, from, to)
          if SqlString.isNull(source) || SqlString.isNull(from) || SqlString.isNull(to) =>
        SqlString.nullText(frame)
      case List(source, from, to) =>
        val (placed, ordinal) = SqlString.sideText(source, frame)
        val (sought, search) = SqlString.sideText(from, placed)
        val (putFrame, put) = SqlString.sideText(to, sought)
        (
          SqlConvert.kindAt(placed, ordinal),
          SqlConvert.kindAt(sought, search),
          SqlConvert.kindAt(putFrame, put),
        ) match
          case (ColumnKind.Utf8, ColumnKind.Utf8, ColumnKind.Utf8) =>
            putFrame.bind(ColumnExpr.Translate(ordinal, search, put))
          case (other, ColumnKind.Utf8, ColumnKind.Utf8) =>
            throw new IllegalArgumentException(s"translate of $other is not supported")
          case (_, other, ColumnKind.Utf8) =>
            throw new IllegalArgumentException(s"translate of $other is not supported")
          case (_, _, other) =>
            throw new IllegalArgumentException(s"translate of $other is not supported")
      case _ => SqlConvert.unsupported(function)
