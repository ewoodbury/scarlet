package com.ewoodbury.scarlet.sql

import net.sf.jsqlparser.expression.{Expression, Function, NullValue}

import com.ewoodbury.scarlet.core.*

/**
 * `CONCAT_WS` of a UTF-8 separator and one or more UTF-8 values.
 *
 * A null separator is null. Null values are skipped. When every value is null the result is the
 * empty string. An empty value is kept and still takes a separator. A lone value is that string,
 * or empty if it is null, unless the separator is null. A non-string argument names the kind. A
 * call with no value is unsupported.
 */
private[sql] object SqlConcatWs:

  def mentioned(function: Function): Boolean =
    val name = function.getName
    name != null && name.equalsIgnoreCase("concat_ws")

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if function.isDistinct || function.isUnique || !mentioned(function) then
      SqlConvert.unsupported(function)
    SqlConvert.arguments(function) match
      case sep :: values if values.nonEmpty =>
        if isNull(sep) then SqlString.nullText(frame)
        else
          val present = values.filterNot(isNull)
          val (sepFrame, sepAt) = SqlString.sideText(sep, frame)
          SqlConvert.kindAt(sepFrame, sepAt) match
            case ColumnKind.Utf8 =>
              val (done, ords) =
                present.foldLeft((sepFrame, Vector.empty[Int])) { case ((acc, parts), expr) =>
                  val (next, at) = SqlString.sideText(expr, acc)
                  SqlConvert.kindAt(next, at) match
                    case ColumnKind.Utf8 => (next, parts :+ at)
                    case other =>
                      throw new IllegalArgumentException(s"concat_ws of $other is not supported")
                }
              done.bind(ColumnExpr.ConcatWs(sepAt, ords))
            case other =>
              throw new IllegalArgumentException(s"concat_ws of $other is not supported")
      case _ => SqlConvert.unsupported(function)

  private def isNull(expr: Expression): Boolean =
    SqlConvert.unwrap(expr) match
      case _: NullValue => true
      case _ => false
