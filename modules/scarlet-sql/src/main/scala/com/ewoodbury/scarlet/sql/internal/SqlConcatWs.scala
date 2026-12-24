package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.Function

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, ScarletFailure}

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
    SqlString.named(name, "concat_ws")

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.scalarFunction(function)
    if !mentioned(function) then SqlConvert.unsupported(function)
    SqlConvert.arguments(function) match
      case sep :: values if values.nonEmpty =>
        if SqlString.isNull(sep) then SqlString.nullText(frame)
        else
          val present = values.filterNot(SqlString.isNull)
          val (sepFrame, sepAt) = SqlString.sideText(sep, frame)
          SqlConvert.kindAt(sepFrame, sepAt) match
            case ColumnKind.Utf8 =>
              val (done, ords) =
                present.foldLeft((sepFrame, Vector.empty[Int])) { case ((acc, parts), expr) =>
                  val (next, at) = SqlString.sideText(expr, acc)
                  SqlConvert.kindAt(next, at) match
                    case ColumnKind.Utf8 => (next, parts :+ at)
                    case other =>
                      throw ScarletFailure.unsupported(s"concat_ws of $other is not supported")
                }
              done.bind(ColumnExpr.ConcatWs(sepAt, ords))
            case other =>
              throw ScarletFailure.unsupported(s"concat_ws of $other is not supported")
      case _ => SqlConvert.unsupported(function)
