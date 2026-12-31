package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.{Expression, Function, StringValue}

import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.*

import SqlGroup.AggAt

/** User function calls in a HAVING clause, evaluated on the grouped output columns. */
private[sql] object SqlHavingUser:

  /**
   * A user function in HAVING evaluated on the grouped output. Its arguments may name a group key
   * or an aggregate the group already computes; a literal or column is bound on the post frame.
   */
  def postSide(
      expr: Expression,
      frame: SqlConvert.Frame,
      pre: SqlConvert.Frame,
      at: AggAt,
  ): (SqlConvert.Frame, Int) =
    SqlGroup.resolveAgg(expr, pre, frame, at) match
      case Some(ordinal) => (frame, ordinal)
      case None =>
        SqlConvert.unwrap(expr) match
          case function: Function if SqlUserCall.mentioned(function) =>
            SqlUserCall.bindWith(
              frame,
              function,
              (current, arg, user, index) => postArgument(current, arg, pre, at, user, index),
            )
          case _ => SqlExpr.side(expr, frame)

  def postArgument(
      frame: SqlConvert.Frame,
      argument: Expression,
      pre: SqlConvert.Frame,
      at: AggAt,
      user: UserFunction,
      index: Int,
  ): (SqlConvert.Frame, Int) =
    val expected = user.arguments.lift(index).getOrElse(SqlConvert.unsupported(argument))
    if SqlParams.isNull(argument) then SqlUserCall.nullArgument(frame, expected)
    else
      SqlGroup.resolveAgg(argument, pre, frame, at) match
        case Some(ordinal) =>
          SqlUserCall.coerce(frame, ordinal, SqlConvert.kindAt(frame, ordinal), user, index)
        case None =>
          SqlUserCall.contains(argument) match
            case true =>
              val (placed, raw) = postSide(argument, frame, pre, at)
              SqlUserCall.coerce(placed, raw, SqlConvert.kindAt(placed, raw), user, index)
            case false =>
              SqlConvert.unwrap(argument) match
                case value: net.sf.jsqlparser.expression.StringValue
                    if expected == UserType.Text =>
                  val (placed, raw) =
                    frame.bind(ColumnExpr.Lit(ColumnLiteral.Utf8(value.getValue)))
                  SqlUserCall.coerce(placed, raw, ColumnKind.Utf8, user, index)
                case _ =>
                  val (placed, raw) = SqlExpr.side(argument, frame)
                  SqlUserCall.coerce(placed, raw, SqlConvert.kindAt(placed, raw), user, index)

  def postCompare(
      op: CompareOp,
      left: Expression,
      right: Expression,
      frame: SqlConvert.Frame,
      pre: SqlConvert.Frame,
      at: AggAt,
  ): SqlConvert.Frame =
    val (leftFrame, leftAt) = postSide(left, frame, pre, at)
    val (rightFrame, rightAt) = postSide(right, leftFrame, pre, at)
    val (built, ordinal) = rightFrame.bind(ColumnExpr.Compare(op, leftAt, rightAt))
    built.filter(ordinal, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
