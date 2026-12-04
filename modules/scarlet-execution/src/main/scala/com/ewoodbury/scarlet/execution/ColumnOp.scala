package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*

/**
 * Physical column operator for a [[Rel]] that already exists.
 *
 * The default runner is [[ColumnStage]]. [[Rel]] and [[ColumnOp]] can be read from a wide plan;
 * they are not what runs. [[WideRun]] stays the test oracle, the path when column-stage is off,
 * and the fallback when the stage path declines a tree. [[PhysicalOp.Columns]] carries one of
 * these values.
 */
enum ColumnOp:
  case Scan(schema: Schema)
  case Filter(input: ColumnOp, column: Int, compare: ColumnCompare)
  case Project(input: ColumnOp, spec: Vector[(Int, String)])
  case Compute(input: ColumnOp, expr: ColumnExpr, name: String)
  case Join(
      left: ColumnOp,
      right: ColumnOp,
      leftKey: JoinKey,
      rightKey: JoinKey,
      broadcast: Option[Boolean],
      outer: Boolean,
  )
  case Aggregate(input: ColumnOp, keys: Vector[Int], measures: Vector[Measure])
  case Sort(input: ColumnOp, keys: Vector[SortKey])
  case Limit(input: ColumnOp, count: Int, skip: Int)

  def shape: String = this match
    case Scan(_) => "ColumnScan"
    case Filter(input, column, _) => s"ColumnFilter$column(${input.shape})"
    case Project(input, _) => s"ColumnProject(${input.shape})"
    case Compute(input, _, _) => s"ColumnCompute(${input.shape})"
    case Join(left, right, _, _, _, outer) =>
      val name = if outer then "ColumnLeftJoin" else "ColumnJoin"
      s"$name(${left.shape},${right.shape})"
    case Aggregate(input, _, _) => s"ColumnAggregate(${input.shape})"
    case Sort(input, _) => s"ColumnSort(${input.shape})"
    case Limit(input, _, skip) =>
      if skip == 0 then s"ColumnLimit(${input.shape})" else s"ColumnLimit($skip,${input.shape})"
