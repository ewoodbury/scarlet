package com.ewoodbury.scarlet.core

/**
 * Schema-carrying logical plan for operators that already exist.
 *
 * This is not executed. [[Plan.RelOp]] only wraps a value so a later pass can lower today's
 * [[Plan]] into one tree. `UNION ALL` is [[Rel.Union]]. `UNION` distinct is [[Rel.Union]] under
 * [[Rel.Distinct]]. Windows, common table expressions, `INTERSECT`, and `EXCEPT` are not nodes.
 */
enum Rel:
  case Scan(schema: Schema)
  case Filter(input: Rel, column: Int, compare: ColumnCompare)
  case Project(input: Rel, spec: Vector[(Int, String)])
  case Compute(input: Rel, expr: ColumnExpr, name: String)
  case Join(
      left: Rel,
      right: Rel,
      leftKey: JoinKey,
      rightKey: JoinKey,
      broadcast: Option[Boolean],
      outer: Boolean,
  )
  case Aggregate(input: Rel, keys: Vector[Int], measures: Vector[Measure])
  case Sort(input: Rel, keys: Vector[SortKey])
  case Limit(input: Rel, count: Int, skip: Int)
  case Union(left: Rel, right: Rel)
  case Distinct(input: Rel)
