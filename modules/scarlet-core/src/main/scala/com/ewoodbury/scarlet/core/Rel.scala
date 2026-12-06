package com.ewoodbury.scarlet.core

/**
 * Schema-carrying logical plan for operators that already exist.
 *
 * SQL and the column API keep this tree. Execution lowers it straight into the stage. An empty
 * [[Plan.RelOp]] has no scans and is refused. `UNION ALL` is [[Rel.Union]]. `UNION` distinct is
 * [[Rel.Union]] under [[Rel.Distinct]]. `INTERSECT` is [[Rel.Intersect]]. `EXCEPT` is
 * [[Rel.Except]]. A ranking window or running-aggregate window is [[Rel.Window]]. Common table
 * expressions are bound as named tables and are not nodes.
 */
enum Rel:
  case Scan(schema: Schema, rows: Option[Long] = None)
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
  case Intersect(left: Rel, right: Rel, all: Boolean = false)
  case Except(left: Rel, right: Rel, all: Boolean = false)
  case Window(
      input: Rel,
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      frame: WindowFrame,
  )
