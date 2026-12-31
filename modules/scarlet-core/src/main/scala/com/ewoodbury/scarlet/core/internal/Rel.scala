package com.ewoodbury.scarlet.core.internal

/**
 * Schema-carrying logical plan for operators that already exist.
 *
 * SQL and the column API keep this tree. Execution lowers it straight into the stage. An empty
 * [[Plan.RelOp]] has no scans and is refused. `UNION ALL` is [[Rel.Union]]. `UNION` distinct is
 * [[Rel.Union]] under [[Rel.Distinct]]. `INTERSECT` is [[Rel.Intersect]]. `EXCEPT` is
 * [[Rel.Except]]. A ranking window or running-aggregate window is [[Rel.Window]]. Common table
 * expressions are bound as named tables and are not nodes.
 */
private[scarlet] enum Rel:
  case Scan(schema: Schema, rows: Option[Long] = None)

  /**
   * A scan of one element kind, read from the source that matches it.
   *
   * A typed source carries no schema, so an element chain states its kind here instead: the source
   * classifies to an element kind or the chain is not lowered. [[Scan]] stays the wide node and
   * never reads an element source, so the two cannot be confused while a source has no schema.
   */
  case ElemScan(rows: Option[Long] = None)
  case Filter(input: Rel, column: Int, compare: ColumnCompare)

  /**
   * A filter whose predicate is a typed closure over the input element.
   *
   * `fn` is the `A => Boolean` an element chain carries; it is not addressed by column. Execution
   * lowers it with the element steps, so it is not pushed under a join and is not folded. A chain
   * that cannot name its element kind is not lowered and does not fall back to a row read.
   *
   * A typed `filterKeys` or `filterValues` stores [[Rel.ElemScan]] and sets the [[ColumnPick]]:
   * the child plan is the one source, and execution lowers the closure as a one-slot filter over
   * the pair. The pick is never an element step.
   */
  case FilterOpaque(input: Rel, fn: AnyRef, pick: Option[ColumnPick] = None)

  /**
   * A projection. A wide SQL project and an element-chain map leave [[ColumnPick]] unset. A typed
   * `keys` or `values` stores [[Rel.ElemScan]] and sets the pick; the child plan is the one
   * source.
   */
  case Project(input: Rel, spec: Vector[(Expr, String)], pick: Option[ColumnPick] = None)
  case Join(
      left: Rel,
      right: Rel,
      leftKey: JoinKey,
      rightKey: JoinKey,
      broadcast: Option[Boolean],
      outer: Boolean,
      place: JoinPlace = JoinPlace.Wide,
      hint: Option[JoinHint] = None,
  )
  case Aggregate(
      input: Rel,
      keys: Vector[Int],
      measures: Vector[Measure],
      kind: Option[AggKind] = None,
  )
  case Sort(input: Rel, keys: Vector[SortKey], kind: Option[SortKind] = None)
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

  /**
   * One row for each element of the list in `column`: the input columns `keep`, then the element.
   * A row without elements is dropped, or with `outer` stays as one row with a null element.
   */
  case Unnest(input: Rel, column: Int, keep: Vector[Int], outer: Boolean)
