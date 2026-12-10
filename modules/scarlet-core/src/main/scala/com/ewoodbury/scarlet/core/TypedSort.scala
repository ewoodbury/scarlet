package com.ewoodbury.scarlet.core

/**
 * A typed sort stored as [[Rel.Sort]].
 *
 * The child plan is the rel source. The rel input is a placeholder, the same way a typed aggregate
 * stores [[Rel.ElemScan]]. Wide SQL sorts leave the kind unset. [[opened]] turns that rel into the
 * plan node the row stage and the columnar planner already match. It rewrites only the root. A
 * matcher that looks at a child opens that child. The public plan stays the rel.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Any",
  ),
)
private[scarlet] object TypedSort:

  def plan[A](source: Plan[?], kind: SortKind): Plan[A] =
    Plan.RelOp(
      Rel.Sort(Rel.ElemScan(), Vector.empty, Some(kind)),
      Vector(source),
    )

  /**
   * The old plan node when `plan` is a typed sort. Any other node is returned as it is, children
   * included. Calling this again on the result changes nothing.
   */
  def opened[A](plan: Plan[A]): Plan[A] = plan match
    case Plan.RelOp(Rel.Sort(_, _, Some(kind)), Vector(source)) =>
      sorted(kind, source).asInstanceOf[Plan[A]]
    case other => other

  /** The plan node the row stage and the columnar planner already match. */
  private def sorted(kind: SortKind, source: Plan[?]): Plan[?] = kind match
    case SortKind.IntKey => Plan.SortByIntKeyOp(source.asInstanceOf[Plan[(Int, Int)]])
    case SortKind.IntValueDesc =>
      Plan.SortByIntValueDescOp(source.asInstanceOf[Plan[(Int, Int)]])
    case SortKind.LongKey => Plan.SortByLongKeyOp(source.asInstanceOf[Plan[(Long, Long)]])
    case SortKind.LongValueDesc =>
      Plan.SortByLongValueDescOp(source.asInstanceOf[Plan[(Long, Long)]])
    case SortKind.StringKey => Plan.SortByStringKeyOp(source.asInstanceOf[Plan[(String, Int)]])
    case SortKind.StringValueDesc =>
      Plan.SortByStringValueDescOp(source.asInstanceOf[Plan[(String, Int)]])
    case SortKind.IntLongKey => Plan.SortByIntLongKeyOp(source.asInstanceOf[Plan[(Int, Long)]])
    case SortKind.IntLongValueDesc =>
      Plan.SortByIntLongValueDescOp(source.asInstanceOf[Plan[(Int, Long)]])
