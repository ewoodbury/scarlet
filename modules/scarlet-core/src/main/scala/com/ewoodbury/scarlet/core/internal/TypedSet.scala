package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.Row

/**
 * A typed union, intersect, or except stored as the existing rel node.
 *
 * The child plans are the rel sources. Each rel input is a placeholder, the same way a typed
 * distinct stores [[Rel.ElemScan]]. All three leave the kind unset in both shapes: a wide set op
 * stores the wide rels themselves, and a typed set op stores the same kindless node over
 * [[Rel.ElemScan]] placeholders. The row stage and the columnar planner match this rel. There is
 * no second plan node.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Any",
  ),
)
private[scarlet] object TypedSet:

  def union[A](left: Plan[?], right: Plan[?]): Plan[A] =
    wide(left, right)((leftRel, rightRel, sources) =>
      Plan.RelOp(Rel.Union(leftRel, rightRel), sources),
    )
      .getOrElse(
        typed(Rel.Union(Rel.ElemScan(), Rel.ElemScan()), left, right),
      )
      .asInstanceOf[Plan[A]]

  def intersect[A](left: Plan[?], right: Plan[?], all: Boolean): Plan[A] =
    wide(left, right) { (leftRel, rightRel, sources) =>
      Plan.RelOp(Rel.Intersect(leftRel, rightRel, all), sources)
    }.getOrElse(
      typed(
        Rel.Intersect(Rel.ElemScan(), Rel.ElemScan(), all),
        left,
        right,
      ),
    ).asInstanceOf[Plan[A]]

  def except[A](left: Plan[?], right: Plan[?], all: Boolean): Plan[A] =
    wide(left, right) { (leftRel, rightRel, sources) =>
      Plan.RelOp(Rel.Except(leftRel, rightRel, all), sources)
    }.getOrElse(
      typed(
        Rel.Except(Rel.ElemScan(), Rel.ElemScan(), all),
        left,
        right,
      ),
    ).asInstanceOf[Plan[A]]

  private def typed(rel: Rel, left: Plan[?], right: Plan[?]): Plan[?] =
    Plan.RelOp(rel, Vector(left, right))

  /**
   * A wide set operation keeps the wide rels and leaves the kind unset.
   *
   * SQL calls the same methods as an element set operation. Reading each plan as wide does not run
   * it. A typed join, aggregate, sort, or distinct is not a column rel, so the original plans stay
   * the sources. One column side and one typed side does the same. A plan whose own sources are
   * not wide sources is not a wide plan either: its rel only runs once the sources are read, so
   * the original plans stay the sources.
   */
  private def wide(
      left: Plan[?],
      right: Plan[?],
  )(wrap: (Rel, Rel, Vector[Plan[?]]) => Plan[?]): Option[Plan[?]] =
    // `Plan` is invariant. The casts only let the wide reader look; they do not change the nodes.
    val asLeft = left.asInstanceOf[Plan[Row]]
    val asRight = right.asInstanceOf[Plan[Row]]
    (RelOf.fromWide(asLeft), RelOf.fromWide(asRight)) match
      case (Some(leftRel), Some(rightRel))
          if RelOf.columnTree(leftRel) && RelOf.columnTree(rightRel) &&
            wideSources(asLeft) && wideSources(asRight) =>
        Some(wrap(leftRel, rightRel, PlanOf.sources(asLeft) ++ PlanOf.sources(asRight)))
      case _ => None

  /** True when every source of the plan reads as wide itself. */
  private def wideSources(plan: Plan[Row]): Boolean =
    PlanOf
      .sources(plan)
      .forall(source => RelOf.fromWide(source.asInstanceOf[Plan[Row]]).isDefined)
