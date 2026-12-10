package com.ewoodbury.scarlet.core

/**
 * A typed union, intersect, or except stored as the existing rel node.
 *
 * The child plans are the rel sources. Each rel input is a placeholder, the same way a typed
 * distinct stores [[Rel.ElemScan]]. Wide SQL leaves the kind unset and stores the wide rels
 * themselves. [[opened]] turns a typed rel into the plan node the row stage and the columnar
 * planner already match. It rewrites only the root. A matcher that looks at a child opens that
 * child. The public plan stays the rel.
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
        typed(Rel.Union(Rel.ElemScan(), Rel.ElemScan(), Some(SetKind.Element)), left, right),
      )
      .asInstanceOf[Plan[A]]

  def intersect[A](left: Plan[?], right: Plan[?], all: Boolean): Plan[A] =
    wide(left, right) { (leftRel, rightRel, sources) =>
      Plan.RelOp(Rel.Intersect(leftRel, rightRel, all), sources)
    }.getOrElse(
      typed(
        Rel.Intersect(Rel.ElemScan(), Rel.ElemScan(), all, Some(SetKind.Element)),
        left,
        right,
      ),
    ).asInstanceOf[Plan[A]]

  def except[A](left: Plan[?], right: Plan[?], all: Boolean): Plan[A] =
    wide(left, right) { (leftRel, rightRel, sources) =>
      Plan.RelOp(Rel.Except(leftRel, rightRel, all), sources)
    }.getOrElse(
      typed(
        Rel.Except(Rel.ElemScan(), Rel.ElemScan(), all, Some(SetKind.Element)),
        left,
        right,
      ),
    ).asInstanceOf[Plan[A]]

  /**
   * The old plan node when `plan` is a typed set operation. Any other node is returned as it is,
   * children included. Calling this again on the result changes nothing.
   */
  def opened[A](plan: Plan[A]): Plan[A] = plan match
    case Plan.RelOp(Rel.Union(_, _, Some(_)), Vector(left, right)) =>
      // `Plan` is invariant, and `union` erases the element type. The sources are that element.
      Plan.UnionOp(left.asInstanceOf[Plan[A]], right.asInstanceOf[Plan[A]])
    case Plan.RelOp(Rel.Intersect(_, _, all, Some(_)), Vector(left, right)) =>
      Plan.IntersectOp(left.asInstanceOf[Plan[A]], right.asInstanceOf[Plan[A]], all)
    case Plan.RelOp(Rel.Except(_, _, all, Some(_)), Vector(left, right)) =>
      Plan.ExceptOp(left.asInstanceOf[Plan[A]], right.asInstanceOf[Plan[A]], all)
    case other => other

  private def typed(rel: Rel, left: Plan[?], right: Plan[?]): Plan[?] =
    Plan.RelOp(rel, Vector(left, right))

  /**
   * A wide set operation keeps the wide rels and leaves the kind unset.
   *
   * SQL calls the same methods as an element set operation. Reading each plan as wide does not run
   * it. A typed join, aggregate, sort, or distinct is not a column rel, so the original plans stay
   * the sources. One column side and one typed side does the same.
   */
  private def wide(
      left: Plan[?],
      right: Plan[?],
  )(wrap: (Rel, Rel, Vector[Plan[?]]) => Plan[?]): Option[Plan[?]] =
    // `Plan` is invariant. The casts only let the wide reader look; they do not change the nodes.
    val asLeft = left.asInstanceOf[Plan[WideRow]]
    val asRight = right.asInstanceOf[Plan[WideRow]]
    (RelOf.fromWide(asLeft), RelOf.fromWide(asRight)) match
      case (Some(leftRel), Some(rightRel)) if columnRel(leftRel) && columnRel(rightRel) =>
        Some(wrap(leftRel, rightRel, PlanOf.sources(asLeft) ++ PlanOf.sources(asRight)))
      case _ => None

  /** A wide SQL tree. A typed kind, a typed join, and an element chain are not. */
  private def columnRel(rel: Rel): Boolean = rel match
    case Rel.Scan(_, _) => true
    case Rel.ElemScan(_) | Rel.FilterOpaque(_, _) => false
    case Rel.Filter(input, _, _) => columnRel(input)
    case Rel.Project(input, spec) if spec.exists(pair => Expr.opaque(pair._1)) => false
    case Rel.Project(input, _) => columnRel(input)
    case Rel.Join(left, right, _, _, _, _, JoinPlace.Wide, _) =>
      columnRel(left) && columnRel(right)
    case _: Rel.Join => false
    case Rel.Aggregate(input, _, _, None) => columnRel(input)
    case Rel.Aggregate(_, _, _, Some(_)) => false
    case Rel.Sort(input, _, None) => columnRel(input)
    case Rel.Sort(_, _, Some(_)) => false
    case Rel.Limit(input, _, _) => columnRel(input)
    case Rel.Distinct(input, None) => columnRel(input)
    case Rel.Distinct(_, Some(_)) => false
    case Rel.Union(left, right, None) => columnRel(left) && columnRel(right)
    case Rel.Union(_, _, Some(_)) => false
    case Rel.Intersect(left, right, _, None) => columnRel(left) && columnRel(right)
    case Rel.Intersect(_, _, _, Some(_)) => false
    case Rel.Except(left, right, _, None) => columnRel(left) && columnRel(right)
    case Rel.Except(_, _, _, Some(_)) => false
    case Rel.Window(input, _, _, _, _) => columnRel(input)
