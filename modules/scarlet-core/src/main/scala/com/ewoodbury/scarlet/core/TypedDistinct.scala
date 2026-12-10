package com.ewoodbury.scarlet.core

/**
 * A typed distinct stored as [[Rel.Distinct]].
 *
 * The child plan is the rel source. The rel input is a placeholder, the same way a typed sort
 * stores [[Rel.ElemScan]]. Wide SQL distinct leaves the kind unset and stores the wide rel itself.
 * [[opened]] turns a typed rel into the plan node the row stage and the columnar planner already
 * match. It rewrites only the root. A matcher that looks at a child opens that child. The public
 * plan stays the rel.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Any",
  ),
)
private[scarlet] object TypedDistinct:

  def plan[A](source: Plan[?]): Plan[A] =
    wide(source).getOrElse(typed(source)).asInstanceOf[Plan[A]]

  /**
   * The old plan node when `plan` is a typed distinct. Any other node is returned as it is,
   * children included. Calling this again on the result changes nothing.
   */
  def opened[A](plan: Plan[A]): Plan[A] = plan match
    case Plan.RelOp(Rel.Distinct(_, Some(_)), Vector(source)) =>
      // `Plan` is invariant, and `distinct` erases the element type. The source is that element.
      Plan.DistinctOp(source.asInstanceOf[Plan[A]])
    case other => other

  private def typed(source: Plan[?]): Plan[?] =
    Plan.RelOp(
      Rel.Distinct(Rel.ElemScan(), Some(DistinctKind.Element)),
      Vector(source),
    )

  /**
   * A wide distinct keeps the wide rel and leaves the kind unset.
   *
   * SELECT DISTINCT and UNION DISTINCT call the same method as an element distinct. Reading the
   * plan as wide does not run it. An element plan, including an element chain, reads as none.
   */
  private def wide(source: Plan[?]): Option[Plan[?]] =
    // `Plan` is invariant. The cast only lets the wide reader look; it does not change the node.
    val asWide = source.asInstanceOf[Plan[WideRow]]
    RelOf.fromWide(asWide).filterNot(elementRel).map { rel =>
      Plan.RelOp(Rel.Distinct(rel), PlanOf.sources(asWide))
    }

  /** An element chain. A wide project does not carry an opaque closure. */
  private def elementRel(rel: Rel): Boolean = rel match
    case Rel.ElemScan(_) => true
    case Rel.FilterOpaque(input, _) => elementRel(input)
    case Rel.Project(input, Vector((Expr.Opaque(_, _, _, _), _))) => elementRel(input)
    case _ => false
