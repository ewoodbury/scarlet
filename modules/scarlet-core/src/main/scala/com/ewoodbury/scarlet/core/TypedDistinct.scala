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
    RelOf.fromWide(asWide).filter(lowerableWide).map { rel =>
      Plan.RelOp(Rel.Distinct(rel), PlanOf.sources(asWide))
    }

  /**
   * An element plan, including a chain and a typed sort, aggregate, join, distinct, or set
   * operation. Those are not wide groups. A wide project does not carry an opaque closure.
   */
  private def elementRel(rel: Rel): Boolean = rel match
    case Rel.ElemScan(_) => true
    case Rel.FilterOpaque(input, _) => elementRel(input)
    case Rel.Filter(input, _, _) => elementRel(input)
    case Rel.Project(input, Vector((Expr.Opaque(_, _, _, _), _))) => elementRel(input)
    case Rel.Project(input, _) => elementRel(input)
    case Rel.Limit(input, _, _) => elementRel(input)
    case Rel.Distinct(_, Some(_)) => true
    case Rel.Sort(_, _, Some(_)) => true
    case Rel.Aggregate(_, _, _, Some(_)) => true
    case Rel.Join(_, _, _, _, _, _, place, _) if place != JoinPlace.Wide => true
    case Rel.Union(_, _, Some(_)) | Rel.Intersect(_, _, _, Some(_)) |
        Rel.Except(_, _, _, Some(_)) =>
      true
    case _ => false

  /**
   * A wide distinct [[RelStage]] can lower. A typed plan, and a filter whose compare the column
   * stage refuses, stay on the element distinct.
   */
  private def lowerableWide(rel: Rel): Boolean =
    !elementRel(rel) && (rel match
      case Rel.Scan(_, _) => true
      case Rel.Project(input, _) => lowerableWide(input)
      case Rel.Limit(input, _, _) => lowerableWide(input)
      case Rel.Filter(input, column, compare) =>
        val allowed = WideFields.knownRel(input).exists { fields =>
          fields.lift(column).exists(field => compare.allows(field.kind))
        }
        allowed && lowerableWide(input)
      case Rel.Aggregate(input, _, _, None) => lowerableWide(input)
      case Rel.Sort(input, _, None) => lowerableWide(input)
      case Rel.Distinct(input, None) => lowerableWide(input)
      case Rel.Window(input, _, _, _, _) => lowerableWide(input)
      case Rel.Union(left, right, None) => lowerableWide(left) && lowerableWide(right)
      case Rel.Intersect(left, right, _, None) => lowerableWide(left) && lowerableWide(right)
      case Rel.Except(left, right, _, None) => lowerableWide(left) && lowerableWide(right)
      case Rel.Join(left, right, _, _, _, _, JoinPlace.Wide, _) =>
        lowerableWide(left) && lowerableWide(right)
      case _ => false)
