package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.Row

/**
 * A typed distinct stored as [[Rel.Distinct]].
 *
 * The child plan is the rel source. The rel input is a placeholder, the same way a typed sort
 * stores [[Rel.ElemScan]]. A distinct leaves the kind unset in both shapes: wide SQL stores the
 * wide rel itself, and a typed distinct stores the same kindless node over an [[Rel.ElemScan]]
 * placeholder. The row stage and the columnar planner match this rel. There is no second plan
 * node.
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

  private def typed(source: Plan[?]): Plan[?] =
    Plan.RelOp(
      Rel.Distinct(Rel.ElemScan()),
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
    val asWide = source.asInstanceOf[Plan[Row]]
    RelOf.fromWide(asWide).filter(lowerableWide).map { rel =>
      Plan.RelOp(Rel.Distinct(rel), PlanOf.sources(asWide))
    }

  /**
   * An element plan, including a chain and a typed sort, aggregate, join, distinct, or set
   * operation. Those are not wide groups. A wide project does not carry an opaque closure.
   */
  private def elementRel(rel: Rel): Boolean = rel match
    case Rel.ElemScan(_) => true
    case Rel.FilterOpaque(input, _, None) => elementRel(input)
    case Rel.Filter(input, _, _) => elementRel(input)
    case Rel.Project(input, Vector((Expr.Opaque(_, _, _, _), _)), _) => elementRel(input)
    // A picked project is the element keys or values node, so it is element even when its input
    // is a typed child. A wide project keeps the same walk.
    case Rel.Project(input, _, _) => elementRel(input)
    case Rel.Limit(input, _, _) => elementRel(input)
    // A typed distinct stores the kindless node over an element scan, so it is an element rel. A
    // wide distinct keeps a wide rel input and stays out of the element distinct.
    case Rel.Distinct(Rel.ElemScan(_)) => true
    case Rel.Sort(_, _, Some(_)) => true
    case Rel.Aggregate(_, _, _, Some(_)) => true
    case Rel.Join(_, _, _, _, _, _, place, _) if place != JoinPlace.Wide => true
    // A typed union stores the kindless node over two element placeholders, so it is an element
    // rel. A wide union keeps wide rel inputs and stays out of the element distinct.
    case Rel.Union(Rel.ElemScan(_), Rel.ElemScan(_)) => true
    // A typed set op stores the kindless node over two element placeholders, so it is an element
    // rel. The wide branch keeps wide rel inputs and stays out.
    case Rel.Intersect(Rel.ElemScan(_), Rel.ElemScan(_), _) |
        Rel.Except(Rel.ElemScan(_), Rel.ElemScan(_), _) =>
      true
    case _ => false

  /**
   * A wide distinct [[PhysicalPlanner]] can lower. A typed plan, and a filter whose compare the
   * column stage refuses, stay on the element distinct.
   */
  private def lowerableWide(rel: Rel): Boolean =
    !elementRel(rel) && (rel match
      case Rel.Scan(_, _) => true
      case Rel.Project(input, _, _) => lowerableWide(input)
      case Rel.Limit(input, _, _) => lowerableWide(input)
      case Rel.Filter(input, column, compare) =>
        val allowed = WideFields.knownRel(input).exists { fields =>
          fields.lift(column).exists(field => compare.allows(field.kind))
        }
        allowed && lowerableWide(input)
      case Rel.Aggregate(input, _, _, None) => lowerableWide(input)
      case Rel.Sort(input, _, None) => lowerableWide(input)
      case Rel.Distinct(input) => lowerableWide(input)
      case Rel.Window(input, _, _, _, _) => lowerableWide(input)
      case Rel.Unnest(input, _, _, _) => lowerableWide(input)
      case Rel.Union(left, right) => lowerableWide(left) && lowerableWide(right)
      case Rel.Intersect(left, right, _) => lowerableWide(left) && lowerableWide(right)
      case Rel.Except(left, right, _) => lowerableWide(left) && lowerableWide(right)
      case Rel.Join(left, right, _, _, _, _, JoinPlace.Wide, _) =>
        lowerableWide(left) && lowerableWide(right)
      case _ => false)
