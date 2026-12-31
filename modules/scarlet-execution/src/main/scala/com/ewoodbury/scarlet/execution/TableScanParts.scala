package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Which parts of its structs, lists and maps a query reads, so that a scan can leave out the rest.
 * Only an access that says where it reads, such as `s.a` or an unnest, needs a part. Every other
 * use of a column needs all of it.
 */
private[execution] object TableScanParts:

  /** What a node needs of the columns of its input, or `None` for all of every column. */
  private type Need = Option[Map[Int, ColumnPart]]

  /** `scan`, reading only the parts that the plan needs, when it can do that. */
  def narrowed(scan: Plan.TableScan, need: Option[Map[Int, ColumnPart]]): Plan.TableScan =
    (scan.source, need) match
      case (source: PartialColumnSource, Some(parts)) =>
        val named = parts.toVector.flatMap { (at, part) =>
          part match
            case ColumnPart.Whole => None
            case _ => source.schema.lift(at).map(_.name -> part)
        }
        if named.isEmpty then scan else scan.copy(source = source.reading(named.toMap))
      case _ => scan

  /** One need for each source of `rel`. */
  def of(rel: Rel, sources: Vector[Plan[?]], output: Option[Set[Int]]): Vector[Need] =
    def nested(source: Plan[?]): Boolean = source match
      case Plan.TableScan(table) =>
        table.isInstanceOf[PartialColumnSource] && table.schema.exists(_.kind match
          case _: ColumnKind.Nested => true
          case _ => false)
      case _ => false
    def unknown = Vector.fill(sources.size)(Option.empty[Map[Int, ColumnPart]])
    if !sources.exists(nested) then unknown
    else
      val found = walk(rel, output.map(whole))
      if found.size == sources.size then found else unknown

  private def whole(columns: Set[Int]): Map[Int, ColumnPart] =
    columns.map(_ -> ColumnPart.Whole).toMap

  private def merged(uses: Iterable[(Int, ColumnPart)]): Map[Int, ColumnPart] =
    uses.foldLeft(Map.empty[Int, ColumnPart]) { case (all, (at, part)) =>
      all.updated(at, all.get(at).fold(part)(_.and(part)))
    }

  private def also(need: Need, columns: Iterable[Int]): Need =
    need.map(parts => merged(parts.toVector ++ columns.map(_ -> ColumnPart.Whole)))

  private def walk(rel: Rel, need: Need): Vector[Need] = rel match
    case _: Rel.Scan => Vector(need)
    case Rel.Project(input, spec, None) =>
      val outer = need.getOrElse(whole(spec.indices.toSet))
      if outer.keys.exists(at => !spec.isDefinedAt(at)) then all(rel)
      else
        val uses = outer.toVector.flatMap { (at, part) =>
          spec.lift(at).toVector.flatMap((expr, _) => reads(expr, part))
        }
        walk(input, Some(merged(uses)))
    case Rel.Filter(input, column, _) => walk(input, also(need, Vector(column)))
    case Rel.Sort(input, keys, None) => walk(input, also(need, keys.map(_.ordinal)))
    case Rel.Limit(input, _, _) => walk(input, need)
    case Rel.Aggregate(input, keys, measures, None) =>
      walk(input, Some(whole((keys ++ measures.map(_.source)).toSet)))
    case Rel.Unnest(input, column, keep, _) =>
      val outer = need.getOrElse(whole((0 to keep.size).toSet))
      val element = outer.get(keep.size).fold(ColumnPart.Outline) { part =>
        ColumnPart.Children(Map(0 -> part))
      }
      val kept = outer.toVector.flatMap((at, part) => keep.lift(at).map(_ -> part))
      walk(input, Some(merged(kept :+ (column -> element))))
    case Rel.Union(left, right) => walk(left, need) ++ walk(right, need)
    case Rel.Join(left, right, leftKey, rightKey, _, _, JoinPlace.Wide, _) =>
      (WideFields.knownRel(left).map(_.size), WideFields.knownRel(right).map(_.size)) match
        case (Some(leftWidth), Some(rightWidth)) =>
          def source(at: Int): Option[Int] =
            Optimize.rightOrdinal(at - leftWidth, rightKey.ordinal, rightWidth)
          val outer = need.getOrElse(whole((0 until leftWidth + rightWidth - 1).toSet))
          val (own, other) = outer.partition((at, _) => at < leftWidth)
          if other.keys.exists(source(_).isEmpty) then all(rel)
          else
            val moved = other.toVector.flatMap((at, part) => source(at).map(_ -> part))
            walk(left, also(Some(own), leftKey.ordinal +: leftKey.more)) ++
              walk(right, also(Some(merged(moved)), rightKey.ordinal +: rightKey.more))
        case _ => all(rel)
    case _ => all(rel)

  private def all(rel: Rel): Vector[Need] =
    Vector.fill(TableScanProjection.scanCount(rel))(Option.empty[Map[Int, ColumnPart]])

  /** The columns that `expr` reads when `part` of its value is needed. */
  private def reads(expr: Expr, part: ColumnPart): Vector[(Int, ColumnPart)] =
    def of(args: Vector[Expr], at: Int, inside: ColumnPart): Vector[(Int, ColumnPart)] =
      args.lift(at).toVector.flatMap(reads(_, inside))
    expr match
      case Expr.Col(at) => Vector(at -> part)
      case Expr.Call(ColumnExpr.Field(struct, place), args) =>
        of(args, struct, ColumnPart.Children(Map(place -> part)))
      case Expr.Call(ColumnExpr.Element(list, index), args) =>
        of(args, list, ColumnPart.Children(Map(0 -> part))) ++ of(args, index, ColumnPart.Whole)
      case Expr.Call(ColumnExpr.Lookup(map, key), args) =>
        of(args, map, ColumnPart.Children(Map(0 -> ColumnPart.Whole, 1 -> part))) ++
          of(args, key, ColumnPart.Whole)
      case Expr.Call(ColumnExpr.Size(value), args) => of(args, value, ColumnPart.Outline)
      case _ => Expr.columns(expr).toVector.map(_ -> ColumnPart.Whole)
