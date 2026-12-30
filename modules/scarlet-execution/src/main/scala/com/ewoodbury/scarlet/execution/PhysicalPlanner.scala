package com.ewoodbury.scarlet.execution

import scala.annotation.tailrec

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

import PlanNarrow.ElementStep

/**
 * The one planner: lowers typed plans to [[PhysicalOp]] through the family planners
 * ([[PlanNarrow]], [[PlanAggregate]], [[PlanJoin]], [[PlanSort]]), and lowers one
 * [[com.ewoodbury.scarlet.core.internal.Rel]] and its scans straight into [[Executor]].
 *
 * Selection, fusion, which joins lower, and the fallback contract are documented in
 * `docs/ARCHITECTURE.md`.
 *
 * There is no wide-plan node between the relation and the physical stage. A compare, sort, or
 * project the stage does not accept is finished from the child's rows. A scan schema that
 * disagrees with its source is refused.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Throw",
    "org.wartremover.warts.Null",
  ),
)
private[scarlet] object PhysicalPlanner:

  /** An element chain: a scan plus closure filters and projects, not a wide tree. */
  private[execution] def isElement(rel: Rel): Boolean = elementRun(rel).isDefined

  /**
   * The element chain as map and filter nodes over its one source.
   *
   * The wide stage refuses this pipeline. Columnar execution off, and any other miss, runs these
   * closures on the row scheduler. The casts restore the closures [[ElemChain]] stored.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Throw",
    ),
  )
  private[execution] def rowPlan[A](rel: Rel, sources: Vector[Plan[?]]): Plan[A] =
    val source = sources match
      case Vector(one) => one
      case _ => throw new IllegalArgumentException("element rel has one source")

    def rebuild(node: Rel, base: Plan[?]): Plan[?] = node match
      case Rel.ElemScan(_) => base
      case Rel.FilterOpaque(input, fn, None) =>
        Plan.FilterOp(
          rebuild(input, base).asInstanceOf[Plan[Any]],
          fn.asInstanceOf[Any => Boolean],
        )
      case Rel.Project(input, spec, None) =>
        val fn = spec match
          case Vector((Expr.Opaque(closure, _, _, _), _)) => closure
          case _ => throw new IllegalArgumentException("element project is not one closure")
        Plan.MapOp(
          rebuild(input, base).asInstanceOf[Plan[Any]],
          fn.asInstanceOf[Any => Any],
        )
      case _ => throw new IllegalArgumentException("element rel has a wide node")

    rebuild(rel, source).asInstanceOf[Plan[A]]

  def partitions(
      rel: Rel,
      sources: Vector[Plan[?]],
      query: QueryContext,
  ): Seq[Partition[Row]] =
    val (parts, rest) = run(rel, sources, query)
    if rest.nonEmpty then throw new IllegalArgumentException("rel left unused sources")
    parts

  def rowCount(rel: Rel, sources: Vector[Plan[?]], query: QueryContext): Long =
    val (op, rest) = physical(rel, sources)
    if rest.nonEmpty then throw new IllegalArgumentException("rel left unused sources")
    op match
      case Some(lowered) => Executor.rowCount(lowered, query)
      case None =>
        val (parts, leftover) = fallback(rel, sources, query)
        if leftover.nonEmpty then throw new IllegalArgumentException("rel left unused sources")
        parts.iterator.foldLeft(0L)((total, part) => total + part.data.iterator.size.toLong)

  /**
   * Physical tree for `rel`, without running it. [[None]] means a node the stage does not accept;
   * [[partitions]] finishes that node from rows.
   */
  private[execution] def physical(
      rel: Rel,
      sources: Vector[Plan[?]],
  ): (Option[PhysicalOp], Vector[Plan[?]]) =
    JoinGraph.order(rel, sources, physical) match
      case Some((op, rest)) => (Some(op), rest)
      case None => written(rel, sources)

  /** Lowers `rel` in the order it was written. */
  private def written(
      rel: Rel,
      sources: Vector[Plan[?]],
  ): (Option[PhysicalOp], Vector[Plan[?]]) = rel match
    case Rel.Scan(schema, _) =>
      val source = sources.headOption.getOrElse(
        throw new IllegalArgumentException("rel scan has no source"),
      )
      val known = WideFields.known(source)
      if schema.fields.nonEmpty && known.exists(found => !Schema.same(found, schema.fields)) then
        throw new IllegalArgumentException("rel scan schema disagreed")
      // A wide scan reads a wide source. The type test on a source erases, so the wildcard is not
      // what keeps an element source out: the classified kind is. A source that reads as anything
      // but columns is not a wide scan; [[partitions]] sees the [[None]] and runs the node from
      // rows instead, which is what keeps element data out of a wide decode.
      val op = source match
        case scan: Plan.Source[?] if PlanNarrow.classify(scan).contains(PhysicalOp.Kind.Columns) =>
          Some(PhysicalOp.Scan(PhysicalOp.Kind.Columns, scan.partitions))
        case _ => None
      (op, sources.drop(1))
    case Rel.ElemScan(_) =>
      val source = sources.headOption.getOrElse(
        throw new IllegalArgumentException("element rel scan has no source"),
      )
      val op = source match
        case scan: Plan.Source[?] =>
          PlanNarrow
            .classify(scan)
            .filter(kind => kind != PhysicalOp.Kind.Columns)
            .map(kind => PhysicalOp.Scan(kind, scan.partitions))
        case _ => None
      (op, sources.drop(1))
    case Rel.Filter(input, column, compare) =>
      val (child, rest) = physical(input, sources)
      (child.flatMap(op => filter(op, column, compare)), rest)
    // An opaque run is one element chain, so it is lowered once, from the scan up: lowering a
    // node at a time would emit a one-section pipeline, which no element kernel runs.
    case rel @ (Rel.FilterOpaque(_, _, None) | Rel.Project(_, _, None))
        if elementRun(rel).isDefined =>
      val (base, steps) = elementRun(rel).getOrElse(
        throw new IllegalArgumentException("an element run has no base"),
      )
      val (child, rest) = physical(base, sources)
      (child.flatMap(op => PlanNarrow.elementChain(op, steps)), rest)
    // A closure filter over anything but an element scan has no element chain to join; the row
    // path finishes the node.
    case Rel.FilterOpaque(_, _, _) => (None, sources)
    case Rel.Project(_, _, Some(_)) => (None, sources)
    case Rel.Project(input, spec, None) =>
      val (child, rest) = physical(input, sources)
      (child.flatMap(op => project(op, spec)), rest)
    case Rel.Aggregate(_, _, _, Some(_)) => (None, sources)
    case Rel.Aggregate(input, keys, measures, None) =>
      val (child, rest) = physical(input, sources)
      val below = child.flatMap(op => GroupBelowJoin(op, keys, measures, belowJoin))
      (below.orElse(child.flatMap(op => group(op, keys, measures))), rest)
    case Rel.Sort(_, _, Some(_)) => (None, sources)
    case Rel.Sort(input, keys, None) =>
      val (child, rest) = physical(input, sources)
      (child.flatMap(op => sort(op, keys)), rest)
    case Rel.Limit(input, count, skip) =>
      val (child, rest) = physical(input, sources)
      (child.flatMap(op => limit(op, count, skip)), rest)
    case Rel.Join(_, _, _, _, _, _, place, _) if place != JoinPlace.Wide =>
      (None, sources)
    case Rel.Join(left, right, leftKey, rightKey, broadcast, outer, JoinPlace.Wide, _) =>
      val (leftOp, afterLeft) = physical(left, sources)
      val (rightOp, afterRight) = physical(right, afterLeft)
      val joined = (leftOp, rightOp) match
        case (Some(leftPhysical), Some(rightPhysical))
            if keysOk(leftPhysical, rightPhysical, leftKey, rightKey) =>
          Some(
            ColumnLower.lowerJoin(
              leftPhysical,
              rightPhysical,
              leftKey,
              rightKey,
              broadcast,
              outer,
            ),
          )
        case (Some(leftPhysical), Some(rightPhysical))
            if emptyScan(leftPhysical) && emptyScan(rightPhysical) =>
          Some(leftPhysical)
        case _ => None
      (joined, afterRight)
    case _: Rel.Join =>
      (None, sources)
    case Rel.Union(left, right) =>
      val (leftOp, afterLeft) = physical(left, sources)
      val (rightOp, afterRight) = physical(right, afterLeft)
      val union = (leftOp, rightOp) match
        case (Some(leftPhysical), Some(rightPhysical))
            if sameWideSchema(leftPhysical, rightPhysical) =>
          Some(PhysicalOp.Union(leftPhysical, rightPhysical))
        case _ => None
      (union, afterRight)
    // A typed distinct stores the kindless node over an element scan; the wide path refuses it,
    // like the kinded node it replaces. The typed route runs through [[typedColumnar]] before
    // this point.
    case Rel.Distinct(Rel.ElemScan(_)) => (None, sources)
    case Rel.Distinct(input) =>
      val (child, rest) = physical(input, sources)
      (child.flatMap(op => PlanSort(op)), rest)
    // A typed set op stores the kindless node over two element scans; the wide path refuses it,
    // like the kinded node it replaces. The typed route runs through the set-op dispatch of
    // DefaultExecutionService before this point.
    case Rel.Intersect(Rel.ElemScan(_), Rel.ElemScan(_), _) => (None, sources)
    case Rel.Intersect(left, right, all) =>
      val (leftOp, afterLeft) = physical(left, sources)
      val (rightOp, afterRight) = physical(right, afterLeft)
      val both = (leftOp, rightOp) match
        case (Some(leftPhysical), Some(rightPhysical)) =>
          PlanSort.intersect(leftPhysical, rightPhysical, all)
        case _ => None
      (both, afterRight)
    case Rel.Except(Rel.ElemScan(_), Rel.ElemScan(_), _) => (None, sources)
    case Rel.Except(left, right, all) =>
      val (leftOp, afterLeft) = physical(left, sources)
      val (rightOp, afterRight) = physical(right, afterLeft)
      val both = (leftOp, rightOp) match
        case (Some(leftPhysical), Some(rightPhysical)) =>
          PlanSort.except(leftPhysical, rightPhysical, all)
        case _ => None
      (both, afterRight)
    case Rel.Window(input, partitions, keys, calls, frame) =>
      val (child, rest) = physical(input, sources)
      (child.flatMap(op => PlanSort(op, partitions, keys, calls, frame)), rest)

  private def run(
      rel: Rel,
      sources: Vector[Plan[?]],
      query: QueryContext,
  ): (Seq[Partition[Row]], Vector[Plan[?]]) =
    val (op, rest) = physical(rel, sources)
    // A window with columnar execution off uses the same rank as a window that does not lower.
    val lowered =
      if query.conf.columnarExecution then op
      else
        rel match
          case Rel.Window(_, _, _, _, _) => None
          case _ => op
    lowered match
      case Some(tree) => (Executor.partitions(tree, query), rest)
      case None => fallback(rel, sources, query)

  private def fallback(
      rel: Rel,
      sources: Vector[Plan[?]],
      query: QueryContext,
  ): (Seq[Partition[Row]], Vector[Plan[?]]) = rel match
    case Rel.Scan(_, _) =>
      val source = sources.headOption.getOrElse(
        throw new IllegalArgumentException("rel scan has no source"),
      )
      (execute(wideSource(source), query), sources.drop(1))
    case Rel.Filter(input, column, compare) =>
      val (parts, rest) = run(input, sources, query)
      val kept = parts.iterator
        .flatMap(part => WidePack.rowsOf(part.data))
        .filter(row => row.cells.lift(column).exists(compare.matches))
        .toVector
      (Seq(Partition(kept)), rest)
    case Rel.Project(input, spec, None) if spec.forall(_._1.isInstanceOf[Expr.Col]) =>
      val ordinals = columnsOf(spec)
      WidePack.checked(ordinals)
      val (parts, rest) = run(input, sources, query)
      val projected = parts.map { part =>
        WidePack.keep(Partition(WidePack.rowsOf(part.data).toVector), ordinals)
      }
      (projected, rest)
    // Optimize can move a compute under a join, onto a side that only runs here.
    case Rel.Project(input, spec, None) =>
      val (parts, rest) = run(input, sources, query)
      if emptyParts(parts) then (Seq(Partition(Vector.empty[Row])), rest)
      else
        WidePack
          .fieldsFromParts(parts)
          .flatMap(fields => project(columnScan(parts, fields), spec)) match
          case Some(op) => (Executor.partitions(op, query), rest)
          case None => throw refused(rel)
    case Rel.Sort(_, _, Some(_)) =>
      throw refused(rel)
    case Rel.Sort(input, keys, None) =>
      val (parts, rest) = run(input, sources, query)
      val fields = WidePack.fieldsFromParts(parts).getOrElse {
        throw new IllegalArgumentException("rel sort has no schema")
      }
      val sorted = WideOrderSpill
        .sort(
          WideColumnSortOp(SortKey.pairs(keys), fields),
          parts,
          fields,
          query.conf,
          query.metrics,
          query.queryId,
        )
        .getOrElse {
          Seq(Partition(WideOrderSupport.sortRows(rowsOf(parts), SortKey.pairs(keys), fields)))
        }
      (sorted, rest)
    case Rel.Limit(input, count, skip) =>
      if count < 0 || skip < 0 then throw new IllegalArgumentException("limit is negative")
      val (parts, rest) = run(input, sources, query)
      val rows = rowsOf(parts)
      val end = math.min(rows.length.toLong, skip.toLong + count.toLong).toInt
      val kept = rows.slice(skip, end)
      (Seq(Partition(kept)), rest)
    case Rel.Join(_, _, _, _, _, _, place, _) if place != JoinPlace.Wide =>
      throw new IllegalArgumentException("typed join is not a wide rel")
    case Rel.Join(left, right, leftKey, rightKey, broadcast, outer, _, _) =>
      val (leftParts, afterLeft) = run(left, sources, query)
      val (rightParts, afterRight) = run(right, afterLeft, query)
      if !outer && (emptyParts(leftParts) || emptyParts(rightParts)) then
        (Seq(Partition(Vector.empty[Row])), afterRight)
      else if emptyParts(leftParts) && emptyParts(rightParts) then
        (Seq(Partition(Vector.empty[Row])), afterRight)
      else
        val joined = for {
          leftFields <- WidePack.fieldsFromParts(leftParts)
          rightFields <- WidePack.fieldsFromParts(rightParts)
        } yield {
          val leftScan = columnScan(leftParts, leftFields)
          val rightScan = columnScan(rightParts, rightFields)
          if keysOk(leftScan, rightScan, leftKey, rightKey) then
            Some(
              ColumnLower.lowerJoin(
                leftScan,
                rightScan,
                leftKey,
                rightKey,
                broadcast,
                outer,
              ),
            )
          else None
        }
        joined.flatten match
          case Some(op) => (Executor.partitions(op, query), afterRight)
          case None => throw refused(rel)
    case Rel.Aggregate(_, _, _, Some(_)) =>
      throw refused(rel)
    case Rel.Aggregate(input, keys, measures, None) =>
      val (parts, rest) = run(input, sources, query)
      if emptyParts(parts) then (Seq(Partition(Vector.empty[Row])), rest)
      else
        WidePack.fieldsFromParts(parts) match
          case Some(fields) =>
            ColumnLower.lowerGroup(columnScan(parts, fields), fields, keys, measures) match
              case Some(grouped) => (Executor.partitions(grouped, query), rest)
              case None =>
                WideGroupFold.refuseIllegal(fields, keys, measures)
                throw refused(rel)
          case None => throw refused(rel)
    case Rel.Distinct(Rel.ElemScan(_)) | Rel.Intersect(Rel.ElemScan(_), Rel.ElemScan(_), _) |
        Rel.Except(Rel.ElemScan(_), Rel.ElemScan(_), _) =>
      throw refused(rel)
    case Rel.Window(Rel.ElemScan(_), partitions, keys, calls, frame) =>
      val source = sources.headOption.getOrElse(
        throw new IllegalArgumentException("window has no source"),
      )
      val ranked = WindowRows.rank(
        execute(wideSource(source), query),
        partitions,
        keys,
        calls,
        frame,
      )
      (ranked, sources.drop(1))
    case Rel.Window(input, partitions, keys, calls, frame) =>
      val (parts, rest) = run(input, sources, query)
      (WindowRows.rank(parts, partitions, keys, calls, frame), rest)
    // A picked project is a typed keys or values. It is an element path, so the wide fallback
    // cannot run it. DefaultExecutionService intercepts it before this point.
    case Rel.Project(_, _, Some(_)) =>
      throw new IllegalArgumentException("a picked project is an element path, not a wide rel")
    case _ =>
      throw refused(rel)

  private def filter(
      child: PhysicalOp,
      column: Int,
      compare: ColumnCompare,
  ): Option[PhysicalOp] =
    WideLowering.fieldsOf(child) match
      case Some(fields) if fields.lift(column).exists(field => compare.allows(field.kind)) =>
        Some(PhysicalOp.WideFilter(child, column, compare))
      case _ => None

  /** A project whose trees apply to the child's columns and whose select is legal. */
  private def project(child: PhysicalOp, spec: Vector[(Expr, String)]): Option[PhysicalOp] =
    WideLowering
      .fieldsOf(child)
      .flatMap(fields => Executor.projectSteps(fields, spec))
      .map((steps, fields) => PhysicalOp.WideProject(child, steps, fields))
    // A spec that is one opaque closure over the element itself is not a field project; the
    // element run arm in `physical` lowers that chain.

  /**
   * The element steps a rel node names, innermost first, when the run ends at an element scan.
   * [[scala.None]] means the node belongs to another stage: a wide source has no element chain,
   * and a project that reads a column other than the element itself is a column spec.
   */
  private def elementRun(rel: Rel): Option[(Rel, List[PlanNarrow.ElementStep])] =
    walk(rel, Nil)

  /**
   * The walk sees the outer node first. Prepending puts each inner step in front, so the list is
   * source order when the scan is reached.
   */
  private def walk(
      rel: Rel,
      steps: List[PlanNarrow.ElementStep],
  ): Option[(Rel, List[PlanNarrow.ElementStep])] = rel match
    case scan: Rel.ElemScan => Some((scan, steps))
    case Rel.FilterOpaque(input, fn, None) =>
      walk(input, PlanNarrow.ElementStep.Filter(fn) :: steps)
    case Rel.Project(input, spec, None) =>
      elementStep(spec).flatMap(step => walk(input, step :: steps))
    case _ => None

  /**
   * A project carried as one typed closure over the element itself — the shape an element `map`
   * emits.
   */
  private def elementStep(spec: Vector[(Expr, String)]): Option[PlanNarrow.ElementStep] =
    spec match
      case Vector((Expr.Opaque(fn, inputs, _, _), _)) if inputs == Vector(Expr.Col(0)) =>
        Some(PlanNarrow.ElementStep.Project(fn))
      case _ => None

  private def columnsOf(spec: Vector[(Expr, String)]): Vector[(Int, String)] =
    spec.collect { case (Expr.Col(o), name) => o -> name }

  private object belowJoin extends GroupBelowJoin.Lower:
    def project(child: PhysicalOp, spec: Vector[(Expr, String)]): Option[PhysicalOp] =
      PhysicalPlanner.project(child, spec)
    def group(
        child: PhysicalOp,
        keys: Vector[Int],
        measures: Vector[Measure],
    ): Option[PhysicalOp] = PhysicalPlanner.group(child, keys, measures)

  private def group(
      child: PhysicalOp,
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Option[PhysicalOp] =
    WideLowering.fieldsOf(child) match
      case Some(fields) if fields.isEmpty && emptyScan(child) => Some(child)
      case Some(fields) => ColumnLower.lowerGroup(child, fields, keys, measures)
      case None if emptyScan(child) => Some(child)
      case None => None

  /**
   * The keys or values pick over a typed count that lowered to the SQL grouped-count operator. The
   * binder does not tag a wide group, so [[PlanAggregate.project]] declines it; the pick is the
   * ordinal of the pair columns the bridge publishes, and only a [[CountByGroup]] group is.
   */
  private def countPickProjection(
      source: Plan[?],
      ordinal: Int,
      lowerChild: Plan[?] => Option[PhysicalOp],
  ): Option[PhysicalOp] =
    source match
      case Plan.RelOp(Rel.Aggregate(Rel.ElemScan(_), Vector(0), _, None), Vector(_)) =>
        lowerChild(source).flatMap {
          case group: PhysicalOp.WideGroup if CountByGroup.decodes(group) =>
            Some(PhysicalOp.Column(group, ordinal))
          case _ => None
        }
      case _ => None

  private def sort(child: PhysicalOp, keys: Vector[SortKey]): Option[PhysicalOp] =
    WideLowering.fieldsOf(child) match
      case Some(fields) if keys.nonEmpty && keys.forall(key => sortable(fields, key.ordinal)) =>
        Some(PhysicalOp.WideSort(child, keys))
      case _ => None

  private def limit(child: PhysicalOp, count: Int, skip: Int): Option[PhysicalOp] =
    if count < 0 || skip < 0 then None
    else Some(PhysicalOp.WideLimit(child, count, skip))

  private def keysOk(
      left: PhysicalOp,
      right: PhysicalOp,
      leftKey: JoinKey,
      rightKey: JoinKey,
  ): Boolean =
    (WideLowering.fieldsOf(left), WideLowering.fieldsOf(right)) match
      case (Some(leftFields), Some(rightFields)) =>
        WideLowering.keysMatch(leftFields, rightFields, leftKey.ordinal, rightKey.ordinal) &&
        (leftKey.more.isEmpty && rightKey.more.isEmpty ||
          together(leftFields, rightFields, leftKey, rightKey))
      case _ => false

  private def together(
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      leftKey: JoinKey,
      rightKey: JoinKey,
  ): Boolean =
    leftKey.more.size == rightKey.more.size &&
      (leftKey.ordinal +: leftKey.more).zip(rightKey.ordinal +: rightKey.more).forall { (l, r) =>
        leftFields.lift(l).exists { field =>
          rightFields.lift(r).exists(other => JoinKey.together(field.kind, other.kind))
        }
      }

  private def sameWideSchema(left: PhysicalOp, right: PhysicalOp): Boolean =
    (WideLowering.fieldsOf(left), WideLowering.fieldsOf(right)) match
      case (Some(leftFields), Some(rightFields)) => Schema.same(leftFields, rightFields)
      case _ => false

  private def sortable(fields: Vector[ColumnField], ordinal: Int): Boolean =
    fields.lift(ordinal).exists { field =>
      field.kind match
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Utf8 |
            ColumnKind.Decimal(_, _) | ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time |
            ColumnKind.Binary | ColumnKind.Uuid =>
          true
        case _ => false
    }

  private def columnScan(parts: Seq[Partition[?]], fields: Vector[ColumnField]): PhysicalOp =
    val rows = rowsOf(parts)
    val table =
      if WidePack.unique(fields) then WidePack.toColumns(rows, fields)
      else WidePack.packed(rows, fields)
    PhysicalOp.Scan(PhysicalOp.Kind.Columns, Seq(Partition(table)))

  private def emptyScan(op: PhysicalOp): Boolean = op match
    case PhysicalOp.Scan(_, parts) => emptyParts(parts)
    case _ => false

  private def emptyParts(parts: Seq[Partition[?]]): Boolean = parts match
    case _: StreamedPartitions => false
    case _ => parts.forall(part => !part.data.iterator.hasNext)

  private def rowsOf(parts: Seq[Partition[?]]): Vector[Row] =
    parts.iterator.flatMap(part => WidePack.rowsOf(part.data)).toVector

  private def refused(rel: Rel): IllegalArgumentException =
    new IllegalArgumentException(
      s"${rel.getClass.getSimpleName} could not be lowered onto Executor",
    )

  /**
   * The wide source behind a scan. A typed element chain always lowers to a pipeline, so a row
   * walk only ever gets a wide source; a typed scan that does not lower is refused before this
   * point.
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def wideSource(source: Plan[?]): Plan[Row] =
    source.asInstanceOf[Plan[Row]]

  private def execute(plan: Plan[Row], query: QueryContext): Seq[Partition[Row]] =
    ExecutionService.get match
      case svc: DefaultExecutionService =>
        svc.executePartitions(plan, query)
      case other =>
        throw new IllegalStateException(
          s"rel stage requires DefaultExecutionService, found ${other.getClass.getSimpleName}",
        )

  /**
   * Lower `plan` when a parent can wrap it. [[PlanSort.acceptsAsChild]] refuses a sort, so this
   * does not wrap one. [[filterOverKeySort]] is the exception for one filter over an int, long, or
   * string key sort, and only when that key column is fully present. A join, aggregate, or
   * projection above a sort stays on the row path.
   */
  private def lowerChild(plan: Plan[?]): Option[PhysicalOp] =
    lowerPlan(plan).filter(PlanSort.acceptsAsChild)

  /**
   * A set op over a join sum stays on the row path. The sum stores a column form whose wide output
   * `(k, count, sum)` is not the plan's `(Int, Long)` element, so a lowered set op would decode
   * wide rows as the element.
   */
  private def setOpChildren(left: Plan[?], right: Plan[?]): Boolean =
    !JoinedSum.matches(left) && !JoinedSum.matches(right)

  private def lowerPlanNode(plan: Plan[?]): Option[PhysicalOp] = plan match
    // A typed union stores the kindless node over two element scans, the shape SQL writes for
    // UNION ALL. A wide union keeps wide rel inputs and lowers through [[PhysicalPlanner]].
    case Plan.RelOp(Rel.Union(Rel.ElemScan(_), Rel.ElemScan(_)), Vector(left, right)) =>
      // A key map can still hold a null key. Union would publish it, and the pair decoder
      // rejects a clear bit. That shape stays on the row path. A join sum stores a column form
      // whose wide output is not the plan's element, so a union above it stays on the row path.
      PlanSort
        .lower(left, right, lowerChild)
        .filterNot(MapIntKey.inTree)
        .filter(_ => setOpChildren(left, right))
    // A typed distinct stores the kindless node SQL writes for SELECT DISTINCT, over an element
    // scan. A wide distinct keeps wide rel inputs and lowers through [[PhysicalPlanner]].
    case Plan.RelOp(Rel.Distinct(Rel.ElemScan(_)), Vector(source)) =>
      lowerChild(source).flatMap(PlanSort.apply)
    // A typed set op stores the kindless node over two element scans. A wide set op keeps wide
    // rel inputs and lowers through [[PhysicalPlanner]].
    case Plan.RelOp(Rel.Intersect(Rel.ElemScan(_), Rel.ElemScan(_), all), Vector(left, right)) =>
      (lowerChild(left), lowerChild(right)) match
        case (Some(leftOp), Some(rightOp)) if setOpChildren(left, right) =>
          PlanSort.intersect(leftOp, rightOp, all)
        case _ => None
    case Plan.RelOp(Rel.Except(Rel.ElemScan(_), Rel.ElemScan(_), all), Vector(left, right)) =>
      (lowerChild(left), lowerChild(right)) match
        case (Some(leftOp), Some(rightOp)) if setOpChildren(left, right) =>
          PlanSort.except(leftOp, rightOp, all)
        case _ => None
    case plan if PlanJoin.isJoin(plan) => PlanJoin.lower(plan, lowerChild)
    case Plan.RelOp(Rel.Sort(_, _, Some(kind)), Vector(source)) =>
      PlanSort.lowerKind(kind, source, lowerPlan)
    case Plan.RelOp(
          Rel.Aggregate(Rel.ElemScan(_), Vector(0), measures, None),
          Vector(source),
        ) =>
      // A typed count, count-sum, min, or max is the kindless group SQL writes for count(*),
      // count(*), sum(v), or a grouped min or max. Over an int or long pair stack all of them
      // lower through the same arm SQL uses: the pair fields, then [[ColumnLower.lowerGroup]]
      // with the plan's own keys and measures, so the kernel the SQL grouped count, grouped
      // count-sum, grouped min, or grouped max runs. A count-sum bundle also reaches an int-long
      // or a string stack — [[CountSumByGroup.pairFields]] witnesses the widened pair fields and
      // the string pair fields — while a count or an extremum over one keeps the row path, like
      // they always did. A count-sum over a stack only [[PlanAggregate.groupChild]] lowers —
      // slot filters above one map — takes the peeled child into the same group. A count keeps
      // the typed count path, including a stack only [[PlanAggregate.admit]] lowers, so the
      // fallback stays outside the child's `flatMap`; a typed extremum over such a child keeps
      // the row path, like the typed extremum always did.
      val summed = measures == Vector(Measure.Sum(1), Measure.Min(1), Measure.Max(1))
      val fieldsOf: PhysicalOp => Option[Vector[ColumnField]] =
        if summed then CountSumByGroup.pairFields else CountByGroup.pairFields
      val group = (child: PhysicalOp) =>
        fieldsOf(child)
          .flatMap(fields => ColumnLower.lowerGroup(child, fields, Vector(0), measures))
      val lowered = lowerChild(source).flatMap(group)
      measures match
        case Vector(Measure.Min(_)) | Vector(Measure.Max(_)) => lowered
        case _ =>
          lowered
            .orElse(
              if summed then PlanAggregate.groupChild(source, lowerChild).flatMap(group)
              else None,
            )
            .orElse(if summed then None else PlanAggregate.planCount(source, lowerChild))
    case Plan.RelOp(Rel.Aggregate(_, _, _, Some(kind)), Vector(source)) =>
      kind match
        case AggKind.GroupByKey =>
          lowerChild(source).flatMap(PlanAggregate.group)
        case AggKind.ReduceByKey(fn) =>
          PlanAggregate.planReduce(source, fn, lowerChild)
        // A kinded string count-sum does not lower: no plan carries one any more, the typed
        // string count-sum being the kindless group above. The same goes for a kinded int-long
        // count-sum, a kinded long count-sum, and a kinded count. The AggKind.CountByKey case
        // only exists as the physical tag PlanAggregate and PlanJoin build for the string,
        // int-long, boxed, and join families.
        case _ => None
    case Plan.RelOp(Rel.FilterOpaque(_, predicate, Some(pick)), Vector(source)) =>
      lowerChild(source).flatMap(op => PlanNarrow.slotFilter(op, pick, predicate))
    case Plan.RelOp(
          Rel.Project(_, Vector((Expr.Opaque(fn, _, _, _), _)), Some(ColumnPick.Value)),
          Vector(source),
        ) =>
      PlanNarrow.mapValuesPlan(source, lowerChild, fn)
    case Plan.RelOp(
          Rel.Project(_, Vector((Expr.Opaque(fn, _, _, _), _)), Some(ColumnPick.Key)),
          Vector(source),
        ) =>
      PlanNarrow.mapIntKeyPlan(source, lowerChild, fn)
    case Plan.RelOp(Rel.Project(_, _, Some(ColumnPick.Key)), Vector(grouped)) =>
      grouped match
        case Plan.RelOp(Rel.Aggregate(_, _, _, Some(AggKind.GroupByKey)), Vector(source)) =>
          PlanAggregate.groupKeys(source, lowerChild)
        case source =>
          PlanAggregate
            .project(source, 0, lowerChild)
            .orElse(countPickProjection(source, 0, lowerChild))
    case Plan.RelOp(Rel.Project(_, _, Some(ColumnPick.Value)), Vector(source)) =>
      PlanAggregate
        .project(source, 1, lowerChild)
        .orElse(countPickProjection(source, 1, lowerChild))
    case plan if JoinedSum.matches(plan) => JoinedSum.lower(plan, lowerPlan)
    case Plan.RelOp(rel, sources) if sources.nonEmpty =>
      val (op, rest) = PhysicalPlanner.physical(rel, sources)
      if rest.nonEmpty then None else op
    case _: Plan.RelOp[?] => None
    case other => PlanNarrow.lower(other)

  /**
   * Runs `body` with `query` visible to [[batchSize]], [[parallelism]], and [[shuffleWidth]], and
   * with [[MorselScheduler]] object methods bound to [[QueryContext.morsels]]. Layout and kernel
   * helpers still take `Plan => Option[PhysicalOp]`, so the active query is scoped here rather
   * than added to that function type. Nested calls restore the previous query and executor.
   * Outside this scope those helpers read `EngineConfig.get`, and morsel work uses the process
   * compatibility pool, which is what tests and benches that call them directly expect.
   */
  private[execution] def inQuery[A](query: QueryContext)(body: => A): A =
    MorselScheduler.using(query.morsels) {
      val previous = activeQuery.get()
      activeQuery.set(query)
      try QueryContext.withMetrics(query)(body)
      finally
        if previous == null then activeQuery.remove() else activeQuery.set(previous)
    }

  private val activeQuery = new ThreadLocal[QueryContext]

  private[execution] def activeQueryContext: QueryContext =
    val query = activeQuery.get()
    if query == null then QueryContext.compatibility else query

  private[execution] def activeConf: EngineConfig =
    activeQueryContext.conf

  private[execution] def batchSize: Int =
    val size = activeConf.columnarBatchSize
    require(size > 0, s"columnar batch size must be positive, got $size")
    size

  private[execution] def parallelism: Int =
    val workers = activeConf.threadPoolSize
    require(workers > 0, s"thread pool size must be positive, got $workers")
    workers

  /**
   * Shuffle width of the query currently inside [[PhysicalPlanner.lower]] or a try-path. Outside
   * that scope this is `EngineConfig.get.defaultPartitions`.
   */
  private[execution] def shuffleWidth: Int =
    val width = activeConf.defaultPartitions
    require(width > 0, s"shuffle partitions must be positive, got $width")
    width

  /**
   * Layout of an accepted plan, without running it. A plan is accepted when [[lower]] returns a
   * physical tree and that tree's layout is valid. `None` means the plan is not accepted, which is
   * the row path. There is no second layout source. A string filter or map reports
   * [[Layout.Utf8Dict]]. An int, long, boolean, double, or int-pair plan reports
   * [[Layout.Columnar]]. A long-pair plan reports that layout too. An `(Int, Int)` pair map whose
   * function declares `apply(Tuple2): Tuple2` is accepted and stays [[PhysicalOp.Kind.Pairs]]. A
   * `(Long, Long)` map with that witness is a project and stays [[PhysicalOp.Kind.LongPairs]]. A
   * `(String, Int)` map with that witness is a project and stays [[PhysicalOp.Kind.StringPairs]].
   * The child kind selects the cell. One key or value filter above one string-pair project, on a
   * scan or a string-pair filter stack, lowers. The same slot above one long-pair project, on a
   * scan or a long-pair filter stack, lowers. A second slot, a whole-row filter, and a second map
   * stay `None`. Erasure also accepts `(Long, Int)`; the int-pair kernel declines that cell, a
   * long-pair project declines a cell that is not a long, and a string-pair project declines a
   * cell that is not a string or an int.
   */
  def partitioning[A](plan: Plan[A]): Option[PartitioningInfo] =
    partitioning(plan, QueryContext.compatibility)

  def partitioning[A](
      plan: Plan[A],
      query: QueryContext,
  ): Option[PartitioningInfo] =
    inQuery(query) {
      accepted(plan, query).map(PlanInfo.infoOf)
    }

  /**
   * The physical tree for `plan`, without running it. `None` means the row path, including an
   * element chain whose project does not declare the column's type. An int join lowers when its
   * hint is absent, shuffle-hash, or broadcast. A `(Long, Long)` inner join lowers for an absent
   * hint or a shuffle-hash hint to a [[com.ewoodbury.scarlet.execution.PhysicalOp.TypedJoin]] with
   * the `LongHashJoin` choice, for an explicit broadcast hint to the same node with the
   * `LongBroadcastJoin` choice, and for an explicit sort-merge hint to the same node with the
   * `LongSortMergeJoin` choice. The broadcast node builds the right side and probes the left in
   * place. A null key is dropped. A null value stays a clear validity bit and `tryRun` keeps the
   * matched row. It is not an absence bit. An over-budget broadcast build throws. The sort-merge
   * node runs in memory. With spill on, a partition whose present-key estimate is above
   * `spillBudgetBytes` throws and writes nothing. A long outer join lowers for an absent hint,
   * shuffle-hash, broadcast, or sort-merge. A `(String, Int)` inner join lowers for an absent or
   * shuffle-hash hint to [[com.ewoodbury.scarlet.execution.PhysicalOp.TypedJoin]] with the
   * `StringHashJoin` choice, and for broadcast to the same node with the `StringBroadcastJoin`
   * choice. That node builds the right side and probes the left in place. A null key is dropped. A
   * null value stays a clear validity bit and `tryRun` keeps the matched row. It is not an absence
   * bit. A shuffle-hash key or value filter scatters the survivor index and does not compact. An
   * over-budget shuffle bucket spills when `spillEnabled` is on. The estimate includes the
   * dictionary. An over-budget broadcast build throws and writes nothing. An explicit sort-merge
   * hint lowers to the same node with the `StringSortMergeJoin` choice. Both sides are exchanged
   * on `String.hashCode`. A null key is dropped. Comparison is `String.compareTo` on the
   * dictionary-decoded key. The join runs in memory. With spill on, a partition whose present-key
   * estimate, including the dictionary, is above `spillBudgetBytes` throws and writes nothing.
   * String outer joins lower for an absent hint, shuffle-hash, broadcast, or sort-merge. Hash and
   * broadcast do not spill. Sort-merge throws instead of spilling. Layout is
   * [[Layout.StringTriple]]. An explicit sort-merge hint on int pairs lowers to
   * [[com.ewoodbury.scarlet.execution.PhysicalOp.TypedJoin]] with the `SortMergeJoin` choice. The
   * same hint on long pairs lowers to the same node with the `LongSortMergeJoin` choice. A left,
   * right, or full outer sort-merge hint lowers to the matching node. Any other sort-merge returns
   * `None`. A left, right, or full outer join on int pairs lowers for a broadcast, shuffle-hash,
   * absent, or sort-merge hint. An absent hint uses the shuffle-hash op. On a right outer join the
   * left input is the build and the right input is the probe. A null value on an int shuffle-hash,
   * broadcast, or sort-merge outer join, left, right, or full, stays a clear validity bit and
   * `tryRun` keeps the row. A null value on a long or string outer join makes `tryRun` return
   * `None`. [[PlanSort]] accepts an int, long, or string key sort of a scan, or of filters over
   * that scan. One int-pair project, or one [[PhysicalOp.MapKey]], on that scan or filter stack,
   * or one key or value filter immediately above that map, lowers under
   * [[com.ewoodbury.scarlet.core.internal.SortKind.IntKey]]. The function is not read. A null
   * input key stays null, is not passed to the key function or a key predicate, and orders as
   * zero. [[com.ewoodbury.scarlet.columnar.internal.RankSplit]] sorts the published pairs. One
   * long-pair project lowers under [[com.ewoodbury.scarlet.core.internal.SortKind.LongKey]]. One
   * string-pair project lowers under [[com.ewoodbury.scarlet.core.internal.SortKind.StringKey]].
   * One key or value filter immediately above that int, long, or string project lowers too.
   * Neither function is read. A second slot or a whole-row filter above the key map, `mapValues`,
   * a second map, a second slot or a whole-row filter above the long project, a second slot, a
   * whole-row filter above the string project, and every other map, aggregate, or join under a
   * sort stay on the row path. One [[PhysicalOp.MapKey]] on a scan or an int-pair filter stack, or
   * one key or value filter immediately above that map, lowers under
   * [[com.ewoodbury.scarlet.core.internal.SortKind.IntValueDesc]]. A second slot and a whole-row
   * filter stay on the row path. One filter above an int, long, or string key sort lowers to
   * [[PhysicalOp.Filter]] on [[PhysicalOp.Slot.Row]] around that sort, and only for a fully
   * present key column. The pair-row filter drops a null key while the row path keeps it. The sort
   * is [[PlanSort.lowerInt]], [[PlanSort.lowerLong]], or [[PlanSort.lowerString]], not
   * [[lowerChild]]. [[PlanSort.acceptsAsChild]] stays false, so a null key, a second filter, a key
   * or value filter above the sort, and every other parent stay on the row path. A slot filter
   * sorts the survivor index. Over the budget, with spill on, that index is spilled. A long-pair
   * row filter and a whole-row string filter sort that index too. A long sort spills when
   * `spillEnabled` is on and the retained estimate exceeds `spillBudgetBytes`. The physical op
   * stays `SortByLongKey`. A string sort spills on that same budget. The physical op stays
   * `SortByStringKey`. At or under the budget, and whenever spill is off, the split stays in
   * memory and writes nothing. One map directly above an int, string, or long `groupByKey` lowers
   * to [[PhysicalOp.Agg]] with the `GroupedDecode` form. The group runs once.
   * [[RunNarrow.decodeFor]] yields `(K, Iterable[V])` and the logical function runs on those rows.
   * The function is not inspected. `values`, `take`, a second map, and a filter above that map
   * stay on the row path. Int, long, and string `keys` stay a distinct-key scan. [[partitioning]]
   * and `tryRun` follow a refusal. They also drop a lowered tree whose layout is invalid.
   * `EngineConfig.traceLowering` prints one line when this returns `None`. The flag is off by
   * default, and the line is not built then.
   */
  def lower(plan: Plan[?]): Option[PhysicalOp] =
    lower(plan, QueryContext.compatibility)

  def lower(plan: Plan[?], query: QueryContext): Option[PhysicalOp] =
    inQuery(query) {
      val conf = query.conf
      if (!conf.columnarExecution) then None
      else if (!conf.traceLowering) then lowerPlan(plan)
      else LoweringTrace.traced(plan)(lowerPlan)
    }

  /**
   * Pair filters and pair maps above `base`, in source order. A filter prefix is
   * [[PredicatePlan.pairKeeps]]: one [[PredicatePlan.compile]], then [[PredicatePlan.pairSteps]].
   * The map arm is cast here and called later, during the aggregate scan. A function that is not
   * `(Int, Int)` throws [[ColumnarFallback]] when the scan unboxes it. [[lower]] does not use this
   * peel.
   */
  private[execution] def peelPairOps(plan: Plan[?]): (Plan[?], List[PairStep]) =
    @tailrec
    def collect(current: Plan[?], steps: List[PairStep]): (Plan[?], List[PairStep]) =
      current match
        case Plan.FilterOp(_, _) | Plan.RelOp(Rel.FilterOpaque(_, _, Some(_)), _) =>
          val (child, kept) = PredicatePlan.pairKeeps(current)
          collect(child, kept.toList ++ steps)
        case Plan.MapOp(source, mapper) =>
          val project = mapper.asInstanceOf[((Int, Int)) => (Int, Int)]
          val step = PairStep.MapPair((key, value) => project((key, value)))
          collect(source, step :: steps)
        case _ => (current, steps)

    collect(plan, Nil)

  /**
   * Structural peel label of the pair steps above a grouped int-pair source. Not an action shape,
   * not a [[com.ewoodbury.scarlet.core.internal.Plan]] node, and not a [[PhysicalOp]]. `None`
   * means the plan is not that peel: columnar execution is off, or the base is not a grouped pair
   * source. An int-pair source is `GroupedSum(Scan)`. Pair filters and a pair map wrap it, in
   * source order, as `FilterRow`, `FilterKey`, `FilterValue`, or `MapPair`. The peel runs a map
   * that stays `(Int, Int)`. A type-changing pair map keeps this peel label, and its run returns
   * `None`.
   */
  def groupedSumPeel(plan: Plan[?]): Option[String] =
    groupedSumPeel(plan, QueryContext.compatibility)

  def groupedSumPeel(plan: Plan[?], query: QueryContext): Option[String] =
    GroupedSumPeel.of(plan, query)

  /**
   * True when grouped sum can read `source` as int pairs. [[PlanNarrow.classify]] requires two
   * `Int` cells, so a leading null is not a pair and the encode never runs. A 2-tuple whose cells
   * are `Int` or null is still a pair. The boxed scan keeps that null absent for grouped sum and
   * for the other actions that encode the same source.
   */
  private[execution] def groupedPairSource(source: Plan.Source[?]): Boolean =
    PlanNarrow.classify(source).contains(PhysicalOp.Kind.Pairs) || nullablePairWitness(source)

  private def nullablePairWitness(source: Plan.Source[?]): Boolean =
    source.partitions match
      case _: StreamedPartitions => false
      case _ =>
        val values = source.partitions.iterator.flatMap(_.data.iterator)
        source.descriptor match
          case Plan.SourceDescriptor.Unknown =>
            values.nextOption().exists(IntPairCells.isNullablePair)
          case Plan.SourceDescriptor.Pairs =>
            values.nextOption() match
              case None => false
              case Some(first) =>
                IntPairCells.isNullablePair(first) && values.forall(IntPairCells.isNullablePair)
          case Plan.SourceDescriptor.Ints | Plan.SourceDescriptor.Longs |
              Plan.SourceDescriptor.Doubles | Plan.SourceDescriptor.Bools |
              Plan.SourceDescriptor.Strings | Plan.SourceDescriptor.LongPairs |
              Plan.SourceDescriptor.Float32s | Plan.SourceDescriptor.Columns =>
            false

  private[execution] def accepted(
      plan: Plan[?],
      query: QueryContext,
  ): Option[PhysicalOp] =
    lower(plan, query).filter(op => PlanInfo.infoOf(op).invalidReason.isEmpty)

  /**
   * Partition count when `op` keeps input order and the input partition count. `None` is an
   * exchange, aggregate, join, or key sort. A sort's output width is the shuffle width, so take
   * runs the whole sort instead of reading one input partition. A `(Long, Long)` scan keeps its
   * partitions, and `take` decodes that prefix. `take` must not read one partition of a wide op
   * and present it as the result.
   */
  private def lowerPlan(plan: Plan[?]): Option[PhysicalOp] =
    val (peeled, steps) = PlanNarrow.elementSteps(plan, Int.MaxValue)
    // A map or filter peels off a typed aggregate or a typed sort and leaves the rel as the base.
    steps match
      case Nil => lowerPlanNode(peeled)
      case List(ElementStep.Filter(predicate)) =>
        filterOverKeySort(peeled, predicate).orElse(lowerSteps(peeled, steps))
      case List(ElementStep.Project(_)) =>
        GroupedDecode.lower(peeled, lowerPlanNode).orElse(lowerSteps(peeled, steps))
      case _ => lowerSteps(peeled, steps)

  /**
   * One row filter whose base is an int, long, or string key sort. The shape is admitted only for
   * a fully present key column, because the pair-row filter drops a null key while the row path
   * keeps it. The sort is [[PlanSort.lowerInt]], [[PlanSort.lowerLong]], or
   * [[PlanSort.lowerString]], not [[lowerChild]]. A null key, a stack of two, a slot filter, and
   * every non-sort base return `None` or use [[lowerSteps]].
   */
  private def filterOverKeySort(base: Plan[?], predicate: AnyRef): Option[PhysicalOp] = base match
    case Plan.RelOp(Rel.Sort(_, _, Some(kind)), Vector(source)) if keySortPresent(kind, source) =>
      PlanSort
        .lowerKind(kind, source, lowerPlan)
        .flatMap(PlanNarrow.fixedFilter(_, PhysicalOp.Slot.Row, predicate))
    case _ => None

  /** One row filter is admitted over an int, long, or string key sort with a present key. */
  private def keySortPresent(kind: SortKind, source: Plan[?]): Boolean = kind match
    case SortKind.IntKey => presentSortKey(source, PhysicalOp.Kind.Pairs)
    case SortKind.LongKey => presentSortKey(source, PhysicalOp.Kind.LongPairs)
    case SortKind.StringKey => presentSortKey(source, PhysicalOp.Kind.StringPairs)
    case SortKind.IntValueDesc | SortKind.LongValueDesc | SortKind.StringValueDesc |
        SortKind.IntLongKey | SortKind.IntLongValueDesc =>
      false

  /**
   * True when every pair under `plan` has a present key of `kind`. A filter does not invent a key,
   * so the scan is the witness. An owned int-pair or long-pair array has no null. An unknown scan
   * is checked row by row, the same walk as [[nullablePairWitness]] on the strict side. A string
   * pair has no owned descriptor. A null key is false. A map under the sort is false.
   */
  private def presentSortKey(plan: Plan[?], kind: PhysicalOp.Kind): Boolean = plan match
    case source: Plan.Source[_] =>
      if (!PlanNarrow.classify(source).contains(kind)) then false
      else presentSourceKey(source, kind)
    case Plan.FilterOp(child, _) => presentSortKey(child, kind)
    case Plan.RelOp(Rel.FilterOpaque(_, _, Some(_)), Vector(child)) =>
      presentSortKey(child, kind)
    case _ => false

  private def presentSourceKey(source: Plan.Source[?], kind: PhysicalOp.Kind): Boolean =
    (kind, source.descriptor) match
      case (PhysicalOp.Kind.Pairs, Plan.SourceDescriptor.Pairs) => true
      case (PhysicalOp.Kind.LongPairs, Plan.SourceDescriptor.LongPairs) => true
      case (_, Plan.SourceDescriptor.Unknown) =>
        source.partitions.iterator.flatMap(_.data.iterator).forall(presentKeyRow(_, kind))
      case _ => false

  private def presentKeyRow(row: Any, kind: PhysicalOp.Kind): Boolean = kind match
    case PhysicalOp.Kind.Pairs => IntPairCells.presentKey(row)
    case PhysicalOp.Kind.LongPairs => presentLongKey(row)
    case PhysicalOp.Kind.StringPairs => StringPairPlan.presentKey(row)
    case _ => false

  /** True when the key cell is a `Long`. A null key, or a non-pair, is false. */
  private def presentLongKey(row: Any): Boolean = row match
    case pair: Tuple2[?, ?] =>
      pair.productElement(0) match
        case _: Long => true
        case _ => false
    case _ => false

  private def lowerSteps(base: Plan[?], steps: List[ElementStep]): Option[PhysicalOp] =
    lowerChild(base).flatMap(child => PlanNarrow.lowerElementSteps(child, steps))
