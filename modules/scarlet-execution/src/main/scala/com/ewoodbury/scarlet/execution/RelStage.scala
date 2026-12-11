package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*

/**
 * Lowers one [[Rel]] and its scans straight into [[ColumnStage]].
 *
 * There is no wide-plan node between the relation and the physical stage. A compare, sort, or
 * project the stage does not accept is finished from the child's rows. A scan schema that
 * disagrees with its source is refused.
 */
private[execution] object RelStage:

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
      case Rel.FilterOpaque(input, fn) =>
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
  ): Seq[Partition[WideRow]] =
    val (parts, rest) = run(rel, sources, query)
    if rest.nonEmpty then throw new IllegalArgumentException("rel left unused sources")
    parts

  def rowCount(rel: Rel, sources: Vector[Plan[?]], query: QueryContext): Long =
    val (op, rest) = physical(rel, sources)
    if rest.nonEmpty then throw new IllegalArgumentException("rel left unused sources")
    op match
      case Some(lowered) => ColumnStage.rowCount(lowered, query)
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
        case scan: Plan.Source[?]
            if ScanLowering.classify(scan).contains(PhysicalOp.Kind.Columns) =>
          Some(PhysicalOp.Scan(PhysicalOp.Kind.Columns, scan.partitions))
        case _ => None
      (op, sources.drop(1))
    case Rel.ElemScan(_) =>
      val source = sources.headOption.getOrElse(
        throw new IllegalArgumentException("element rel scan has no source"),
      )
      val op = source match
        case scan: Plan.Source[?] =>
          ScanLowering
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
    case rel @ (Rel.FilterOpaque(_, _) | Rel.Project(_, _, None)) if elementRun(rel).isDefined =>
      val (base, steps) = elementRun(rel).getOrElse(
        throw new IllegalArgumentException("an element run has no base"),
      )
      val (child, rest) = physical(base, sources)
      (child.flatMap(op => ColumnarPlanner.elementChain(op, steps)), rest)
    // A closure filter over anything but an element scan has no element chain to join; the row
    // path finishes the node.
    case Rel.FilterOpaque(_, _) => (None, sources)
    case Rel.Project(_, _, Some(_)) => (None, sources)
    case Rel.Project(input, spec, None) =>
      val (child, rest) = physical(input, sources)
      (child.flatMap(op => project(op, spec)), rest)
    case Rel.Aggregate(_, _, _, Some(_)) => (None, sources)
    case Rel.Aggregate(input, keys, measures, None) =>
      val (child, rest) = physical(input, sources)
      (child.flatMap(op => group(op, keys, measures)), rest)
    case Rel.Sort(_, _, Some(_)) => (None, sources)
    case Rel.Sort(input, keys, None) =>
      val (child, rest) = physical(input, sources)
      (child.flatMap(op => sort(op, keys)), rest)
    case Rel.Limit(input, count, skip) =>
      val (child, rest) = physical(input, sources)
      (child.flatMap(op => limit(op, count, skip)), rest)
    case Rel.Join(_, _, _, _, _, _, place, _) if place != JoinPlace.Wide =>
      (None, sources)
    case Rel.Join(left, right, leftKey, rightKey, broadcast, outer, _, _) =>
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
    case Rel.Union(_, _, Some(_)) => (None, sources)
    case Rel.Union(left, right, None) =>
      val (leftOp, afterLeft) = physical(left, sources)
      val (rightOp, afterRight) = physical(right, afterLeft)
      val union = (leftOp, rightOp) match
        case (Some(leftPhysical), Some(rightPhysical))
            if sameWideSchema(leftPhysical, rightPhysical) =>
          Some(PhysicalOp.Union(leftPhysical, rightPhysical))
        case _ => None
      (union, afterRight)
    case Rel.Distinct(_, Some(_)) => (None, sources)
    case Rel.Distinct(input, None) =>
      val (child, rest) = physical(input, sources)
      (child.flatMap(op => DistinctLowering(op)), rest)
    case Rel.Intersect(_, _, _, Some(_)) => (None, sources)
    case Rel.Intersect(left, right, all, None) =>
      val (leftOp, afterLeft) = physical(left, sources)
      val (rightOp, afterRight) = physical(right, afterLeft)
      val both = (leftOp, rightOp) match
        case (Some(leftPhysical), Some(rightPhysical)) =>
          SetOpLowering.intersect(leftPhysical, rightPhysical, all)
        case _ => None
      (both, afterRight)
    case Rel.Except(_, _, _, Some(_)) => (None, sources)
    case Rel.Except(left, right, all, None) =>
      val (leftOp, afterLeft) = physical(left, sources)
      val (rightOp, afterRight) = physical(right, afterLeft)
      val both = (leftOp, rightOp) match
        case (Some(leftPhysical), Some(rightPhysical)) =>
          SetOpLowering.except(leftPhysical, rightPhysical, all)
        case _ => None
      (both, afterRight)
    case Rel.Window(input, partitions, keys, calls, frame) =>
      val (child, rest) = physical(input, sources)
      (child.flatMap(op => WindowLowering(op, partitions, keys, calls, frame)), rest)

  private def run(
      rel: Rel,
      sources: Vector[Plan[?]],
      query: QueryContext,
  ): (Seq[Partition[WideRow]], Vector[Plan[?]]) =
    val (op, rest) = physical(rel, sources)
    // A window with columnar execution off uses the same rank as a window that does not lower.
    val lowered =
      if query.conf.columnarExecution then op
      else
        rel match
          case Rel.Window(_, _, _, _, _) => None
          case _ => op
    lowered match
      case Some(tree) => (ColumnStage.partitions(tree, query), rest)
      case None => fallback(rel, sources, query)

  private def fallback(
      rel: Rel,
      sources: Vector[Plan[?]],
      query: QueryContext,
  ): (Seq[Partition[WideRow]], Vector[Plan[?]]) = rel match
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
      if emptyParts(parts) then (Seq(Partition(Vector.empty[WideRow])), rest)
      else
        WidePack
          .fieldsFromParts(parts)
          .flatMap(fields => project(columnScan(parts, fields), spec)) match
          case Some(op) => (ColumnStage.partitions(op, query), rest)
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
        )
        .getOrElse {
          Seq(Partition(WideOrderSupport.sortRows(rowsOf(parts), SortKey.pairs(keys), fields)))
        }
      (sorted, rest)
    case Rel.Limit(input, count, skip) =>
      if count < 0 || skip < 0 then throw new IllegalArgumentException("limit is negative")
      val (parts, rest) = run(input, sources, query)
      val kept = rowsOf(parts).drop(skip).take(count)
      (Seq(Partition(kept)), rest)
    case Rel.Join(_, _, _, _, _, _, place, _) if place != JoinPlace.Wide =>
      throw new IllegalArgumentException("typed join is not a wide rel")
    case Rel.Join(left, right, leftKey, rightKey, broadcast, outer, _, _) =>
      val (leftParts, afterLeft) = run(left, sources, query)
      val (rightParts, afterRight) = run(right, afterLeft, query)
      if !outer && (emptyParts(leftParts) || emptyParts(rightParts)) then
        (Seq(Partition(Vector.empty[WideRow])), afterRight)
      else if emptyParts(leftParts) && emptyParts(rightParts) then
        (Seq(Partition(Vector.empty[WideRow])), afterRight)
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
          case Some(op) => (ColumnStage.partitions(op, query), afterRight)
          case None => throw refused(rel)
    case Rel.Aggregate(_, _, _, Some(_)) =>
      throw refused(rel)
    case Rel.Aggregate(input, keys, measures, None) =>
      val (parts, rest) = run(input, sources, query)
      if emptyParts(parts) then (Seq(Partition(Vector.empty[WideRow])), rest)
      else
        WidePack.fieldsFromParts(parts) match
          case Some(fields) =>
            ColumnLower.lowerGroup(columnScan(parts, fields), fields, keys, measures) match
              case Some(grouped) => (ColumnStage.partitions(grouped, query), rest)
              case None =>
                WideGroupFold.refuseIllegal(fields, keys, measures)
                throw refused(rel)
          case None => throw refused(rel)
    case Rel.Distinct(_, Some(_)) | Rel.Union(_, _, Some(_)) | Rel.Intersect(_, _, _, Some(_)) |
        Rel.Except(_, _, _, Some(_)) =>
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
      .flatMap(fields => ColumnStage.projectSteps(fields, spec))
      .map((steps, fields) => PhysicalOp.WideProject(child, steps, fields))
    // A spec that is one opaque closure over the element itself is not a field project; the
    // element run arm in `physical` lowers that chain.

  /**
   * The element steps a rel node names, innermost first, when the run ends at an element scan.
   * [[scala.None]] means the node belongs to another stage: a wide source has no element chain,
   * and a project that reads a column other than the element itself is a column spec.
   */
  private def elementRun(rel: Rel): Option[(Rel, List[ColumnarPlanner.ElementStep])] =
    walk(rel, Nil)

  /**
   * The walk sees the outer node first. Prepending puts each inner step in front, so the list is
   * source order when the scan is reached.
   */
  private def walk(
      rel: Rel,
      steps: List[ColumnarPlanner.ElementStep],
  ): Option[(Rel, List[ColumnarPlanner.ElementStep])] = rel match
    case scan: Rel.ElemScan => Some((scan, steps))
    case Rel.FilterOpaque(input, fn) =>
      walk(input, ColumnarPlanner.ElementStep.Filter(fn) :: steps)
    case Rel.Project(input, spec, None) =>
      elementStep(spec).flatMap(step => walk(input, step :: steps))
    case _ => None

  /**
   * A project carried as one typed closure over the element itself — the shape an element `map`
   * emits.
   */
  private def elementStep(spec: Vector[(Expr, String)]): Option[ColumnarPlanner.ElementStep] =
    spec match
      case Vector((Expr.Opaque(fn, inputs, _, _), _)) if inputs == Vector(Expr.Col(0)) =>
        Some(ColumnarPlanner.ElementStep.Project(fn))
      case _ => None

  private def columnsOf(spec: Vector[(Expr, String)]): Vector[(Int, String)] =
    spec.collect { case (Expr.Col(o), name) => o -> name }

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
        WideLowering.keysMatch(leftFields, rightFields, leftKey.ordinal, rightKey.ordinal)
      case _ => false

  private def sameWideSchema(left: PhysicalOp, right: PhysicalOp): Boolean =
    (WideLowering.fieldsOf(left), WideLowering.fieldsOf(right)) match
      case (Some(leftFields), Some(rightFields)) => Schema.same(leftFields, rightFields)
      case _ => false

  private def sortable(fields: Vector[ColumnField], ordinal: Int): Boolean =
    fields.lift(ordinal).exists { field =>
      field.kind match
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Utf8 |
            ColumnKind.Decimal(_, _) =>
          true
        case _ => false
    }

  private def columnScan(parts: Seq[Partition[_]], fields: Vector[ColumnField]): PhysicalOp =
    val rows = rowsOf(parts)
    val table =
      if WidePack.unique(fields) then WidePack.toColumns(rows, fields)
      else WidePack.packed(rows, fields)
    PhysicalOp.Scan(PhysicalOp.Kind.Columns, Seq(Partition(table)))

  private def emptyScan(op: PhysicalOp): Boolean = op match
    case PhysicalOp.Scan(_, parts) => emptyParts(parts)
    case _ => false

  private def emptyParts(parts: Seq[Partition[_]]): Boolean =
    parts.forall(part => !part.data.iterator.hasNext)

  private def rowsOf(parts: Seq[Partition[_]]): Vector[WideRow] =
    parts.iterator.flatMap(part => WidePack.rowsOf(part.data)).toVector

  private def refused(rel: Rel): IllegalArgumentException =
    new IllegalArgumentException(
      s"${rel.getClass.getSimpleName} could not be lowered onto ColumnStage",
    )

  /**
   * The wide source behind a scan. A typed element chain always lowers to a pipeline, so a row
   * walk only ever gets a wide source; a typed scan that does not lower is refused before this
   * point.
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def wideSource(source: Plan[?]): Plan[WideRow] =
    source.asInstanceOf[Plan[WideRow]]

  private def execute(plan: Plan[WideRow], query: QueryContext): Seq[Partition[WideRow]] =
    ExecutionService.get match
      case svc: DefaultExecutionService =>
        svc.executePartitions(plan, query)
      case other =>
        throw new IllegalStateException(
          s"rel stage requires DefaultExecutionService, found ${other.getClass.getSimpleName}",
        )
