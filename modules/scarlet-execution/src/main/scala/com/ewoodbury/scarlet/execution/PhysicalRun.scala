package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Row execution of a rel tree: `written` lowers `rel` in the order it was written, `run` executes
 * it through the physical tree when it lowers (falling back to rows otherwise), and `fallback`
 * runs the row path for nodes the stage does not accept. Extracted from [[PhysicalPlanner]]; the
 * lowering helpers it calls stay there as `private[execution]`.
 */
private[scarlet] object PhysicalRun:

  private[execution] def written(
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
      val (child, rest) = PhysicalPlanner.physical(input, sources)
      (child.flatMap(op => PhysicalPlanner.filter(op, column, compare)), rest)
    // An opaque run is one element chain, so it is lowered once, from the scan up: lowering a
    // node at a time would emit a one-section pipeline, which no element kernel runs.
    case rel @ (Rel.FilterOpaque(_, _, None) | Rel.Project(_, _, None))
        if PhysicalPlanner.elementRun(rel).isDefined =>
      val (base, steps) = PhysicalPlanner
        .elementRun(rel)
        .getOrElse(
          throw new IllegalArgumentException("an element run has no base"),
        )
      val (child, rest) = PhysicalPlanner.physical(base, sources)
      (child.flatMap(op => PlanNarrow.elementChain(op, steps)), rest)
    // A closure filter over anything but an element scan has no element chain to join; the row
    // path finishes the node.
    case Rel.FilterOpaque(_, _, _) => (None, sources)
    case Rel.Project(_, _, Some(_)) => (None, sources)
    case Rel.Project(input, spec, None) =>
      val (child, rest) = PhysicalPlanner.physical(input, sources)
      (child.flatMap(op => PhysicalPlanner.project(op, spec)), rest)
    case Rel.Aggregate(_, _, _, Some(_)) => (None, sources)
    case Rel.Aggregate(input, keys, measures, None) =>
      val (child, rest) = PhysicalPlanner.physical(input, sources)
      val below =
        child.flatMap { op =>
          GroupBelowJoin(op, keys, measures, PhysicalPlanner.belowJoin)
            .orElse(GroupBelowLookup(op, keys, measures, PhysicalPlanner.belowJoin))
        }
      (below.orElse(child.flatMap(op => PhysicalPlanner.group(op, keys, measures))), rest)
    case Rel.Sort(_, _, Some(_)) => (None, sources)
    case Rel.Sort(input, keys, None) =>
      val (child, rest) = PhysicalPlanner.physical(input, sources)
      (child.flatMap(op => PhysicalPlanner.sort(op, keys)), rest)
    case Rel.Limit(input, count, skip) =>
      val (child, rest) = PhysicalPlanner.physical(input, sources)
      (child.flatMap(op => PhysicalPlanner.limit(op, count, skip)), rest)
    case Rel.Join(_, _, _, _, _, _, place, _) if place != JoinPlace.Wide =>
      (None, sources)
    case Rel.Join(left, right, leftKey, rightKey, broadcast, outer, JoinPlace.Wide, _) =>
      val (leftOp, afterLeft) = PhysicalPlanner.physical(left, sources)
      val (rightOp, afterRight) = PhysicalPlanner.physical(right, afterLeft)
      val joined = (leftOp, rightOp) match
        case (Some(leftPhysical), Some(rightPhysical))
            if PhysicalPlanner.keysOk(leftPhysical, rightPhysical, leftKey, rightKey) =>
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
            if PhysicalPlanner
              .emptyScan(leftPhysical) && PhysicalPlanner.emptyScan(rightPhysical) =>
          Some(leftPhysical)
        case _ => None
      (joined, afterRight)
    case _: Rel.Join =>
      (None, sources)
    case Rel.Union(left, right) =>
      val (leftOp, afterLeft) = PhysicalPlanner.physical(left, sources)
      val (rightOp, afterRight) = PhysicalPlanner.physical(right, afterLeft)
      val union = (leftOp, rightOp) match
        case (Some(leftPhysical), Some(rightPhysical))
            if PhysicalPlanner.sameWideSchema(leftPhysical, rightPhysical) =>
          Some(PhysicalOp.Union(leftPhysical, rightPhysical))
        case _ => None
      (union, afterRight)
    // A typed distinct stores the kindless node over an element scan; the wide path refuses it,
    // like the kinded node it replaces. The typed route runs through [[typedColumnar]] before
    // this point.
    case Rel.Distinct(Rel.ElemScan(_)) => (None, sources)
    case Rel.Distinct(input) =>
      val (child, rest) = PhysicalPlanner.physical(input, sources)
      (child.flatMap(op => PlanSort(op)), rest)
    // A typed set op stores the kindless node over two element scans; the wide path refuses it,
    // like the kinded node it replaces. The typed route runs through the set-op dispatch of
    // DefaultExecutionService before this point.
    case Rel.Intersect(Rel.ElemScan(_), Rel.ElemScan(_), _) => (None, sources)
    case Rel.Intersect(left, right, all) =>
      val (leftOp, afterLeft) = PhysicalPlanner.physical(left, sources)
      val (rightOp, afterRight) = PhysicalPlanner.physical(right, afterLeft)
      val both = (leftOp, rightOp) match
        case (Some(leftPhysical), Some(rightPhysical)) =>
          val grouped =
            if all then None else SetByGroup(leftPhysical, rightPhysical, intersect = true)
          grouped.orElse(PlanSort.intersect(leftPhysical, rightPhysical, all))
        case _ => None
      (both, afterRight)
    case Rel.Except(Rel.ElemScan(_), Rel.ElemScan(_), _) => (None, sources)
    case Rel.Except(left, right, all) =>
      val (leftOp, afterLeft) = PhysicalPlanner.physical(left, sources)
      val (rightOp, afterRight) = PhysicalPlanner.physical(right, afterLeft)
      val both = (leftOp, rightOp) match
        case (Some(leftPhysical), Some(rightPhysical)) =>
          val grouped =
            if all then None else SetByGroup(leftPhysical, rightPhysical, intersect = false)
          grouped.orElse(PlanSort.except(leftPhysical, rightPhysical, all))
        case _ => None
      (both, afterRight)
    case Rel.Window(input, partitions, keys, calls, frame) =>
      val (child, rest) = PhysicalPlanner.physical(input, sources)
      (child.flatMap(op => PlanSort(op, partitions, keys, calls, frame)), rest)
    case Rel.Unnest(input, column, keep, outer) =>
      val (child, rest) = PhysicalPlanner.physical(input, sources)
      val lowered = child.flatMap { op =>
        WideLowering
          .fieldsOf(op)
          .flatMap(WideFields.unnested(_, column, keep))
          .map(fields => PhysicalOp.WideUnnest(op, column, keep, outer, fields))
      }
      (lowered, rest)

  private[execution] def run(
      rel: Rel,
      sources: Vector[Plan[?]],
      query: QueryContext,
  ): (Seq[Partition[Row]], Vector[Plan[?]]) =
    val (op, rest) = PhysicalPlanner.physical(rel, sources)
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

  private[execution] def fallback(
      rel: Rel,
      sources: Vector[Plan[?]],
      query: QueryContext,
  ): (Seq[Partition[Row]], Vector[Plan[?]]) = rel match
    case Rel.Scan(_, _) =>
      val source = sources.headOption.getOrElse(
        throw new IllegalArgumentException("rel scan has no source"),
      )
      (PhysicalPlanner.execute(PhysicalPlanner.wideSource(source), query), sources.drop(1))
    case Rel.Filter(input, column, compare) =>
      val (parts, rest) = run(input, sources, query)
      val kept = parts.iterator
        .flatMap(part => WidePack.rowsOf(part.data))
        .filter(row => row.cells.lift(column).exists(compare.matches))
        .toVector
      (Seq(Partition(kept)), rest)
    case Rel.Project(input, spec, None) if spec.forall(_._1.isInstanceOf[Expr.Col]) =>
      val ordinals = PhysicalPlanner.columnsOf(spec)
      WidePack.checked(ordinals)
      val (parts, rest) = run(input, sources, query)
      val projected = parts.map { part =>
        WidePack.keep(Partition(WidePack.rowsOf(part.data).toVector), ordinals)
      }
      (projected, rest)
    // Optimize can move a compute under a join, onto a side that only runs here.
    case Rel.Project(input, spec, None) =>
      val (parts, rest) = run(input, sources, query)
      if PhysicalPlanner.emptyParts(parts) then (Seq(Partition(Vector.empty[Row])), rest)
      else
        WidePack
          .fieldsFromParts(parts)
          .flatMap(fields =>
            PhysicalPlanner.project(PhysicalPlanner.columnScan(parts, fields), spec),
          ) match
          case Some(op) => (Executor.partitions(op, query), rest)
          case None => throw PhysicalPlanner.refused(rel)
    case Rel.Sort(_, _, Some(_)) =>
      throw PhysicalPlanner.refused(rel)
    case Rel.Sort(input, keys, None) =>
      val (parts, rest) = run(input, sources, query)
      val fields = WidePack.fieldsFromParts(parts).getOrElse {
        throw new IllegalArgumentException("rel sort has no schema")
      }
      val sorted = WideOrderSpill
        .sort(
          WideColumnSortOp(keys, fields),
          parts,
          fields,
          query.conf,
          query.metrics,
          query.queryId,
        )
        .getOrElse {
          Seq(
            Partition(
              WideOrderSupport.sortRows(PhysicalPlanner.rowsOf(parts), keys, fields),
            ),
          )
        }
      (sorted, rest)
    case Rel.Limit(input, count, skip) =>
      if count < 0 || skip < 0 then throw new IllegalArgumentException("limit is negative")
      val (parts, rest) = run(input, sources, query)
      val rows = PhysicalPlanner.rowsOf(parts)
      val end = math.min(rows.length.toLong, skip.toLong + count.toLong).toInt
      val kept = rows.slice(skip, end)
      (Seq(Partition(kept)), rest)
    case Rel.Join(_, _, _, _, _, _, place, _) if place != JoinPlace.Wide =>
      throw new IllegalArgumentException("typed join is not a wide rel")
    case Rel.Join(left, right, leftKey, rightKey, broadcast, outer, _, _) =>
      val (leftParts, afterLeft) = run(left, sources, query)
      val (rightParts, afterRight) = run(right, afterLeft, query)
      if !outer && (PhysicalPlanner.emptyParts(leftParts) || PhysicalPlanner.emptyParts(
          rightParts,
        ))
      then (Seq(Partition(Vector.empty[Row])), afterRight)
      else if PhysicalPlanner.emptyParts(leftParts) && PhysicalPlanner.emptyParts(rightParts) then
        (Seq(Partition(Vector.empty[Row])), afterRight)
      else
        val joined = for {
          leftFields <- WidePack.fieldsFromParts(leftParts)
          rightFields <- WidePack.fieldsFromParts(rightParts)
        } yield {
          val leftScan = PhysicalPlanner.columnScan(leftParts, leftFields)
          val rightScan = PhysicalPlanner.columnScan(rightParts, rightFields)
          if PhysicalPlanner.keysOk(leftScan, rightScan, leftKey, rightKey) then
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
          case None => throw PhysicalPlanner.refused(rel)
    case Rel.Aggregate(_, _, _, Some(_)) =>
      throw PhysicalPlanner.refused(rel)
    case Rel.Aggregate(input, keys, measures, None) =>
      val (parts, rest) = run(input, sources, query)
      if PhysicalPlanner.emptyParts(parts) then (Seq(Partition(Vector.empty[Row])), rest)
      else
        WidePack.fieldsFromParts(parts) match
          case Some(fields) =>
            ColumnLower.lowerGroup(
              PhysicalPlanner.columnScan(parts, fields),
              fields,
              keys,
              measures,
            ) match
              case Some(grouped) => (Executor.partitions(grouped, query), rest)
              case None =>
                WideGroupFold.refuseIllegal(fields, keys, measures)
                throw PhysicalPlanner.refused(rel)
          case None => throw PhysicalPlanner.refused(rel)
    case Rel.Distinct(Rel.ElemScan(_)) | Rel.Intersect(Rel.ElemScan(_), Rel.ElemScan(_), _) |
        Rel.Except(Rel.ElemScan(_), Rel.ElemScan(_), _) =>
      throw PhysicalPlanner.refused(rel)
    case Rel.Window(Rel.ElemScan(_), partitions, keys, calls, frame) =>
      val source = sources.headOption.getOrElse(
        throw new IllegalArgumentException("window has no source"),
      )
      val ranked = WindowRows.rank(
        PhysicalPlanner.execute(PhysicalPlanner.wideSource(source), query),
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
      throw PhysicalPlanner.refused(rel)
