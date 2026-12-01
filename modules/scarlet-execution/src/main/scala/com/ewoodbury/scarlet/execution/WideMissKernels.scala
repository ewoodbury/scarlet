package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*

/**
 * When [[ColumnarPlanner.tryRun]] misses, runs each row-only child in the same job, encodes the
 * rows to columns once, and finishes the remaining wide operators on [[WideRun]] — the same
 * kernels as the hit path. A child that already lowers is reused without a row round-trip. Sorts,
 * projects, filters, and limits that the columnar kernels do not lower still run through the
 * numbered-row helpers or a row compare. A plan this path cannot run is refused; the Option B
 * stage DAG is gone.
 */
@SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.AsInstanceOf"))
private[execution] object WideMissKernels:

  def partitions[A](plan: Plan[A], query: QueryContext): Option[Seq[Partition[A]]] =
    lowerEncoded(plan, query)
      .map { op => WideRun.partitions(op, query).asInstanceOf[Seq[Partition[A]]] }
      .orElse(fallbackPartitions(plan, query))

  /** The Option B stage DAG has been removed; a plan that does not lower stops here. */
  def refuse[A](plan: Plan[A]): Nothing =
    throw new IllegalArgumentException(
      s"${plan.getClass.getSimpleName} could not be lowered onto WideRun",
    )

  private def lowerEncoded(plan: Plan[_], query: QueryContext): Option[PhysicalOp] =
    val child = encodeChild(_, query)
    plan match
      case Plan.WideFilterOp(source, ordinal, compare) =>
        WideLowering.filter(source, ordinal, compare, child)
      case Plan.WideProjectOp(source, spec) =>
        WideLowering.project(source, spec, child)
      case Plan.WideComputeOp(source, expr, name) =>
        WideLowering.compute(source, expr, name, child)
      case Plan.WideJoinOp(left, right, leftKey, rightKey, broadcast) =>
        WideLowering.join(left, right, leftKey, rightKey, broadcast, child)
      case Plan.WideLeftJoinOp(left, right, leftKey, rightKey, broadcast) =>
        WideLowering.leftJoin(left, right, leftKey, rightKey, broadcast, child)
      case Plan.WideGroupOp(source, keys, measures) =>
        WideLowering.group(source, keys, measures, child).orElse {
          child(source).foreach { op =>
            WideLowering.fieldsOf(op).foreach { fields =>
              WideGroupFold.refuseIllegal(fields, keys, measures)
            }
          }
          None
        }
      case Plan.WideSortOp(source, keys) =>
        WideLowering.sort(source, keys, child)
      case Plan.WideLimitOp(source, count, skip) =>
        WideLowering.limit(source, count, skip, child)
      case _ =>
        None

  /**
   * Prefer a regular lower when the flag is on. Otherwise encode a row plan, or rebuild a wide
   * child through this same path so a Filter(Group(Map)) tree becomes one [[WideRun]] call.
   */
  private def encodeChild(plan: Plan[_], query: QueryContext): Option[PhysicalOp] =
    ColumnarPlanner.lower(plan, query).orElse {
      if isWide(plan) then lowerEncoded(plan, query).orElse(scanFromFallback(plan, query))
      else encodeRows(plan, query)
    }

  /**
   * Pack a fallback result (a 3-key sort, a closed-set miss, …) as a scan so a parent can lower.
   */
  private def scanFromFallback(plan: Plan[_], query: QueryContext): Option[PhysicalOp] =
    fallbackPartitions(plan, query).flatMap { parts =>
      schemaOf(plan, parts).map { fields =>
        PhysicalOp.Scan(PhysicalOp.Kind.Columns, pack(parts, fields))
      }
    }

  private def fallbackPartitions[A](
      plan: Plan[A],
      query: QueryContext,
  ): Option[Seq[Partition[A]]] =
    sortByRows(plan, query).orElse(emptyWide(plan, query)).orElse(stepByRows(plan, query))

  private def isWide(plan: Plan[_]): Boolean =
    plan match
      case _: Plan.WideFilterOp | _: Plan.WideProjectOp | _: Plan.WideComputeOp |
          _: Plan.WideJoinOp | _: Plan.WideLeftJoinOp | _: Plan.WideGroupOp | _: Plan.WideSortOp |
          _: Plan.WideLimitOp =>
        true
      case _ =>
        false

  /**
   * Sorts keys [[WideLowering.sort]] does not yet lower (decimal, or more than two keys) with
   * [[WideOrderSupport]], still honoring [[WideOrderSpill]] when enabled.
   */
  private def sortByRows[A](plan: Plan[A], query: QueryContext): Option[Seq[Partition[A]]] =
    plan match
      case Plan.WideSortOp(source, keys) =>
        encodeChild(source, query).flatMap { child =>
          WideLowering.fieldsOf(child).map { fields =>
            val parts = WideRun.partitions(child, query)
            val sorted = WideOrderSpill
              .sort(WideColumnSortOp(keys, fields), parts, fields, query.conf, query.metrics)
              .getOrElse {
                val rows = parts.iterator.flatMap(part => WidePack.rowsOf(part.data)).toVector
                WideOrderSupport.packed(
                  WideOrderSupport.sortRows(rows, keys, fields),
                  fields,
                )
              }
            sorted.asInstanceOf[Seq[Partition[A]]]
          }
        }
      case _ =>
        None

  /**
   * Applies a project, a closed-set miss filter, or a limit to an encoded child when
   * [[WideLowering]] cannot build a [[PhysicalOp]] for that node itself.
   */
  private def stepByRows[A](plan: Plan[A], query: QueryContext): Option[Seq[Partition[A]]] =
    plan match
      case Plan.WideFilterOp(source, ordinal, compare) =>
        encodeChild(source, query).flatMap { child =>
          WideLowering.fieldsOf(child).map { fields =>
            val parts = WideRun.partitions(child, query)
            val kept = parts.iterator
              .flatMap(part => WidePack.rowsOf(part.data))
              .filter(row => row.cells.lift(ordinal).exists(compare.matches))
              .toVector
            pack(Seq(Partition(kept)), fields).asInstanceOf[Seq[Partition[A]]]
          }
        }
      case Plan.WideProjectOp(source, spec) =>
        encodeChild(source, query).map { child =>
          WidePack.checked(spec)
          WideRun
            .partitions(child, query)
            .map { part =>
              WidePack.keep(Partition(WidePack.rowsOf(part.data).toVector), spec)
            }
            .asInstanceOf[Seq[Partition[A]]]
        }
      case Plan.WideLimitOp(source, count, skip) =>
        encodeChild(source, query).flatMap { child =>
          WideLowering.fieldsOf(child).map { fields =>
            val parts = WideRun.partitions(child, query)
            val kept = parts.iterator
              .flatMap(part => WidePack.rowsOf(part.data))
              .drop(skip)
              .take(count)
              .toVector
            pack(Seq(Partition(kept)), fields).asInstanceOf[Seq[Partition[A]]]
          }
        }
      case _ =>
        None

  private def emptyWide[A](plan: Plan[A], query: QueryContext): Option[Seq[Partition[A]]] =
    val empty: Seq[Partition[A]] =
      Seq(Partition(Vector.empty[WideRow])).asInstanceOf[Seq[Partition[A]]]
    plan match
      case Plan.WideGroupOp(source, _, _) if emptyPlan(source, query) => Some(empty)
      case Plan.WideJoinOp(left, right, _, _, _)
          if emptyPlan(left, query) && emptyPlan(right, query) =>
        Some(empty)
      case Plan.WideLeftJoinOp(left, right, _, _, _)
          if emptyPlan(left, query) && emptyPlan(right, query) =>
        Some(empty)
      case _ =>
        None

  private def emptyPlan(plan: Plan[_], query: QueryContext): Boolean =
    rowsInJob(plan, query).forall(part => !part.data.iterator.hasNext)

  private def encodeRows(plan: Plan[_], query: QueryContext): Option[PhysicalOp] =
    val parts = rowsInJob(plan, query)
    schemaOf(plan, parts).map { fields =>
      PhysicalOp.Scan(PhysicalOp.Kind.Columns, pack(parts, fields))
    }

  private def rowsInJob(plan: Plan[_], query: QueryContext): Seq[Partition[_]] =
    ExecutionService.get match
      case svc: DefaultExecutionService => svc.executePartitions(plan, query)
      case other =>
        throw new IllegalStateException(
          s"wide miss kernels require DefaultExecutionService, found ${other.getClass.getSimpleName}",
        )

  private def schemaOf(plan: Plan[_], parts: Seq[Partition[_]]): Option[Vector[ColumnField]] =
    columnSchema(parts)
      .orElse(rowSchema(parts))
      .orElse(plan match
        case wide: Plan[WideRow] @unchecked => WideFields.known(wide)
        case _ => None)

  private def columnSchema(parts: Seq[Partition[_]]): Option[Vector[ColumnField]] =
    val tables = parts.map(_.data).collect { case columns: WideColumns => columns }
    if tables.size != parts.size || tables.isEmpty then None
    else
      val fields = tables.headOption.map(_.fields).getOrElse(Vector.empty[ColumnField])
      if tables.forall(table => sameFields(table.fields, fields)) then Some(fields) else None

  private def rowSchema(parts: Seq[Partition[_]]): Option[Vector[ColumnField]] =
    parts.iterator
      .flatMap(_.data.iterator)
      .collectFirst { case row: WideRow => row.fields }

  private def sameFields(left: Vector[ColumnField], right: Vector[ColumnField]): Boolean =
    left.size == right.size && left.iterator.zip(right.iterator).forall { (a, b) =>
      a.name.compareTo(b.name) == 0 && sameKind(a.kind, b.kind)
    }

  private def sameKind(left: ColumnKind, right: ColumnKind): Boolean = (left, right) match
    case (ColumnKind.Int32, ColumnKind.Int32) => true
    case (ColumnKind.Int64, ColumnKind.Int64) => true
    case (ColumnKind.Float64, ColumnKind.Float64) => true
    case (ColumnKind.Bool, ColumnKind.Bool) => true
    case (ColumnKind.Utf8, ColumnKind.Utf8) => true
    case (ColumnKind.Float32, ColumnKind.Float32) => true
    case (
          ColumnKind.Decimal(leftPrecision, leftScale),
          ColumnKind.Decimal(rightPrecision, rightScale),
        ) =>
      leftPrecision == rightPrecision && leftScale == rightScale
    case _ => false

  /**
   * Join output may repeat a payload name. [[WideColumns]] refuses that schema, so a repeated name
   * stays as numbered rows and keeps the child's fields. Unique names still pack as columns.
   */
  private def pack(parts: Seq[Partition[_]], fields: Vector[ColumnField]): Seq[Partition[_]] =
    if parts.isEmpty then WidePack.empty(fields)
    else
      parts.map { part =>
        part.data match
          case columns: WideColumns => Partition(columns)
          case other =>
            val rows = other.iterator.collect { case row: WideRow => row }.toVector
            packedRows(rows, fields)
      }

  private def packedRows(rows: Vector[WideRow], fields: Vector[ColumnField]): Partition[_] =
    val schema =
      if fields.nonEmpty then fields
      else rows.headOption.map(_.fields).getOrElse(Vector.empty[ColumnField])
    if schema.isEmpty || !WidePack.unique(schema) then Partition(rows)
    else Partition(WidePack.toColumns(rows, schema))
