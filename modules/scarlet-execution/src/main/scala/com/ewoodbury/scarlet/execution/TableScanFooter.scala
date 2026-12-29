package com.ewoodbury.scarlet.execution

import java.lang.invoke.{MethodHandle, MethodHandles, MethodType}

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/** Footer fast paths for [[TableScanRun]]: min/max/present and row counts without scanning. */
private[execution] object TableScanFooter:

  private[execution] def metadata(plan: Plan[?], needed: Option[Set[Int]]): Option[Plan[?]] =
    if QueryOptions.current.maxInputRows.isDefined then None
    else
      plan match
        case Plan.RelOp(rel, Vector(scan: Plan.TableScan)) =>
          aggregatePlan(rel, scan) match
            case FooterPlan.Use(fast) => Some(fast)
            case FooterPlan.Decline => None
            case FooterPlan.Miss if needed.exists(_.isEmpty) =>
              counted(rel, scan.source).map(countPlan)
            case FooterPlan.Miss => None
        case scan: Plan.TableScan if needed.exists(_.isEmpty) =>
          Footer.rows(scan.source).map(countPlan)
        case _ => None

  private enum FooterPlan:
    case Use(plan: Plan[Row])
    case Decline
    case Miss

  private def aggregatePlan(rel: Rel, scan: Plan.TableScan): FooterPlan = rel match
    case Rel.Aggregate(_: Rel.Scan, keys, measures, None)
        if keys.isEmpty && measures.nonEmpty && measures.forall(footerMeasure) =>
      aggregateRow(measures, scan) match
        case Some(row) => FooterPlan.Use(row)
        case None => FooterPlan.Decline
    case Rel.Project(Rel.Aggregate(_: Rel.Scan, keys, measures, None), spec, None)
        if keys.isEmpty && measures.nonEmpty && measures.forall(footerMeasure) =>
      projectedRow(measures, spec, scan) match
        case Some(row) => FooterPlan.Use(row)
        case None => FooterPlan.Decline
    case Rel.Aggregate(_, keys, measures, None)
        if keys.isEmpty && measures.nonEmpty && measures.forall(footerMeasure) =>
      FooterPlan.Decline
    case _ => FooterPlan.Miss

  private def footerMeasure(measure: Measure): Boolean = measure match
    case Measure.Min(_) | Measure.Max(_) | Measure.Present(_) => true
    case Measure.Sum(_) | Measure.Distinct(_) => false

  private def aggregateRow(measures: Vector[Measure], scan: Plan.TableScan): Option[Plan[Row]] =
    aggregateBase(measures, scan).map((fields, cells) => oneRow(fields, cells))

  private def projectedRow(
      measures: Vector[Measure],
      spec: Vector[(Expr, String)],
      scan: Plan.TableScan,
  ): Option[Plan[Row]] =
    for
      (fields, cells) <- aggregateBase(measures, scan)
      picked <- spec.foldLeft(Option(Vector.empty[(ColumnField, Cell)])) { (acc, item) =>
        val (expr, name) = item
        acc.flatMap { found =>
          expr match
            case Expr.Col(ordinal) =>
              for
                field <- fields.lift(ordinal)
                cell <- cells.lift(ordinal)
              yield found :+ (ColumnField(name, field.kind), cell)
            case _ => None
        }
      }
    yield oneRow(picked.map(_._1), picked.map(_._2))

  private def aggregateBase(
      measures: Vector[Measure],
      scan: Plan.TableScan,
  ): Option[(Vector[ColumnField], Vector[Cell])] =
    val source = scan.source
    for
      fields <- GroupShape.output(source.schema, Vector.empty, measures)
      total <- Footer.rows(source)
      cells <- measureCells(measures, source)
    yield (fields, Cell.Int64(total) +: cells)

  private def measureCells(measures: Vector[Measure], source: TableSource): Option[Vector[Cell]] =
    measures.foldLeft(Option(Vector.empty[Cell])) { (acc, measure) =>
      acc.flatMap { found =>
        measure match
          case Measure.Present(ordinal) =>
            Footer.present(source, ordinal).map(count => found :+ Cell.Int64(count))
          case Measure.Min(ordinal) => Footer.minimum(source, ordinal).map(found :+ _)
          case Measure.Max(ordinal) => Footer.maximum(source, ordinal).map(found :+ _)
          case Measure.Sum(_) | Measure.Distinct(_) => None
      }
    }

  private def oneRow(fields: Vector[ColumnField], cells: Vector[Cell]): Plan.Source[Row] =
    Plan.Source(Vector(Partition(new OneRow(Row(fields, cells)))), Plan.SourceDescriptor.Unknown)

  /** `None` is `count(*)`. `Some(ordinal)` is `count(column)` after its null filter. */
  private def counted(rel: Rel, source: TableSource): Option[Long] = rel match
    case _: Rel.Scan => Footer.rows(source)
    case Rel.Sort(input, _, _) => counted(input, source)
    case Rel.Project(input, _, None) => counted(input, source)
    case Rel.Limit(input, count, skip) if count >= 0 && skip >= 0 =>
      counted(input, source).map { total =>
        val kept = math.max(0L, total - skip.toLong)
        math.min(kept, count.toLong)
      }
    case Rel.Filter(input, column, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true))) =>
      presentColumn(input, column).flatMap { ordinal =>
        // `col = col` drops NaN, and a null count does not, so a float count stays on the scan.
        if plainRows(input) && countedKind(source, ordinal) then Footer.present(source, ordinal)
        else None
      }
    case _ => None

  private def countedKind(source: TableSource, ordinal: Int): Boolean =
    source.schema.lift(ordinal).exists { field =>
      field.kind match
        case ColumnKind.Float32 | ColumnKind.Float64 => false
        case _ => true
    }

  private def plainRows(rel: Rel): Boolean = rel match
    case _: Rel.Scan => true
    case Rel.Project(input, _, None) => plainRows(input)
    case Rel.Sort(input, _, _) => plainRows(input)
    case _ => false

  /** The scan ordinal of a `col = col` or `NOT (col IS NULL)` flag, through column projects. */
  private def presentColumn(rel: Rel, column: Int): Option[Int] = rel match
    case Rel.Project(input, spec, None) =>
      spec.lift(column).flatMap { (expr, _) =>
        expr match
          case Expr.Call(ColumnExpr.Compare(CompareOp.Eq, left, right), args) =>
            (args.lift(left), args.lift(right)) match
              case (Some(Expr.Col(a)), Some(Expr.Col(b))) if a == b => rawColumn(input, a)
              case _ => None
          case Expr.Call(ColumnExpr.Not(0), Vector(Expr.Col(flag))) =>
            absentFlag(input, flag)
          case Expr.Call(
                ColumnExpr.Not(0),
                Vector(Expr.Call(ColumnExpr.IsNull(0), Vector(Expr.Col(at)))),
              ) =>
            rawColumn(input, at)
          case Expr.Col(at) => presentColumn(input, at)
          case _ => None
      }
    case Rel.Sort(input, _, _) => presentColumn(input, column)
    case _ => None

  private def absentFlag(rel: Rel, flag: Int): Option[Int] = rel match
    case Rel.Project(input, spec, None) =>
      spec.lift(flag).flatMap {
        case (Expr.Call(ColumnExpr.IsNull(0), Vector(Expr.Col(at))), _) => rawColumn(input, at)
        case (Expr.Col(at), _) => absentFlag(input, at)
        case _ => None
      }
    case Rel.Sort(input, _, _) => absentFlag(input, flag)
    case _ => None

  private def rawColumn(rel: Rel, ordinal: Int): Option[Int] = rel match
    case _: Rel.Scan => Some(ordinal)
    case Rel.Project(input, spec, None) =>
      spec.lift(ordinal).flatMap {
        case (Expr.Col(at), _) => rawColumn(input, at)
        case _ => None
      }
    case Rel.Sort(input, _, _) => rawColumn(input, ordinal)
    case _ => None

  private def countPlan(total: Long): Plan.Source[Row] =
    val span = Int.MaxValue.toLong
    val full = total / span
    val rest = (total % span).toInt
    val parts =
      Vector.fill(full.toInt)(Partition(new CountedRows(Int.MaxValue): Iterable[Row])) ++
        (if rest != 0 || total == 0L then Vector(Partition(new CountedRows(rest)))
         else Vector.empty[Partition[Row]])
    Plan.Source(parts, Plan.SourceDescriptor.Unknown)

  /** A cardinality with no rows behind it. `size` reads [[knownSize]] and does not walk. */
  private final class CountedRows(size: Int) extends Iterable[Row]:
    override def knownSize: Int = size
    def iterator: Iterator[Row] = Iterator.empty

  private final class OneRow(row: Row) extends Iterable[Row]:
    override def knownSize: Int = 1
    def iterator: Iterator[Row] = Iterator.single(row)

  /** Reflective calls into parquet. A missing module leaves the scan path in place. */
  private object Footer:
    private lazy val rowsOf: Option[MethodHandle] = lookup(
      "countRows",
      MethodType.methodType(classOf[Option[Long]], classOf[TableSource]),
    )
    private lazy val presentOf: Option[MethodHandle] = lookup(
      "countPresent",
      MethodType.methodType(classOf[Option[Long]], classOf[TableSource], Integer.TYPE),
    )
    private lazy val minimumOf: Option[MethodHandle] = lookup(
      "minimum",
      MethodType.methodType(classOf[Option[Cell]], classOf[TableSource], Integer.TYPE),
    )
    private lazy val maximumOf: Option[MethodHandle] = lookup(
      "maximum",
      MethodType.methodType(classOf[Option[Cell]], classOf[TableSource], Integer.TYPE),
    )
    private lazy val spreadOf: Option[MethodHandle] = lookup(
      "spread",
      MethodType.methodType(classOf[Option[Cell]], classOf[TableSource], Integer.TYPE),
    )

    def rows(source: TableSource): Option[Long] = longCall(rowsOf, Array[Object](source))

    def present(source: TableSource, ordinal: Int): Option[Long] =
      longCall(presentOf, Array[Object](source, Int.box(ordinal)))

    def minimum(source: TableSource, ordinal: Int): Option[Cell] =
      cellCall(minimumOf, Array[Object](source, Int.box(ordinal)))

    def maximum(source: TableSource, ordinal: Int): Option[Cell] =
      cellCall(maximumOf, Array[Object](source, Int.box(ordinal)))

    def spread(source: TableSource, ordinal: Int): Option[Cell] =
      cellCall(spreadOf, Array[Object](source, Int.box(ordinal)))

    private def lookup(name: String, shape: MethodType): Option[MethodHandle] =
      try
        val cls = Class.forName("com.ewoodbury.scarlet.parquet.internal.ParquetAggregates")
        Some(MethodHandles.publicLookup.findStatic(cls, name, shape))
      catch case _: ReflectiveOperationException => None

    private def longCall(handle: Option[MethodHandle], args: Array[Object]): Option[Long] =
      unwrap(handle, args) match
        case Some(n: Long) => Some(n)
        case _ => None

    private def cellCall(handle: Option[MethodHandle], args: Array[Object]): Option[Cell] =
      unwrap(handle, args) match
        case Some(cell: Cell) => Some(cell)
        case _ => None

    /**
     * `Option.get` through a handle. Matching `Some` here infers `Any`, which the wart rejects. A
     * missing `scala.Option` is a fallback; an exception from the target still propagates.
     */
    private lazy val optionOps: Option[(Class[?], MethodHandle, MethodHandle)] =
      try
        val cls = Class.forName("scala.Option")
        val lookup = MethodHandles.publicLookup
        val isEmpty =
          lookup.findVirtual(cls, "isEmpty", MethodType.methodType(java.lang.Boolean.TYPE))
        val get = lookup.findVirtual(cls, "get", MethodType.methodType(classOf[Object]))
        Some((cls, isEmpty, get))
      catch case _: ReflectiveOperationException => None

    private def unwrap(handle: Option[MethodHandle], args: Array[Object]): Option[Object] =
      handle.flatMap { found =>
        optionOps.flatMap { (cls, isEmpty, get) =>
          val returned = found.invokeWithArguments(args.toSeq*)
          if !cls.isInstance(returned) then None
          else
            isEmpty.invoke(returned) match
              case flag: java.lang.Boolean if flag.booleanValue() => None
              case _: java.lang.Boolean =>
                get.invoke(returned) match
                  case value: Object => Some(value)
                  case _ => None
              case _ => None
        }
      }

  /** Footer min or max of one column of a direct table scan, when the footer can decide it. */
  private[execution] def footerExtremum(
      plan: Plan[?],
      ordinal: Int,
      least: Boolean,
  ): Option[Cell] =
    if QueryOptions.current.maxInputRows.isDefined then None
    else
      plan match
        case scan: Plan.TableScan =>
          if least then Footer.minimum(scan.source, ordinal)
          else Footer.maximum(scan.source, ordinal)
        case _ => None

  private[execution] def footerRows(source: TableSource): Option[Long] = Footer.rows(source)

  /** Rows of a column that are not null. */
  private[execution] def footerPresent(source: TableSource, ordinal: Int): Option[Long] =
    Footer.present(source, ordinal)

  /** The row groups' ranges of a column added up, over the file's; 1 for a column in order. */
  private[execution] def footerSpread(source: TableSource, ordinal: Int): Option[Double] =
    Footer.spread(source, ordinal).collect { case Cell.Float64(value) => value }

  /** Inclusive span of an integer-like column, or `None` when the footer cannot give one. */
  private[execution] def footerRange(source: TableSource, ordinal: Int): Option[(Double, Double)] =
    for
      low <- Footer.minimum(source, ordinal).flatMap(magnitude)
      high <- Footer.maximum(source, ordinal).flatMap(magnitude)
      if low <= high
    yield (low, high)

  private def magnitude(cell: Cell): Option[Double] = cell match
    case Cell.Int32(value) => Some(value.toDouble)
    case Cell.Int64(value) => Some(value.toDouble)
    case Cell.Date(days) => Some(days.toDouble)
    case Cell.Timestamp(micros) => Some(micros.toDouble)
    case Cell.Decimal(_, _, value) => Some(value.toDouble)
    case _ => None
