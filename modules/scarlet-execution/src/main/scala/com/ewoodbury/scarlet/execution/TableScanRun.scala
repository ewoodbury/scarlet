package com.ewoodbury.scarlet.execution

import java.util.ArrayList
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong, AtomicReference}

import com.ewoodbury.scarlet.columnar.RuntimeFilter.JoinFilter
import com.ewoodbury.scarlet.core.*

/**
 * Binds each [[Plan.TableScan]] once, then the rest of the engine sees wide column partitions.
 *
 * Projection is the columns the relational tree reads, in schema order. Limit is pushed only when
 * a single scan has no filter, sort, aggregate, join, or other row-dropping or reordering operator
 * between it and the limit. A filter that reads scan columns through projections, sorts, and
 * filters is offered to the source as a predicate hint; the engine still evaluates the full
 * residual filter. The cursor is read lazily, one batch at a time, and closed on success, on
 * failure, when the limit is reached, when the read stops early, and when the action ends.
 * `maxInputRows` counts rows the cursor yields, across every scan in the plan, and fails the read
 * as soon as that count passes the limit. Cancellation and timeout are the query's usual
 * checkpoints between batches.
 */
private[execution] object TableScanRun:

  /** One scan's pushed hints, as reported by `explain`. */
  final case class ScanPushdown(
      index: Int,
      projection: Option[Vector[String]],
      predicate: Option[TablePredicate],
      limit: Option[Long],
  )

  /**
   * Rows already held in leaf [[Plan.Source]] partitions. A [[Plan.TableScan]] contributes nothing
   * here; those rows are counted while the cursor is pulled.
   */
  def inMemoryRows(plan: Plan[?]): Long = plan match
    case source: Plan.Source[?] => source.partitions.iterator.map(_.data.size.toLong).sum
    case _: Plan.TableScan => 0L
    case Plan.MapPartitionsOp(source, _) => inMemoryRows(source)
    case Plan.RepartitionOp(source, _) => inMemoryRows(source)
    case Plan.CoalesceOp(source, _) => inMemoryRows(source)
    case Plan.PartitionByOp(source, _) => inMemoryRows(source)
    case Plan.MapOp(source, _) => inMemoryRows(source)
    case Plan.FilterOp(source, _) => inMemoryRows(source)
    case Plan.FlatMapOp(source, _) => inMemoryRows(source)
    case Plan.FlatMapValuesOp(source, _) => inMemoryRows(source)
    case Plan.SortByOp(source, _, _) => inMemoryRows(source)
    case Plan.CoGroupOp(left, right) => inMemoryRows(left) + inMemoryRows(right)
    case Plan.RelOp(_, sources) => sources.iterator.map(inMemoryRows).sum

  /**
   * Binds `plan` and runs `body` with every scan stream open, closing every cursor when `body`
   * returns or fails. Close failures are suppressed on a body failure.
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  def withBound[A, B](
      plan: Plan[A],
      takeRows: Option[Int] = None,
      neededOutput: Option[Set[Int]] = None,
  )(body: Plan[A] => B): B =
    val input = InputRows(inMemoryRows(plan))
    input.scoped {
      val bound: Plan[A] = rewrite(plan, takeRows, input, neededOutput) match
        case same if same eq plan => plan
        case rewritten =>
          // The rewrite replaces a wide scan with a wide column source and leaves every other
          // element type untouched, so the plan's element type is unchanged.
          rewritten.asInstanceOf[Plan[A]]
      body(bound)
    }

  private def rewrite(
      plan: Plan[?],
      takeRows: Option[Int],
      input: InputRows,
      neededOutput: Option[Set[Int]],
  ): Plan[?] = plan match
    case scan: Plan.TableScan =>
      val projection = projectionFor(scan.source.schema, neededOutput)
      readSource(scan, projection, takeRows.map(_.toLong), None, input)
    case op: Plan.RelOp[?] =>
      val sources = rewriteSources(op.rel, op.sources, takeRows, input, neededOutput)
      if samePlans(sources, op.sources) then op
      else replaceSources(op, sources)
    case op: Plan.MapOp[?, ?] =>
      unary(op, op.source, input)(child => op.copy(source = child))
    case op: Plan.FilterOp[?] =>
      unary(op, op.source, input)(child => op.copy(source = child))
    case op: Plan.FlatMapOp[?, ?] =>
      unary(op, op.source, input)(child => op.copy(source = child))
    case op: Plan.MapPartitionsOp[?, ?] =>
      unary(op, op.source, input)(child => op.copy(source = child))
    case op: Plan.RepartitionOp[?] =>
      unary(op, op.source, input)(child => op.copy(source = child))
    case op: Plan.CoalesceOp[?] =>
      unary(op, op.source, input)(child => op.copy(source = child))
    case op: Plan.SortByOp[?, ?] =>
      unary(op, op.source, input)(child => op.copy(source = child))
    case other => other

  /**
   * A row-path step over a lazy scan. The scan below it is bound with no pushed limit, because the
   * step may drop, add, or reorder rows; the step itself is kept.
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def unary[A](op: Plan[?], source: Plan[A], input: InputRows)(
      wrap: Plan[A] => Plan[?],
  ): Plan[?] =
    val child = rewrite(source, None, input, None)
    // The child keeps its element type: a scan is replaced by a wide column source of wide rows.
    if child eq source then op else wrap(child.asInstanceOf[Plan[A]])

  private def samePlans(left: Vector[Plan[?]], right: Vector[Plan[?]]): Boolean =
    left.corresponds(right)((one, other) => one eq other)

  /**
   * `RelOp`'s element type is not a field. A wildcard plan's `copy` is inferred as `Any`, and the
   * only way back to the original plan type is the cast in [[withBound]].
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def replaceSources(op: Plan.RelOp[?], sources: Vector[Plan[?]]): Plan[?] =
    op.copy(sources = sources)

  private def rewriteSources(
      rel: Rel,
      sources: Vector[Plan[?]],
      takeRows: Option[Int],
      input: InputRows,
      neededOutput: Option[Set[Int]],
  ): Vector[Plan[?]] =
    val single = scanCount(rel) == 1
    val schema = sources.collectFirst { case scan: Plan.TableScan =>
      scan.source.schema
    }
    val needed = sourceNeeds(rel, sources, neededOutput)
    val limit = if single then pushedLimit(rel, takeRows) else None
    val predicate =
      if single then schema.flatMap(fields => pushedPredicate(rel, fields)) else None
    sources.zipWithIndex.map { (source, index) =>
      source match
        case scan: Plan.TableScan =>
          val projection = projectionFor(scan.source.schema, needed.lift(index).flatten)
          readSource(scan, projection, limit, predicate, input)
        case other => rewrite(other, None, input, None)
    }

  private def readSource(
      scan: Plan.TableScan,
      projection: Option[Vector[String]],
      limit: Option[Long],
      predicate: Option[TablePredicate],
      input: InputRows,
  ): Plan.Source[Row] =
    val schema = scan.source.schema
    val asked = checkedProjection(schema, projection)
    CancellationToken.checkCurrent()
    val stream = new ScanPartitions(schema, scan.source, asked, limit, predicate, input)
    input.track(stream)
    Plan.Source(stream, Plan.SourceDescriptor.Columns)

  /**
   * Installs a runtime filter on a streamed scan before it is opened. The scan combines the
   * filter's range hint with its static predicate and opens its cursor with both; the join still
   * filters the probe batches with the range and bloom before probing. A non-streamed source or an
   * already opened scan returns false and ignores the hint.
   */
  private[execution] def installRuntimeFilter(
      parts: Seq[Partition[?]],
      filter: JoinFilter,
      columnName: String,
  ): Boolean = parts match
    case stream: ScanPartitions => stream.install(filter, columnName)
    case _ => false

  private final case class ScanRuntimeFilter(filter: JoinFilter, columnName: String)

  /** The pushed hints for every table scan in `plan`, without scanning anything. */
  def pushdowns(plan: Plan[?]): Vector[ScanPushdown] = plan match
    case _: Plan.TableScan => Vector(ScanPushdown(0, None, None, None))
    case Plan.RelOp(rel, sources) =>
      val single = scanCount(rel) == 1
      val schema = sources.collectFirst { case scan: Plan.TableScan => scan.source.schema }
      val needed = sourceNeeds(rel, sources, None)
      val limit = if single then pushedLimit(rel, None) else None
      val predicate =
        if single then schema.flatMap(fields => pushedPredicate(rel, fields)) else None
      val scans = sources.zipWithIndex.collect { case (scan: Plan.TableScan, sourceIndex) =>
        (scan, sourceIndex)
      }
      scans.zipWithIndex.map { case ((scan, sourceIndex), index) =>
        val projection = projectionFor(scan.source.schema, needed.lift(sourceIndex).flatten)
        if single then ScanPushdown(index, projection, predicate, limit)
        else ScanPushdown(index, projection, None, None)
      }
    case Plan.MapOp(source, _) => pushdowns(source)
    case Plan.FilterOp(source, _) => pushdowns(source)
    case Plan.FlatMapOp(source, _) => pushdowns(source)
    case Plan.MapPartitionsOp(source, _) => pushdowns(source)
    case Plan.RepartitionOp(source, _) => pushdowns(source)
    case Plan.CoalesceOp(source, _) => pushdowns(source)
    case Plan.SortByOp(source, _, _) => pushdowns(source)
    case Plan.CoGroupOp(left, right) => pushdowns(left) ++ pushdowns(right)
    case _ => Vector.empty[ScanPushdown]

  /** A readable predicate for `explain`, using only public column names and cells. */
  def describePredicate(predicate: TablePredicate): String = predicate match
    case TablePredicate.Compare(column, op, value) =>
      s"$column ${describeOp(op)} ${describeCell(value)}"
    case TablePredicate.IsNull(column) => s"$column IS NULL"
    case TablePredicate.IsNotNull(column) => s"$column IS NOT NULL"
    case TablePredicate.And(left, right) =>
      s"${describePredicate(left)} AND ${describePredicate(right)}"
    case TablePredicate.Or(left, right) =>
      s"(${describePredicate(left)} OR ${describePredicate(right)})"
    case TablePredicate.Not(input) => s"NOT (${describePredicate(input)})"

  private def describeOp(op: TableCompareOp): String = op match
    case TableCompareOp.Gt => ">"
    case TableCompareOp.Ge => ">="
    case TableCompareOp.Lt => "<"
    case TableCompareOp.Le => "<="
    case TableCompareOp.Eq => "="
    case TableCompareOp.Ne => "<>"
    case TableCompareOp.Like => "LIKE"
    case TableCompareOp.Unlike => "NOT LIKE"

  private def describeCell(cell: Cell): String = cell match
    case Cell.Int32(value) => value.toString
    case Cell.Int64(value) => value.toString
    case Cell.Float64(value) => value.toString
    case Cell.Float32(value) => value.toString
    case Cell.Bool(value) => value.toString
    case Cell.Utf8(value) => "'" + value.replace("'", "''") + "'"
    case Cell.Date(days) => s"date($days)"
    case Cell.Timestamp(micros) => s"timestamp($micros)"
    case Cell.Time(micros) => s"time($micros)"
    case Cell.Binary(value) => s"binary(${value.length} bytes)"
    case Cell.Uuid(msb, lsb) => s"uuid(${java.util.UUID(msb, lsb)})"
    case Cell.Decimal(_, scale, value) => s"$value scale $scale"
    case Cell.Null => "NULL"

  private def pushedPredicate(rel: Rel, fields: Vector[ColumnField]): Option[TablePredicate] =
    rel match
      case _: Rel.Scan => None
      case Rel.Filter(input, column, compare) =>
        val below = pushedPredicate(input, fields)
        val own =
          if pathClear(input) then
            originOf(input, column, fields.size)
              .flatMap(ordinal => convertPredicate(fields, ordinal, compare))
          else None
        (below, own) match
          case (Some(left), Some(right)) => Some(TablePredicate.And(left, right))
          case (Some(one), None) => Some(one)
          case (None, Some(one)) => Some(one)
          case (None, None) => None
      case Rel.Project(input, _, None) => pushedPredicate(input, fields)
      case Rel.Limit(input, _, _) => pushedPredicate(input, fields)
      case Rel.Sort(input, _, None) => pushedPredicate(input, fields)
      case Rel.Distinct(input) => pushedPredicate(input, fields)
      case _ => None

  /** True when a filter's input reads the scan's columns without crossing a row barrier. */
  private def pathClear(rel: Rel): Boolean = rel match
    case _: Rel.Scan => true
    case Rel.Filter(input, _, _) => pathClear(input)
    case Rel.Project(input, _, None) => pathClear(input)
    case Rel.Sort(input, _, None) => pathClear(input)
    case Rel.Distinct(input) => pathClear(input)
    case _ => false

  /** The scan ordinal a column of `rel` reads, or `None` for a computed or barrier column. */
  private def originOf(rel: Rel, ordinal: Int, width: Int): Option[Int] = rel match
    case _: Rel.Scan => Option.when(ordinal >= 0 && ordinal < width)(ordinal)
    case Rel.Filter(input, _, _) => originOf(input, ordinal, width)
    case Rel.Project(input, spec, None) =>
      spec.lift(ordinal).flatMap { (expr, _) =>
        expr match
          case Expr.Col(source) => originOf(input, source, width)
          case _ => None
      }
    case Rel.Sort(input, _, None) => originOf(input, ordinal, width)
    case Rel.Limit(input, _, _) => originOf(input, ordinal, width)
    case Rel.Distinct(input) => originOf(input, ordinal, width)
    case _ => None

  private def convertPredicate(
      fields: Vector[ColumnField],
      ordinal: Int,
      compare: ColumnCompare,
  ): Option[TablePredicate] =
    fields.lift(ordinal).flatMap { field =>
      if !compare.allows(field.kind) then None
      else
        val op = convertOp(compare.op)
        val literal = compare.literal
        val absence = literal == ColumnLiteral.Bool(false) && compare.op == CompareOp.Ne &&
          field.kind != ColumnKind.Bool
        if absence then None
        else convertLiteral(literal).map(value => TablePredicate.Compare(field.name, op, value))
    }

  private def convertOp(op: CompareOp): TableCompareOp = op match
    case CompareOp.Gt => TableCompareOp.Gt
    case CompareOp.Ge => TableCompareOp.Ge
    case CompareOp.Lt => TableCompareOp.Lt
    case CompareOp.Le => TableCompareOp.Le
    case CompareOp.Eq => TableCompareOp.Eq
    case CompareOp.Ne => TableCompareOp.Ne
    case CompareOp.Like => TableCompareOp.Like
    case CompareOp.Unlike => TableCompareOp.Unlike

  private def convertLiteral(literal: ColumnLiteral): Option[Cell] = literal match
    case ColumnLiteral.Int32(value) => Some(Cell.Int32(value))
    case ColumnLiteral.Int64(value) => Some(Cell.Int64(value))
    case ColumnLiteral.Float64(value) => Some(Cell.Float64(value))
    case ColumnLiteral.Float32(value) => Some(Cell.Float32(value))
    case ColumnLiteral.Bool(value) => Some(Cell.Bool(value))
    case ColumnLiteral.Utf8(value) => Some(Cell.Utf8(value))
    case ColumnLiteral.Date(days) => Some(Cell.Date(days))
    case ColumnLiteral.Timestamp(micros) => Some(Cell.Timestamp(micros))
    case ColumnLiteral.Time(micros) => Some(Cell.Time(micros))
    case ColumnLiteral.Binary(value) => Some(Cell.Binary(value))
    case ColumnLiteral.Uuid(msb, lsb) => Some(Cell.Uuid(msb, lsb))
    case ColumnLiteral.Decimal(precision, scale, value) =>
      Some(Cell.Decimal(precision, scale, value))
    case _ => None

  /**
   * A lazy, single-pass sequence of batch partitions pulled from one open cursor. Each yielded
   * partition is a [[WideColumns]] batch aligned to the source schema; the cursor closes as soon
   * as the limit is met, on exhaustion, on failure, or when [[close]] is called.
   */
  private final class ScanPartitions(
      val schema: Vector[ColumnField],
      source: TableSource,
      projection: Option[Vector[String]],
      limit: Option[Long],
      basePredicate: Option[TablePredicate],
      input: InputRows,
  ) extends StreamedPartitions:
    private val closed = new AtomicBoolean(false)
    private val claimed = new AtomicBoolean(false)
    private val finished = new AtomicBoolean(false)
    private val rows = new AtomicLong(0L)
    private val pending = new AtomicReference[Option[Partition[Row]]](None)
    private val cursor = new AtomicReference[Option[ColumnarCursor]](None)
    private val runtime = new AtomicReference[Option[ScanRuntimeFilter]](None)

    def install(filter: JoinFilter, columnName: String): Boolean =
      if closed.get() || finished.get() || cursor.get().isDefined then false
      else
        runtime.set(Some(ScanRuntimeFilter(filter, columnName)))
        true

    override def close(): Unit =
      if closed.compareAndSet(false, true) then cursor.getAndSet(None).foreach(_.close())

    private def ensureCursor(): Option[ColumnarCursor] =
      cursor.get() match
        case Some(opened) => Some(opened)
        case None =>
          if closed.get() then None
          else
            val opened = source.scan(projection, limit, combinedPredicate())
            cursor.set(Some(opened))
            if closed.get() then
              cursor.getAndSet(None).foreach(_.close())
              None
            else Some(opened)

    private def combinedPredicate(): Option[TablePredicate] =
      val runtimePredicate = runtime.get().flatMap { entry =>
        entry.filter.tablePredicate(entry.columnName)
      }
      (basePredicate, runtimePredicate) match
        case (Some(left), Some(right)) => Some(TablePredicate.And(left, right))
        case (Some(one), None) => Some(one)
        case (None, Some(one)) => Some(one)
        case (None, None) => None

    override def knownSize: Int = -1

    override def length: Int = iterator.toVector.length

    override def apply(index: Int): Partition[Row] = iterator.drop(index).next()

    override def iterator: Iterator[Partition[Row]] =
      if !claimed.compareAndSet(false, true) then
        throw new IllegalStateException("a table scan can be read only once")
      new Iterator[Partition[Row]]:
        def hasNext: Boolean =
          pending.get() match
            case Some(_) => true
            case None =>
              pull() match
                case Some(part) =>
                  pending.set(Some(part))
                  true
                case None => false

        def next(): Partition[Row] =
          if !hasNext then throw new NoSuchElementException("table scan has no more batches")
          else
            pending.getAndSet(None) match
              case Some(part) => part
              case None => throw new NoSuchElementException("table scan has no more batches")

    private def pull(): Option[Partition[Row]] =
      if finished.get() || closed.get() then None
      else if limit.exists(rows.get() >= _) then
        close()
        None
      else
        try
          CancellationToken.checkCurrent()
          ensureCursor() match
            case None =>
              val _ = finished.set(true)
              close()
              None
            case Some(active) =>
              if !active.hasNext then
                val _ = finished.set(true)
                close()
                None
              else
                val aligned = align(schema, projection, active.next())
                input.add(aligned.length.toLong)
                val room = limit match
                  case Some(cap) =>
                    val left = cap - rows.get()
                    if left <= 0L then 0
                    else if left >= aligned.length.toLong then aligned.length
                    else left.toInt
                  case None => aligned.length
                if room <= 0 then
                  val _ = finished.set(true)
                  close()
                  None
                else
                  val kept =
                    if room < aligned.length then aligned.slice(0, room) else aligned
                  val total = rows.addAndGet(kept.length.toLong)
                  if limit.exists(total >= _) then
                    val _ = finished.set(true)
                    close()
                  Some(Partition(kept))
        catch
          case error =>
            try close()
            catch case closing => error.addSuppressed(closing)
            throw error

  private def align(
      schema: Vector[ColumnField],
      projection: Option[Vector[String]],
      batch: ColumnarBatch,
  ): WideColumns =
    val names = projection.getOrElse(schema.map(_.name))
    val found = batch.fields.map(_.name)
    if found != names then
      throw ScarletFailure.user(
        s"scan returned columns ${found.mkString(", ")}, expected ${names.mkString(", ")}",
      )
    val byName = names.zipWithIndex.toMap
    val inputs = schema.map { field =>
      byName.get(field.name) match
        case Some(ordinal) =>
          val found = columnField(batch.fields, ordinal)
          if found.kind != field.kind then
            throw ScarletFailure.user(
              s"column ${field.name} is ${found.kind}, expected ${field.kind}",
            )
          WideInput.ofCells(field, cellsOf(batch, ordinal))
        case None =>
          WideInput.ofCells(field, Vector.fill(batch.length)(Cell.Null))
    }
    WideColumns(inputs)

  private def columnField(fields: Vector[ColumnField], ordinal: Int): ColumnField =
    fields.lift(ordinal) match
      case Some(field) => field
      case None =>
        throw ScarletFailure.user(s"column $ordinal is not in the batch")

  private def cellsOf(batch: ColumnarBatch, ordinal: Int): Vector[Cell] =
    val kind = columnField(batch.fields, ordinal).kind
    val present = batch.presence(ordinal)
    Vector.tabulate(batch.length) { row =>
      if row >= present.length || !present(row) then Cell.Null
      else
        kind match
          case ColumnKind.Int32 => Cell.Int32(batch.ints(ordinal)(row))
          case ColumnKind.Int64 => Cell.Int64(batch.longs(ordinal)(row))
          case ColumnKind.Float64 => Cell.Float64(batch.doubles(ordinal)(row))
          case ColumnKind.Float32 => Cell.Float32(batch.floats(ordinal)(row))
          case ColumnKind.Bool => Cell.Bool(batch.bools(ordinal)(row))
          case ColumnKind.Utf8 => Cell.Utf8(batch.strings(ordinal)(row))
          case ColumnKind.Decimal(precision, scale) =>
            Cell.Decimal(precision, scale, batch.longs(ordinal)(row))
          case ColumnKind.Date => Cell.Date(batch.dates(ordinal)(row))
          case ColumnKind.Timestamp => Cell.Timestamp(batch.timestamps(ordinal)(row))
          case ColumnKind.Time => Cell.Time(batch.times(ordinal)(row))
          case ColumnKind.Binary => Cell.Binary(batch.binaries(ordinal)(row))
          case ColumnKind.Uuid =>
            Cell.Uuid(batch.uuidMsbs(ordinal)(row), batch.uuidLsbs(ordinal)(row))
    }

  private def checkedProjection(
      schema: Vector[ColumnField],
      projection: Option[Vector[String]],
  ): Option[Vector[String]] =
    projection match
      case None => None
      case Some(names) if names.isEmpty =>
        throw ScarletFailure.user("projection must name a column")
      case Some(names) if names.distinct.size != names.size =>
        throw ScarletFailure.user("projection names must be unique")
      case Some(names) =>
        names.foreach { name =>
          if !schema.exists(_.name == name) then
            throw ScarletFailure.user(s"column $name is not in the table")
        }
        if names.size == schema.size then None else Some(names)

  private def pushedLimit(rel: Rel, takeRows: Option[Int]): Option[Long] =
    val fromPlan = limitOf(rel)
    val fromTake = if prefix(rel) then takeRows.map(_.toLong) else None
    (fromPlan, fromTake) match
      case (Some(planLimit), Some(take)) => Some(math.min(planLimit, take))
      case (Some(planLimit), None) => Some(planLimit)
      case (None, Some(take)) => Some(take)
      case (None, None) => None

  /** Rows a limit may ask of the scan when nothing between them drops or reorders rows. */
  private def limitOf(rel: Rel): Option[Long] = rel match
    case Rel.Limit(input, count, skip) if prefix(input) =>
      val here = skip.toLong + count.toLong
      limitOf(input).map(inner => math.min(inner, here)).orElse(Some(here))
    case Rel.Project(input, _, None) => limitOf(input)
    case _ => None

  private def prefix(rel: Rel): Boolean = rel match
    case _: Rel.Scan => true
    case Rel.Project(input, _, None) => prefix(input)
    case Rel.Limit(input, _, _) => prefix(input)
    case _ => false

  /**
   * Columns each leaf scan must return, in leaf order. `None` for a leaf means every column: the
   * tree reads them all, or a node this walk does not name sits on the path. A node that reads no
   * column (a global `count(*)`) yields an empty set; [[projectionFor]] still asks for one narrow
   * column because a table scan always yields at least one.
   */
  private def sourceNeeds(
      rel: Rel,
      sources: Vector[Plan[?]],
      output: Option[Set[Int]],
  ): Vector[Option[Set[Int]]] =
    val leaves = columnsNeededLeaves(rel, output)
    if leaves.size == sources.size then leaves else Vector.fill(sources.size)(None)

  private def columnsNeededLeaves(
      rel: Rel,
      output: Option[Set[Int]],
  ): Vector[Option[Set[Int]]] = rel match
    case _: Rel.Scan => Vector(output)
    case _: Rel.ElemScan => Vector(None)
    case Rel.Project(input, spec, None) =>
      val next = output match
        case None => Some(spec.flatMap((expr, _) => Expr.columns(expr)).toSet)
        case Some(ordinals) =>
          if ordinals.exists(ordinal => ordinal < 0 || ordinal >= spec.size) then None
          else
            Some(
              ordinals.flatMap { ordinal =>
                spec.lift(ordinal).toList.flatMap((expr, _) => Expr.columns(expr))
              },
            )
      columnsNeededLeaves(input, next)
    case Rel.Project(input, _, Some(_)) =>
      allLeaves(rel)
    case Rel.Filter(input, column, _) =>
      columnsNeededLeaves(input, output.map(_ + column))
    case Rel.FilterOpaque(_, _, _) =>
      allLeaves(rel)
    case Rel.Aggregate(input, keys, measures, None) =>
      val used = (keys ++ measures.map(_.source)).toSet
      columnsNeededLeaves(input, Some(used))
    case Rel.Aggregate(_, _, _, Some(_)) =>
      allLeaves(rel)
    case Rel.Sort(input, keys, None) =>
      columnsNeededLeaves(input, output.map(_ ++ keys.map(_.ordinal)))
    case Rel.Sort(_, _, Some(_)) =>
      allLeaves(rel)
    case Rel.Limit(input, _, _) =>
      columnsNeededLeaves(input, output)
    case Rel.Distinct(_) =>
      allLeaves(rel)
    case Rel.Union(left, right) =>
      columnsNeededLeaves(left, output) ++ columnsNeededLeaves(right, output)
    case Rel.Intersect(left, right, _) =>
      allLeaves(left) ++ allLeaves(right)
    case Rel.Except(left, right, _) =>
      allLeaves(left) ++ allLeaves(right)
    case Rel.Window(input, partitions, keys, calls, _) =>
      val width = widthOf(input)
      width match
        case None => allLeaves(rel)
        case Some(inputWidth) =>
          val total = inputWidth + calls.size
          val needed = output match
            case None => None
            case Some(ordinals) if ordinals.exists(ordinal => ordinal < 0 || ordinal >= total) =>
              None
            case Some(ordinals) =>
              val direct = ordinals.filter(_ < inputWidth)
              val callColumns = calls.flatMap(call => windowColumns(call.fn)).toSet
              Some(direct ++ callColumns ++ partitions ++ keys.map(_.ordinal))
          columnsNeededLeaves(input, needed)
    case join: Rel.Join =>
      joinColumns(join, output)
    case _ => allLeaves(rel)

  private def joinColumns(
      join: Rel.Join,
      output: Option[Set[Int]],
  ): Vector[Option[Set[Int]]] =
    val Rel.Join(left, right, leftKey, rightKey, _, _, place, _) = join
    if place != JoinPlace.Wide then allLeaves(join)
    else
      (widthOf(left), widthOf(right)) match
        case (Some(leftWidth), Some(rightWidth)) =>
          output match
            case None =>
              columnsNeededLeaves(left, None) ++ columnsNeededLeaves(right, None)
            case Some(ordinals)
                if ordinals
                  .exists(ordinal => ordinal < 0 || ordinal >= leftWidth + rightWidth - 1) =>
              allLeaves(join)
            case Some(ordinals) =>
              val leftNeeded = ordinals.filter(_ < leftWidth) + leftKey.ordinal
              val rightNeeded = ordinals.flatMap { ordinal =>
                if ordinal < leftWidth then None
                else
                  val slot = ordinal - leftWidth
                  if slot >= 0 && slot < rightWidth - 1 then
                    Some(if slot < rightKey.ordinal then slot else slot + 1)
                  else None
              } + rightKey.ordinal
              columnsNeededLeaves(left, Some(leftNeeded)) ++
                columnsNeededLeaves(right, Some(rightNeeded))
        case _ => allLeaves(join)

  private def allLeaves(rel: Rel): Vector[Option[Set[Int]]] =
    Vector.fill(scanCount(rel))(None)

  private def widthOf(rel: Rel): Option[Int] =
    WideFields.knownRel(rel).map(_.size)

  private def windowColumns(fn: WindowFn): Set[Int] =
    val column = fn match
      case WindowFn.Sum(source) => Some(source)
      case WindowFn.Count(source) => Some(source)
      case WindowFn.Avg(source) => Some(source)
      case WindowFn.Lag(source, _, _, _) => Some(source)
      case WindowFn.Lead(source, _, _, _) => Some(source)
      case WindowFn.FirstValue(source, _) => Some(source)
      case WindowFn.LastValue(source, _) => Some(source)
      case WindowFn.RowNumber | WindowFn.Rank | WindowFn.DenseRank | WindowFn.CountStar => None
    column.toSet

  private def projectionFor(
      schema: Vector[ColumnField],
      needed: Option[Set[Int]],
  ): Option[Vector[String]] =
    needed match
      case None => None
      case Some(ordinals) =>
        if ordinals.exists(ordinal => ordinal < 0 || ordinal >= schema.size) then None
        else if ordinals.isEmpty then narrowest(schema)
        else if ordinals.size >= schema.size then None
        else
          Some(
            schema.zipWithIndex.collect {
              case (field, ordinal) if ordinals.contains(ordinal) => field.name
            },
          )

  private def narrowest(schema: Vector[ColumnField]): Option[Vector[String]] =
    schema.headOption.map { first =>
      val best = schema.drop(1).foldLeft(first) { (found, field) =>
        if widthRank(field.kind) < widthRank(found.kind) then field else found
      }
      Vector(best.name)
    }

  private def widthRank(kind: ColumnKind): Int = kind match
    case ColumnKind.Bool => 0
    case ColumnKind.Int32 | ColumnKind.Date | ColumnKind.Float32 => 1
    case ColumnKind.Int64 | ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Float64 |
        ColumnKind.Decimal(_, _) =>
      2
    case ColumnKind.Utf8 | ColumnKind.Binary | ColumnKind.Uuid => 3

  private def scanCount(rel: Rel): Int = rel match
    case _: Rel.Scan | _: Rel.ElemScan => 1
    case Rel.Join(left, right, _, _, _, _, _, _) => scanCount(left) + scanCount(right)
    case Rel.Union(left, right) => scanCount(left) + scanCount(right)
    case Rel.Intersect(left, right, _) => scanCount(left) + scanCount(right)
    case Rel.Except(left, right, _) => scanCount(left) + scanCount(right)
    case Rel.Filter(input, _, _) => scanCount(input)
    case Rel.FilterOpaque(input, _, _) => scanCount(input)
    case Rel.Project(input, _, _) => scanCount(input)
    case Rel.Aggregate(input, _, _, _) => scanCount(input)
    case Rel.Sort(input, _, _) => scanCount(input)
    case Rel.Limit(input, _, _) => scanCount(input)
    case Rel.Distinct(input) => scanCount(input)
    case Rel.Window(input, _, _, _, _) => scanCount(input)

  /** Pulled scan rows plus in-memory leaf rows, checked against `maxInputRows`. */
  private final class InputRows(initial: Long):
    private val read = new java.util.concurrent.atomic.AtomicLong(initial)
    private val streams = new ArrayList[ScanPartitions]()

    def add(batchRows: Long): Unit =
      val observed = read.addAndGet(batchRows)
      QueryOptions.current.maxInputRows.foreach { limit =>
        if observed > limit then throw new RowLimitExceededException(limit, observed, input = true)
      }

    def track(stream: ScanPartitions): Unit =
      val _ = streams.add(stream)

    /**
     * Runs `body`, then closes every scan cursor; a body failure keeps close failures suppressed.
     */
    def scoped[A](body: => A): A =
      try
        val value = body
        closeAll()
        value
      catch
        case error =>
          closeSuppressed(error)
          throw error

    private def closeAll(): Unit =
      val failure = new AtomicReference[Option[Throwable]](None)
      streams.forEach { stream =>
        try stream.close()
        catch
          case error =>
            val _ = failure.getAndUpdate { current =>
              current match
                case Some(existing) =>
                  existing.addSuppressed(error)
                  current
                case None => Some(error)
            }
      }
      failure.get() match
        case Some(error) => throw error
        case None => ()

    private def closeSuppressed(error: Throwable): Unit =
      streams.forEach { stream =>
        try stream.close()
        catch case closing => error.addSuppressed(closing)
      }
