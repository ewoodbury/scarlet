package com.ewoodbury.scarlet.execution

import java.lang.invoke.{MethodHandle, MethodHandles, MethodType}
import java.util.ArrayList
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong, AtomicReference}

import com.ewoodbury.scarlet.columnar.internal.RuntimeFilter.JoinFilter
import com.ewoodbury.scarlet.columnar.internal.{ColumnBatch, WideBatch, WideDistinct}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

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
   * Distinct count of one column of a bare [[Plan.TableScan]], read from that column alone.
   *
   * [[None]] when `plan` is not a bare scan, the ordinal is outside the schema, or the kind has no
   * unboxed set. The cursor is the source's projected scan, so unread columns are not decoded and
   * are not padded into null columns. Nulls are skipped. An empty scan counts as zero.
   */
  private[execution] def countProjected(plan: Plan[Row], ordinal: Int): Option[Long] =
    plan match
      case scan: Plan.TableScan =>
        scan.source.schema.lift(ordinal).flatMap { field =>
          if projectedDistinct(field.kind) then Some(countColumn(scan.source, field)) else None
        }
      case _ => None

  private def projectedDistinct(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Float32 |
        ColumnKind.Utf8 | ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time |
        ColumnKind.Binary | ColumnKind.Uuid =>
      true
    case _ => false

  private def countColumn(source: TableSource, field: ColumnField): Long =
    val cursor = source.scan(Some(Vector(field.name)), None, None)
    val input = InputRows(0L)
    val encoded = new ArrayList[ColumnBatch]()
    try
      while cursor.hasNext do
        CancellationToken.checkCurrent()
        val batch = cursor.next()
        val names = batch.fields.map(_.name)
        if names != Vector(field.name) then
          throw ScarletFailure.user(
            s"scan returned columns ${names.mkString(", ")}, expected ${field.name}",
          )
        input.add(batch.rowCount.toLong)
        val column = WideInput
          .fromBatch(field, batch, 0)
          .getOrElse(WideInput.ofCells(field, cellsOf(batch, 0)))
        val _ = encoded.add(WideBatch.encode(WideColumns(Vector(column))))
      val _ = cursor.close()
      // Float count stays off [[WideDistinct.count]], which still refuses those kinds.
      if field.kind == ColumnKind.Float64 || field.kind == ColumnKind.Float32 then
        WideDistinct.countByBits(copied(encoded), 0, field.kind)
      else WideDistinct.count(copied(encoded), 0, field.kind)
    catch
      case error =>
        try cursor.close()
        catch case closing => error.addSuppressed(closing)
        throw error

  private def copied(encoded: ArrayList[ColumnBatch]): Vector[ColumnBatch] =
    Vector.tabulate(encoded.size)(index => encoded.get(index))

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
      val bound: Plan[A] = metadata(plan, neededOutput) match
        case Some(fast) =>
          CancellationToken.checkCurrent()
          /* The footer answer is a wide row plan. Count and collect both enter here as
           * `Plan[Row]`. */
          fast.asInstanceOf[Plan[A]]
        case None =>
          rewrite(plan, takeRows, input, neededOutput) match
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
    private val nulls = new NullPool()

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
                val aligned = align(schema, projection, active.next(), nulls)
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
      nulls: NullPool,
  ): WideColumns =
    val names = projection.getOrElse(schema.map(_.name))
    val found = batch.fields.map(_.name)
    if found != names then
      throw ScarletFailure.user(
        s"scan returned columns ${found.mkString(", ")}, expected ${names.mkString(", ")}",
      )
    val byName = names.zipWithIndex.toMap
    val pool = if projection.isEmpty then None else Some(nulls.at(batch.length))
    val inputs = schema.map { field =>
      byName.get(field.name) match
        case Some(column) =>
          val found = columnField(batch.fields, column)
          if found.kind != field.kind then
            throw ScarletFailure.user(
              s"column ${field.name} is ${found.kind}, expected ${field.kind}",
            )
          ScanInputs
            .owned(field, batch, column)
            .orElse(WideInput.fromBatch(field, batch, column))
            .getOrElse(WideInput.ofCells(field, cellsOf(batch, column)))
        case None =>
          pool match
            case Some(arrays) => arrays.input(field)
            case None => WideInput.allNull(field, batch.length)
    }
    WideColumns(inputs)

  /**
   * Reusable all-null arrays per batch length. Every value is a null placeholder that the wide
   * path never writes, so missing projected columns can share these arrays and skip the per-field
   * fill, clone, and validation that `WideInput.allNull` performs for each batch.
   */
  /* All-null string/binary arrays are never written after their fill, so one per length serves all
   * partitions. */
  private val sharedStrings = new java.util.concurrent.ConcurrentHashMap[Int, Array[String]]()
  private val sharedBinaries =
    new java.util.concurrent.ConcurrentHashMap[Int, Array[BinaryBytes]]()
  private final class NullArrays(length: Int):
    lazy val present = new Array[Boolean](length)
    lazy val ints = new Array[Int](length)
    lazy val longs = new Array[Long](length)
    lazy val doubles = new Array[Double](length)
    lazy val floats = new Array[Float](length)
    lazy val bools = new Array[Boolean](length)
    lazy val strings: Array[String] =
      sharedStrings.computeIfAbsent(length, (len: Int) => Array.fill(len)(""))
    lazy val binaries: Array[BinaryBytes] =
      sharedBinaries.computeIfAbsent(length, (len: Int) => Array.fill(len)(BinaryBytes.empty))
    private val inputs = new java.util.HashMap[ColumnField, WideInput]()

    def input(field: ColumnField): WideInput =
      Option(inputs.get(field)).getOrElse {
        val built = allNull(field, this)
        val _ = inputs.put(field, built)
        built
      }

  private final class NullPool:
    private val arrays = new java.util.HashMap[Int, NullArrays]()

    def at(length: Int): NullArrays =
      Option(arrays.get(length)).getOrElse {
        val built = new NullArrays(length)
        val _ = arrays.put(length, built)
        built
      }

  private def allNull(field: ColumnField, pool: NullArrays): WideInput =
    field.kind match
      case ColumnKind.Int32 =>
        WideInput.ownedNullableInts(field.name, pool.ints, pool.present)
      case ColumnKind.Int64 =>
        WideInput.ownedNullableLongs(field.name, pool.longs, pool.present)
      case ColumnKind.Float64 =>
        WideInput.ownedNullableDoubles(field.name, pool.doubles, pool.present)
      case ColumnKind.Float32 =>
        WideInput.ownedNullableFloats(field.name, pool.floats, pool.present)
      case ColumnKind.Bool =>
        WideInput.ownedNullableBools(field.name, pool.bools, pool.present)
      case ColumnKind.Utf8 =>
        WideInput.ownedNullableStrings(field.name, pool.strings, pool.present)
      case ColumnKind.Decimal(precision, scale) =>
        WideInput.ownedNullableDecimals(
          field.name,
          precision,
          scale,
          pool.longs,
          pool.present,
        )
      case ColumnKind.Date =>
        WideInput.nullableDates(field.name, pool.ints, pool.present)
      case ColumnKind.Timestamp =>
        WideInput.nullableTimestamps(field.name, pool.longs, pool.present)
      case ColumnKind.Time =>
        WideInput.nullableTimes(field.name, pool.longs, pool.present)
      case ColumnKind.Binary =>
        WideInput.nullableBinaries(field.name, pool.binaries, pool.present)
      case ColumnKind.Uuid =>
        WideInput.nullableUuids(field.name, pool.longs, pool.longs, pool.present)

  private def columnField(fields: Vector[ColumnField], ordinal: Int): ColumnField =
    fields.lift(ordinal) match
      case Some(field) => field
      case None =>
        throw ScarletFailure.user(s"column $ordinal is not in the batch")

  private def cellsOf(batch: ColumnarBatch, ordinal: Int): Vector[Cell] =
    def cells[A](values: Array[A], present: Array[Boolean])(build: A => Cell): Vector[Cell] =
      Vector.tabulate(batch.length) { row =>
        if row >= present.length || !present(row) then Cell.Null else build(values(row))
      }
    BatchAccess.column(batch, ordinal) match
      case found: WideInt32 => cells(found.values, found.present)(Cell.Int32.apply)
      case found: WideInt64 =>
        val precision = batch.fields.lift(ordinal).map(_.kind) match
          case Some(ColumnKind.Decimal(p, s)) => (p, s)
          case _ => (0, 0)
        if precision._1 == 0 then cells(found.values, found.present)(Cell.Int64.apply)
        else
          val (p, s) = precision
          cells(found.values, found.present)(value => Cell.Decimal(p, s, value))
      case found: WideFloat64 => cells(found.values, found.present)(Cell.Float64.apply)
      case found: WideFloat32 => cells(found.values, found.present)(Cell.Float32.apply)
      case found: WideBool => cells(found.values, found.present)(Cell.Bool.apply)
      case found: WideUtf8 => cells(found.values, found.present)(Cell.Utf8.apply)
      case found: WideDate => cells(found.values, found.present)(Cell.Date.apply)
      case found: WideTimestamp => cells(found.values, found.present)(Cell.Timestamp.apply)
      case found: WideTime => cells(found.values, found.present)(Cell.Time.apply)
      case found: WideBinary => cells(found.values, found.present)(Cell.Binary.apply)
      case found: WideUuid =>
        val msbs = found.msbs
        val lssbs = found.lssbs
        val present = found.present
        Vector.tabulate(batch.length) { row =>
          if row >= present.length || !present(row) then Cell.Null
          else Cell.Uuid(msbs(row), lssbs(row))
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
    case Rel.Distinct(input) =>
      // Distinctness uses every output column, so a parent that keeps one of them still reads
      // the whole distinct input. No output set lets a projection under the distinct name only
      // the columns that projection reads.
      columnsNeededLeaves(input, None)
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

  /**
   * A footer answer for one parquet scan, or none when the plan must read pages. A global
   * min/max/present that cannot be decided does not become a row count.
   */
  private def metadata(plan: Plan[?], needed: Option[Set[Int]]): Option[Plan[?]] =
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

    def rows(source: TableSource): Option[Long] = longCall(rowsOf, Array[Object](source))

    def present(source: TableSource, ordinal: Int): Option[Long] =
      longCall(presentOf, Array[Object](source, Int.box(ordinal)))

    def minimum(source: TableSource, ordinal: Int): Option[Cell] =
      cellCall(minimumOf, Array[Object](source, Int.box(ordinal)))

    def maximum(source: TableSource, ordinal: Int): Option[Cell] =
      cellCall(maximumOf, Array[Object](source, Int.box(ordinal)))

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
