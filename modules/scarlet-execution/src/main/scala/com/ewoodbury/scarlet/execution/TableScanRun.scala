package com.ewoodbury.scarlet.execution

import java.util.ArrayList
import java.util.concurrent.atomic.{AtomicLong, AtomicReference}

import scala.jdk.CollectionConverters.*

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
 * residual filter, except for the tests [[TableScanExact]] hands to a source that applies them
 * exactly. The cursor is read lazily, one batch at a time, and closed on success, on failure, when
 * the limit is reached, when the read stops early, and when the action ends. `maxInputRows` counts
 * rows the cursor yields, across every scan in the plan, and fails the read as soon as that count
 * passes the limit. Cancellation and timeout are the query's usual checkpoints between batches.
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

  /** Kinds [[WideDistinctCount]] does not group in the scan. */
  private def projectedDistinct(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Float64 | ColumnKind.Float32 | ColumnKind.Time | ColumnKind.Binary |
        ColumnKind.Uuid =>
      true
    case _ => false

  private def countColumn(source: TableSource, field: ColumnField): Long =
    val cursor = source.scan(Some(Vector(field.name)), None, None)
    val input = InputRows(0L)
    val encoded = new ArrayList[ColumnBatch]()
    val held = holder()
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
          .getOrElse(WideInput.ofCells(field, TableScanStream.cellsOf(batch, 0)))
        val coded = WideBatch.encode(WideColumns(Vector(column)))
        held.foreach(_.add(coded))
        val _ = encoded.add(coded)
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
    finally held.foreach(_.close())

  /** Holds batches for the running query. None outside of one. */
  private def holder(): Option[MemoryAccount#Holder] =
    MemoryScope.current.collect { case memory: MemoryAccount => new memory.Holder }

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
      val bound: Plan[A] = TableScanFooter.metadata(plan, neededOutput) match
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
      val projection = TableScanProjection.projectionFor(scan.source.schema, neededOutput)
      readSource(scan, projection, takeRows.map(_.toLong), None, Vector.empty, input)
    case op: Plan.RelOp[?] =>
      val split = TableScanExact.split(op.rel, op.sources, neededOutput)
      val sources = rewriteSources(op.rel, split, op.sources, takeRows, input, neededOutput)
      if samePlans(sources, op.sources) then op
      else rebound(op, split.rel, sources)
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
  private def rebound(op: Plan.RelOp[?], rel: Rel, sources: Vector[Plan[?]]): Plan[?] =
    op.copy(rel = rel, sources = sources)

  /** Whether a query reads a struct, list or map of `source`. A table can have many columns. */
  private def nested(source: Plan[?], needed: Option[Set[Int]]): Boolean = source match
    case Plan.TableScan(table) =>
      needed match
        case Some(columns) => columns.exists(at => table.schema.lift(at).exists(nested))
        case None => table.schema.exists(nested)
    case _ => false

  private def nested(field: ColumnField): Boolean = field.kind match
    case _: ColumnKind.Nested => true
    case _ => false

  private def rewriteSources(
      rel: Rel,
      split: TableScanExact.Split,
      sources: Vector[Plan[?]],
      takeRows: Option[Int],
      input: InputRows,
      neededOutput: Option[Set[Int]],
  ): Vector[Plan[?]] =
    val single = TableScanProjection.scanCount(rel) == 1
    // The limit and the hints come from the plan as written; a moved filter drops only a column.
    val needed = TableScanProjection.sourceNeeds(split.rel, sources, neededOutput)
    // A query without nested columns does not load the classes for this.
    val parts =
      if sources.indices.exists(at => sources.lift(at).exists(nested(_, needed.lift(at).flatten)))
      then TableScanParts.of(split.rel, sources, neededOutput)
      else Vector.empty[Option[Map[Int, ColumnPart]]]
    val limit = if single then TableScanProjection.pushedLimit(rel, takeRows) else None
    // Leaf ordinals match `sources` only when every source is a table scan; otherwise the
    // recursive rewrite below binds each scan under its own Rel.
    val allScans = sources.forall(_.isInstanceOf[Plan.TableScan])
    val predicates = perSource[Option[TablePredicate]](sources, allScans, None) { (scan, leaf) =>
      TableScanPredicate.pushedPredicate(split.rel, leaf, scan.source.schema)
    }
    val compares = perSource[Vector[ScanColumnCompare]](sources, allScans, Vector.empty) {
      (scan, leaf) => TableScanPredicate.columnCompares(rel, leaf, scan.source.schema)
    }
    sources.zip(predicates).zip(compares).zipWithIndex.map {
      case (((source, predicate), own), index) =>
        source match
          case scan: Plan.TableScan =>
            val projection =
              TableScanProjection.projectionFor(scan.source.schema, needed.lift(index).flatten)
            val applied = split.of(index)
            val pushed = TableScanExact.predicate(applied, predicate)
            val narrow = parts.lift(index).flatten.fold(scan)(TableScanParts.narrowed(scan, _))
            readSource(narrow, projection, limit, pushed, own, input, applied.map(_.test))
          case other => rewrite(other, None, input, None)
    }

  /**
   * One entry per source: `apply` runs for a table scan while every source is a scan, else
   * `fallback`.
   */
  private def perSource[A](
      sources: Vector[Plan[?]],
      allScans: Boolean,
      fallback: A,
  )(apply: (Plan.TableScan, Int) => A): Vector[A] =
    sources
      .foldLeft((0, Vector.empty[A])) { case ((leaf, accumulated), source) =>
        source match
          case scan: Plan.TableScan if allScans => (leaf + 1, accumulated :+ apply(scan, leaf))
          case _ => (leaf, accumulated :+ fallback)
      }
      ._2

  private def readSource(
      scan: Plan.TableScan,
      projection: Option[Vector[String]],
      limit: Option[Long],
      predicate: Option[TablePredicate],
      compares: Vector[ScanColumnCompare],
      input: InputRows,
      tests: Vector[ScanTest] = Vector.empty,
  ): Plan.Source[Row] =
    val schema = scan.source.schema
    val asked = TableScanProjection.checkedProjection(schema, projection)
    CancellationToken.checkCurrent()
    val stream =
      new TableScanStream.ScanPartitions(
        schema,
        scan.source,
        asked,
        limit,
        predicate,
        compares,
        input,
        tests,
      )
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
    case stream: TableScanStream.ScanPartitions => stream.install(filter, columnName)
    case _ => false
  private[execution] def streamedRows(parts: Seq[Partition[?]]): Option[Long] =
    parts match {
      case stream: TableScanStream.ScanPartitions => stream.footerRows; case _ => None
    }

  /** The tests a bound scan applies itself, which the plan above it no longer holds. */
  private[execution] def streamedTests(parts: Seq[Partition[?]]): Vector[ScanTest] =
    parts match
      case stream: TableScanStream.ScanPartitions => stream.tests
      case _ => Vector.empty[ScanTest]

  /** The footer's inclusive span of one integer-like column, as stored: days, micros, unscaled. */
  private[execution] def streamedRange(
      parts: Seq[Partition[?]],
      column: Int,
  ): Option[(Double, Double)] = parts match
    case stream: TableScanStream.ScanPartitions => stream.footerRange(column)
    case _ => None

  private[execution] final case class ScanRuntimeFilter(filter: JoinFilter, columnName: String)

  /** The pushed hints for every table scan in `plan`, without scanning anything. */
  def pushdowns(plan: Plan[?]): Vector[ScanPushdown] = plan match
    case _: Plan.TableScan => Vector(ScanPushdown(0, None, None, None))
    case Plan.RelOp(rel, sources) =>
      val single = TableScanProjection.scanCount(rel) == 1
      val split = TableScanExact.split(rel, sources)
      val needed = TableScanProjection.sourceNeeds(split.rel, sources, None)
      val limit = if single then TableScanProjection.pushedLimit(rel, None) else None
      val allScans = sources.forall(_.isInstanceOf[Plan.TableScan])
      sources.zipWithIndex
        .foldLeft((0, Vector.empty[ScanPushdown])) {
          case ((leaf, accumulated), (source, sourceIndex)) =>
            source match
              case scan: Plan.TableScan =>
                val projection = TableScanProjection.projectionFor(
                  scan.source.schema,
                  needed.lift(sourceIndex).flatten,
                )
                val hint =
                  if allScans then
                    TableScanPredicate.pushedPredicate(split.rel, leaf, scan.source.schema)
                  else None
                val applied = split.of(sourceIndex)
                val predicate = TableScanExact.predicate(applied, hint)
                (leaf + 1, accumulated :+ ScanPushdown(leaf, projection, predicate, limit))
              case _ => (leaf, accumulated)
        }
        ._2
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
  def describePredicate(predicate: TablePredicate): String =
    TableScanPredicate.describePredicate(predicate)

  /** Cache key for decoded scan batches: same source instance, shape, and pushed hints. */
  private[execution] final case class DecodeKey(
      schema: Vector[ColumnField],
      projection: Option[Vector[String]],
      predicate: Option[TablePredicate],
      compares: Vector[ScanColumnCompare],
  )

  /** Decoded batches for one key, completed only once the populating scan is exhausted. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private final class DecodeEntry(held: Option[MemoryAccount#Holder]):
    private val batches = new ArrayList[WideColumns]()
    private var bytes = 0L
    private var done = false
    private var dropped = false

    /** Batches stored so far, with whether the populating scan has finished them. */
    def snapshot(): Option[(Vector[WideColumns], Boolean)] =
      synchronized {
        if !dropped then Some((Vector.tabulate(batches.size)(batches.get), done)) else None
      }

    def store(batch: WideColumns, estimate: Long, limit: Option[Long]): Boolean =
      synchronized {
        if dropped || done then false
        else if limit.exists(limit => bytes + estimate > limit) then
          abort()
          false
        else
          try
            held.foreach(_.add(batch))
            val _ = batches.add(batch)
            bytes += estimate
            true
          catch
            // The query goes on without the cache.
            case _: MemoryLimitExceededException =>
              abort()
              false
      }

    def complete(): Unit = synchronized { done = true }
    def abort(): Unit = synchronized {
      dropped = true
      batches.forEach(batch => held.foreach(_.drop(batch)))
      batches.clear()
    }

  /** Pulled scan rows plus in-memory leaf rows, checked against `maxInputRows`. */
  private[execution] final class InputRows(initial: Long):
    private val read = new java.util.concurrent.atomic.AtomicLong(initial)
    private val streams = new ArrayList[TableScanStream.ScanPartitions]()
    // Query-scoped only: built in withBound, dropped when the query ends. Keyed by source
    // identity, so a file that changes between queries is never served stale batches.
    private val decodeCache =
      new java.util.IdentityHashMap[TableSource, java.util.HashMap[DecodeKey, DecodeEntry]]()

    def decodeReplay(source: TableSource, key: DecodeKey): Option[(Vector[WideColumns], Boolean)] =
      decodeCache.synchronized {
        Option(decodeCache.get(source)).flatMap { entries =>
          Option(entries.get(key)).flatMap(_.snapshot())
        }
      }

    /** Claims the populating role for `key`; only the first scan for a key stores batches. */
    def beginDecode(source: TableSource, key: DecodeKey): Boolean =
      decodeCache.synchronized {
        val entries = Option(decodeCache.get(source)).getOrElse {
          val built = new java.util.HashMap[DecodeKey, DecodeEntry]()
          val _ = decodeCache.put(source, built)
          built
        }
        if entries.containsKey(key) then false
        else
          val _ = entries.put(key, new DecodeEntry(stored))
          true
      }

    /** Whether another scan of the query wants the same batches. */
    def shared(source: TableSource, key: DecodeKey): Boolean =
      streams.asScala.count(_.reads(source, key)) > 1

    // The stored batches stay until the query ends.
    private val stored = holder()

    def storeDecoded(source: TableSource, key: DecodeKey, batch: WideColumns): Boolean =
      decodeCache.synchronized {
        Option(decodeCache.get(source)).flatMap(entries => Option(entries.get(key))) match
          case Some(entry) =>
            val estimate = batch.length.toLong * (8L * batch.fields.size + 16L)
            entry.store(batch, estimate, QueryOptions.current.memoryLimitBytes)
          case None => false
      }

    def completeDecode(source: TableSource, key: DecodeKey): Unit =
      decodeCache.synchronized {
        Option(decodeCache.get(source)).foreach { entries =>
          Option(entries.get(key)).foreach(_.complete())
        }
      }

    def abortDecode(source: TableSource, key: DecodeKey): Unit =
      decodeCache.synchronized {
        Option(decodeCache.get(source)).foreach { entries =>
          Option(entries.get(key)).foreach(_.abort())
        }
      }

    def add(batchRows: Long): Unit =
      val observed = read.addAndGet(batchRows)
      QueryOptions.current.maxInputRows.foreach { limit =>
        if observed > limit then throw new RowLimitExceededException(limit, observed, input = true)
      }

    def track(stream: TableScanStream.ScanPartitions): Unit =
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

    @scala.annotation.nowarn("id=E235")
    private def closeAll(): Unit =
      stored.foreach(_.close())
      val failure = new AtomicReference[Throwable]()
      streams.forEach { stream =>
        try stream.close()
        catch case error: Throwable => TableScanRun.CloseFailure.keep(failure, error)
      }
      TableScanRun.CloseFailure.rethrow(failure)

    private def closeSuppressed(error: Throwable): Unit =
      stored.foreach(_.close())
      streams.forEach { stream =>
        try stream.close()
        catch case closing => error.addSuppressed(closing)
      }

  /**
   * First close failure wins, stored without allocating a wrapper. Later failures are suppressed
   * on that first throwable.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.Equals"))
  private[execution] object CloseFailure:
    def keep(failure: AtomicReference[Throwable], error: Throwable): Unit =
      if !failure.compareAndSet(null, error) then
        val existing = failure.get()
        if (existing ne null) && (existing ne error) then existing.addSuppressed(error)

    def rethrow(failure: AtomicReference[Throwable]): Unit =
      val found = failure.get()
      if found != null then throw found
