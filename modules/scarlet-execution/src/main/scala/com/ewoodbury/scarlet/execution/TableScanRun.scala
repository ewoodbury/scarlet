package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*

/**
 * Binds each [[Plan.TableScan]] once, then the rest of the engine sees wide column partitions.
 *
 * Projection is the columns the relational tree reads, in schema order. Limit is pushed only when
 * a single scan has no filter, sort, aggregate, join, or other row-dropping or reordering operator
 * between it and the limit. The cursor is closed on success, on failure, and when the read stops
 * early. `maxInputRows` counts rows the cursor yields, across every scan in the plan, and fails
 * the read as soon as that count passes the limit. Cancellation and timeout are the query's usual
 * checkpoints between batches.
 */
private[execution] object TableScanRun:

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

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  def bind[A](plan: Plan[A], takeRows: Option[Int] = None): Plan[A] =
    val input = InputRows(inMemoryRows(plan))
    rewrite(plan, takeRows, input) match
      case same if same eq plan => plan
      case rewritten =>
        // The rewrite replaces a wide scan with a wide column source and leaves every other
        // element type untouched, so the plan's element type is unchanged.
        rewritten.asInstanceOf[Plan[A]]

  private def rewrite(plan: Plan[?], takeRows: Option[Int], input: InputRows): Plan[?] = plan match
    case scan: Plan.TableScan =>
      readSource(scan, None, takeRows.map(_.toLong), input)
    case op: Plan.RelOp[?] =>
      val sources = rewriteSources(op.rel, op.sources, takeRows, input)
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
    val child = rewrite(source, None, input)
    // The child keeps its element type: a scan is replaced by a wide column source of wide rows.
    if child eq source then op else wrap(child.asInstanceOf[Plan[A]])

  private def samePlans(left: Vector[Plan[?]], right: Vector[Plan[?]]): Boolean =
    left.corresponds(right)((one, other) => one eq other)

  /**
   * `RelOp`'s element type is not a field. A wildcard plan's `copy` is inferred as `Any`, and the
   * only way back to the original plan type is the cast in [[bind]].
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def replaceSources(op: Plan.RelOp[?], sources: Vector[Plan[?]]): Plan[?] =
    op.copy(sources = sources)

  private def rewriteSources(
      rel: Rel,
      sources: Vector[Plan[?]],
      takeRows: Option[Int],
      input: InputRows,
  ): Vector[Plan[?]] =
    val single = scanCount(rel) == 1
    val schema = sources.collectFirst { case scan: Plan.TableScan =>
      scan.source.schema
    }
    val names =
      if single then schema.flatMap(fields => projectedNames(rel, fields)) else None
    val limit = if single then pushedLimit(rel, takeRows) else None
    sources.map {
      case scan: Plan.TableScan => readSource(scan, names, limit, input)
      case other => rewrite(other, None, input)
    }

  private def readSource(
      scan: Plan.TableScan,
      projection: Option[Vector[String]],
      limit: Option[Long],
      input: InputRows,
  ): Plan.Source[Row] =
    val schema = scan.source.schema
    val asked = checkedProjection(schema, projection)
    val cursor = scan.source.scan(asked, limit)
    val read: Either[Throwable, Seq[Partition[Row]]] =
      try
        CancellationToken.checkCurrent()
        Right[Throwable, Seq[Partition[Row]]](readBatches(schema, asked, limit, cursor, input))
      catch case error => Left[Throwable, Seq[Partition[Row]]](error)
    read match
      case Right(partitions) =>
        cursor.close()
        Plan.Source(partitions, Plan.SourceDescriptor.Columns)
      case Left(error) =>
        try cursor.close()
        catch case closing => error.addSuppressed(closing)
        throw error

  private def readBatches(
      schema: Vector[ColumnField],
      projection: Option[Vector[String]],
      limit: Option[Long],
      cursor: ColumnarCursor,
      input: InputRows,
  ): Seq[Partition[Row]] =
    def loop(rows: Long, acc: Vector[WideColumns]): Vector[WideColumns] =
      if !cursor.hasNext || limit.exists(rows >= _) then acc
      else
        CancellationToken.checkCurrent()
        val aligned = align(schema, projection, cursor.next())
        input.add(aligned.length.toLong)
        val room = limit match
          case Some(cap) =>
            val left = cap - rows
            if left <= 0L then 0
            else if left >= aligned.length.toLong then aligned.length
            else left.toInt
          case None => aligned.length
        if room <= 0 then acc
        else
          val kept = if room < aligned.length then aligned.slice(0, room) else aligned
          loop(rows + kept.length.toLong, acc :+ kept)
    val columns = loop(0L, Vector.empty)
    if columns.isEmpty then Seq(Partition(emptyTable(schema)))
    else columns.map(table => Partition(table))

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
            Cell.Uuid(batch.uuidMsbs(ordinal)(row), batch.uuidLssbs(ordinal)(row))
    }

  private def emptyTable(schema: Vector[ColumnField]): WideColumns =
    WideColumns(schema.map(field => WideInput.ofCells(field, Vector.empty)))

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
   * Columns the single scan must return, in schema order. `None` means every column: the tree
   * reads them all, or a node this walk does not name sits on the path.
   */
  private def projectedNames(
      rel: Rel,
      schema: Vector[ColumnField],
  ): Option[Vector[String]] =
    columnsNeeded(rel, None) match
      case Some(ordinals) if ordinals.nonEmpty && ordinals.size < schema.size =>
        Some(
          schema.zipWithIndex.collect {
            case (field, ordinal) if ordinals.contains(ordinal) => field.name
          },
        )
      case _ => None

  private def columnsNeeded(rel: Rel, output: Option[Set[Int]]): Option[Set[Int]] = rel match
    case _: Rel.Scan => output
    case Rel.Project(input, spec, None) =>
      val next = output match
        case None =>
          Some(spec.flatMap((expr, _) => Expr.columns(expr)).toSet)
        case Some(ordinals) =>
          Some(
            ordinals.flatMap { ordinal =>
              spec.lift(ordinal).toList.flatMap((expr, _) => Expr.columns(expr))
            },
          )
      columnsNeeded(input, next)
    case Rel.Filter(input, column, _) =>
      columnsNeeded(input, output.map(_ + column))
    case Rel.Limit(input, _, _) =>
      columnsNeeded(input, output)
    case Rel.Sort(input, keys, None) =>
      columnsNeeded(input, output.map(needed => needed ++ keys.map(_.ordinal)))
    case Rel.Distinct(input) =>
      columnsNeeded(input, output)
    case _ => None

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

    def add(batchRows: Long): Unit =
      val observed = read.addAndGet(batchRows)
      QueryOptions.current.maxInputRows.foreach { limit =>
        if observed > limit then throw new RowLimitExceededException(limit, observed, input = true)
      }
