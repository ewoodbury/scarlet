package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.*

/**
 * Runs a wide scan, filter, and project without the element interpreter.
 *
 * The physical tree is encoded from owned [[WideColumns]], filtered and projected as batches, and
 * decoded to [[WideRow]] only at the boundary. A compare the lowering refused never reaches this
 * object.
 *
 * Hash-join width comes from [[QueryContext.conf]], not the process-global
 * [[com.ewoodbury.scarlet.core.ScarletConf.get]]. Callers without a context use the compatibility
 * context, which still reads the live global conf.
 */
private[execution] object WideRun:

  def partitions(op: PhysicalOp): Seq[Partition[WideRow]] =
    partitions(op, QueryContext.compatibility)

  def partitions(op: PhysicalOp, query: QueryContext): Seq[Partition[WideRow]] =
    run(op, query).map { table =>
      Partition(WideBatch.decode(table.batch, table.fields))
    }

  def take(op: PhysicalOp, n: Int): Option[Seq[WideRow]] =
    take(op, n, QueryContext.compatibility)

  def take(op: PhysicalOp, n: Int, query: QueryContext): Option[Seq[WideRow]] =
    val rows = run(op, query).iterator.flatMap { table =>
      WideBatch.decode(table.batch, table.fields).iterator
    }
    Some(rows.take(n).toSeq)

  def batches(op: PhysicalOp): Seq[ColumnBatch] =
    batches(op, QueryContext.compatibility)

  def batches(op: PhysicalOp, query: QueryContext): Seq[ColumnBatch] =
    run(op, query).map(_.batch)

  def rowCount(op: PhysicalOp): Long =
    rowCount(op, QueryContext.compatibility)

  def rowCount(op: PhysicalOp, query: QueryContext): Long =
    run(op, query).foldLeft(0L)((total, table) => total + table.batch.length.toLong)

  private final case class Table(fields: Vector[ColumnField], batch: ColumnBatch)

  private def run(op: PhysicalOp, query: QueryContext): Seq[Table] =
    QueryContext.withMetrics(query)(runOp(op, query))

  private def runOp(op: PhysicalOp, query: QueryContext): Seq[Table] = op match
    case PhysicalOp.Scan(PhysicalOp.Kind.Columns, partitions) =>
      partitions.map(scanTable)
    case PhysicalOp.WideFilter(child, ordinal, compare) =>
      runOp(child, query).map { table =>
        Table(table.fields, WideBatch.filter(table.batch, ordinal, compare))
      }
    case PhysicalOp.WideCompute(child, expr, name) =>
      runOp(child, query).map { table =>
        val (fields, batch) = WideExpr.append(table.batch, table.fields, expr, name)
        Table(fields, batch)
      }
    case PhysicalOp.WideProject(child, spec) =>
      runOp(child, query).map { table =>
        val fields = spec.map { (ordinal, name) =>
          table.fields(ordinal).copy(name = name)
        }
        Table(fields, WideBatch.project(table.batch, spec.map(_._1)))
      }
    case PhysicalOp.WideHashJoin(left, right, leftKey, rightKey) =>
      join(left, right, leftKey, rightKey, broadcast = false, query)
    case PhysicalOp.WideBroadcastJoin(left, right, leftKey, rightKey) =>
      join(left, right, leftKey, rightKey, broadcast = true, query)
    case PhysicalOp.WideHashLeftJoin(left, right, leftKey, rightKey) =>
      joinLeft(left, right, leftKey, rightKey, broadcast = false, query)
    case PhysicalOp.WideBroadcastLeftJoin(left, right, leftKey, rightKey) =>
      joinLeft(left, right, leftKey, rightKey, broadcast = true, query)
    case PhysicalOp.WideGroup(child, key, measure, key2, distinct, textMin, sum2) =>
      group(child, key, measure, key2, distinct, textMin, sum2, query)
    case PhysicalOp.WideGroupList(child, keys, measures) =>
      groupList(child, keys, measures, query)
    case PhysicalOp.WideSort(child, ordinal, descending, second, secondDescending) =>
      Seq(sorted(child, ordinal, descending, second, secondDescending, query))
    case PhysicalOp.WideLimit(child, count, skip) =>
      Seq(limited(child, count, skip, query))
    case PhysicalOp.Union(left, right) =>
      runOp(left, query) ++ runOp(right, query)
    case PhysicalOp.WideDistinct(child) =>
      Seq(distincted(child, query))
    case PhysicalOp.WideIntersect(left, right) =>
      Seq(setOp(left, right, query, present = true))
    case PhysicalOp.WideExcept(left, right) =>
      Seq(setOp(left, right, query, present = false))
    case PhysicalOp.WideWindow(child, partitions, keys, calls) =>
      Seq(windowed(child, partitions, keys, calls, query))
    case PhysicalOp.Columns(_) =>
      throw new IllegalStateException("wide run declines PhysicalOp.Columns")
    case other =>
      throw new IllegalStateException(s"wide run does not accept ${other.shape}")

  /**
   * A miss-path fallback may pack joined rows that repeat a payload name. Those partitions stay as
   * numbered rows; the batch is encoded under unique temporary names and the original fields are
   * kept on the table so decode restores the join schema.
   */
  private def scanTable(part: Partition[_]): Table =
    part.data match
      case columns: WideColumns => Table(columns.fields, WideBatch.encode(columns))
      case other =>
        val rows = WidePack.rowsOf(other).toVector
        val fields = rows.headOption.map(_.fields).getOrElse {
          throw new IllegalStateException("wide scan of rows has no schema")
        }
        Table(fields, WideBatch.encode(WidePack.columns(rows, fields)))

  private def join(
      left: PhysicalOp,
      right: PhysicalOp,
      leftKey: Int,
      rightKey: Int,
      broadcast: Boolean,
      query: QueryContext,
  ): Seq[Table] =
    val (leftFields, leftBatches) = side(left, query)
    val (rightFields, rightBatches) = side(right, query)
    val width = math.max(query.conf.defaultShufflePartitions, 1)
    if (broadcast) then
      val (fields, batch) =
        WideJoin.broadcast(leftBatches, rightBatches, leftFields, rightFields, leftKey, rightKey)
      Seq(Table(fields, batch))
    else
      val (fields, batches) =
        WideJoin.hash(
          leftBatches,
          rightBatches,
          leftFields,
          rightFields,
          leftKey,
          rightKey,
          width,
          query.conf,
          buckets(query),
        )
      batches.map(batch => Table(fields, batch))

  private def joinLeft(
      left: PhysicalOp,
      right: PhysicalOp,
      leftKey: Int,
      rightKey: Int,
      broadcast: Boolean,
      query: QueryContext,
  ): Seq[Table] =
    val (leftFields, leftBatches) = side(left, query)
    val (rightFields, rightBatches) = side(right, query)
    val width = math.max(query.conf.defaultShufflePartitions, 1)
    if (broadcast) then
      val (fields, batch) =
        WideJoin.broadcastLeft(
          leftBatches,
          rightBatches,
          leftFields,
          rightFields,
          leftKey,
          rightKey,
        )
      Seq(Table(fields, batch))
    else
      val (fields, batches) =
        WideJoin.hashLeft(
          leftBatches,
          rightBatches,
          leftFields,
          rightFields,
          leftKey,
          rightKey,
          width,
          query.conf,
          buckets(query),
        )
      batches.map(batch => Table(fields, batch))

  private def buckets(query: QueryContext): WideJoin.BucketEval =
    (ids, worker) =>
      query.mapMorsels(ids, math.max(query.conf.threadPoolSize, 1)) { (_, id) =>
        worker(id)
      }

  private def group(
      child: PhysicalOp,
      key: Int,
      measure: Int,
      key2: Option[Int],
      distinct: Option[Int],
      textMin: Option[Int],
      sum2: Option[Int],
      query: QueryContext,
  ): Seq[Table] =
    val tables = runOp(child, query)
    val fields = schema(tables, child, "wide group")
    val measures =
      WideRunSpill.classicMeasures(fields, measure, distinct, textMin, sum2)
    partitionedGroup(tables, fields, Some(key), query) { batches =>
      WideRunSpill.group(batches, fields, Vector(key) ++ key2.toVector, measures, query) {
        WideGroup.aggregate(batches, fields, key, measure, key2, distinct, textMin, sum2)
      }
    }

  private def groupList(
      child: PhysicalOp,
      keys: Vector[Int],
      measures: Vector[com.ewoodbury.scarlet.core.Measure],
      query: QueryContext,
  ): Seq[Table] =
    val tables = runOp(child, query)
    val fields = schema(tables, child, "wide group")
    partitionedGroup(tables, fields, keys.headOption, query) { batches =>
      WideRunSpill.group(batches, fields, keys, measures, query) {
        WideGroupList.aggregate(batches, fields, keys, measures)
      }
    }

  /**
   * Hash-partitions input on `key` and folds each bucket in parallel. A global group (no key)
   * stays one partition. Empty input still emits `width` empty buckets so the partition count is
   * stable. When spill is on and a bucket is over budget, that bucket decodes to numbered rows and
   * uses [[WideGroupSpill.fold]], then encodes the result back to a column batch.
   */
  private def partitionedGroup(
      tables: Seq[Table],
      fields: Vector[ColumnField],
      key: Option[Int],
      query: QueryContext,
  )(fold: Seq[ColumnBatch] => (Vector[ColumnField], ColumnBatch)): Seq[Table] =
    val batches = tables.map(_.batch).toVector
    key match
      case None =>
        val (outFields, batch) = fold(batches)
        Seq(Table(outFields, batch))
      case Some(ordinal) =>
        val width = math.max(query.conf.defaultShufflePartitions, 1)
        val par = math.max(query.conf.threadPoolSize, 1)
        if batches.exists(_.length > 0) then
          val parts = splitByKey(batches, fields, ordinal, width, par)
          query
            .mapMorsels((0 until width).toVector, par) { (_, part) =>
              val (outFields, batch) = fold(Seq(parts(part)))
              Table(outFields, batch)
            }
            .toSeq
        else
          val (outFields, empty) = fold(batches)
          Vector.fill(width)(Table(outFields, empty))

  private def splitByKey(
      batches: Vector[ColumnBatch],
      fields: Vector[ColumnField],
      key: Int,
      width: Int,
      par: Int,
  ): Vector[ColumnBatch] =
    fields(key).kind match
      case ColumnKind.Int32 => HashExchange.partitionAll(batches, key, width, par)
      case ColumnKind.Int64 => HashExchange.partitionAllInt64(batches, key, width, par)
      case ColumnKind.Utf8 => HashExchange.partitionAllUtf8(batches, key, width, par)
      case ColumnKind.Decimal(_, _) => HashExchange.partitionAllDecimal(batches, key, width, par)
      case other =>
        throw new IllegalStateException(s"wide group key $other cannot be hash-partitioned")

  private def sorted(
      child: PhysicalOp,
      ordinal: Int,
      descending: Boolean,
      second: Option[Int],
      secondDescending: Boolean,
      query: QueryContext,
  ): Table =
    val tables = runOp(child, query)
    val fields = schema(tables, child, "wide sort")
    Table(
      fields,
      WideRunSpill.sort(
        tables.map(table => (table.fields, table.batch)),
        fields,
        ordinal,
        descending,
        second,
        secondDescending,
        query,
      ) {
        WideOrder.sort(tables.map(_.batch), ordinal, descending, second, secondDescending)
      },
    )

  private def limited(child: PhysicalOp, count: Int, skip: Int, query: QueryContext): Table =
    val tables = runOp(child, query)
    val fields = schema(tables, child, "wide limit")
    Table(fields, WideOrder.limit(tables.map(_.batch), count, skip))

  private def distincted(child: PhysicalOp, query: QueryContext): Table =
    val tables = runOp(child, query)
    val fields = schema(tables, child, "wide distinct")
    val input =
      if tables.isEmpty then Seq(WideBatch.encode(WidePack.toColumns(Vector.empty, fields)))
      else tables.map(_.batch)
    Table(fields, WideUnique(input))

  private def windowed(
      child: PhysicalOp,
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      query: QueryContext,
  ): Table =
    val (fields, batches) = side(child, query)
    val input =
      if batches.isEmpty then Seq(WideBatch.encode(WidePack.toColumns(Vector.empty, fields)))
      else batches
    val batch = WideWindow.rank(input, partitions, keys, calls)
    val out = fields ++ calls.map(call => ColumnField(call.name, ColumnKind.Int64))
    Table(out, batch)

  private def setOp(
      left: PhysicalOp,
      right: PhysicalOp,
      query: QueryContext,
      present: Boolean,
  ): Table =
    val (leftFields, leftBatches) = side(left, query)
    val (rightFields, rightBatches) = side(right, query)
    val fields = leftFields
    val leftInput =
      if leftBatches.isEmpty then Seq(WideBatch.encode(WidePack.toColumns(Vector.empty, fields)))
      else leftBatches
    val rightInput =
      if rightBatches.isEmpty then
        Seq(WideBatch.encode(WidePack.toColumns(Vector.empty, rightFields)))
      else rightBatches
    val batch =
      if present then WideUnique.intersect(leftInput, rightInput)
      else WideUnique.except(leftInput, rightInput)
    Table(fields, batch)

  private def schema(tables: Seq[Table], child: PhysicalOp, what: String): Vector[ColumnField] =
    tables.headOption
      .map(_.fields)
      .orElse(WideLowering.fieldsOf(child))
      .getOrElse(
        throw new IllegalStateException(s"$what child ${child.shape} has no schema"),
      )

  private def side(op: PhysicalOp, query: QueryContext): (Vector[ColumnField], Seq[ColumnBatch]) =
    val tables = runOp(op, query)
    val fields = tables.headOption
      .map(_.fields)
      .orElse(WideLowering.fieldsOf(op))
      .getOrElse(
        throw new IllegalStateException(s"wide join child ${op.shape} has no schema"),
      )
    (fields, tables.map(_.batch))
