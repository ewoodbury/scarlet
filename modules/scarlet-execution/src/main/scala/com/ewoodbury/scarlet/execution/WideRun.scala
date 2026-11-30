package com.ewoodbury.scarlet.execution

import scala.annotation.unused

import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.{ColumnField, Partition, WideColumns, WideRow}

/**
 * Runs a wide scan, filter, and project without the element interpreter.
 *
 * The physical tree is encoded from owned [[WideColumns]], filtered and projected as batches, and
 * decoded to [[WideRow]] only at the boundary. A compare the lowering refused never reaches this
 * object.
 *
 * The [[QueryContext]] parameter is a seam for later PRs. This object does not read it yet: wide
 * batches still use process-global conf and the process-wide morsel pool.
 */
private[execution] object WideRun:

  def partitions(op: PhysicalOp): Seq[Partition[WideRow]] =
    run(op).map { table =>
      Partition(WideBatch.decode(table.batch, table.fields))
    }

  def partitions(op: PhysicalOp, @unused query: QueryContext): Seq[Partition[WideRow]] =
    partitions(op)

  def take(op: PhysicalOp, n: Int): Option[Seq[WideRow]] =
    val rows = run(op).iterator.flatMap { table =>
      WideBatch.decode(table.batch, table.fields).iterator
    }
    Some(rows.take(n).toSeq)

  def take(op: PhysicalOp, n: Int, @unused query: QueryContext): Option[Seq[WideRow]] =
    take(op, n)

  def batches(op: PhysicalOp): Seq[ColumnBatch] =
    run(op).map(_.batch)

  def batches(op: PhysicalOp, @unused query: QueryContext): Seq[ColumnBatch] =
    batches(op)

  def rowCount(op: PhysicalOp): Long =
    run(op).foldLeft(0L)((total, table) => total + table.batch.length.toLong)

  def rowCount(op: PhysicalOp, @unused query: QueryContext): Long =
    rowCount(op)

  private final case class Table(fields: Vector[ColumnField], batch: ColumnBatch)

  private def run(op: PhysicalOp): Seq[Table] = op match
    case PhysicalOp.Scan(PhysicalOp.Kind.Columns, partitions) =>
      partitions.map { part =>
        part.data match
          case columns: WideColumns => Table(columns.fields, WideBatch.encode(columns))
          case other =>
            throw new IllegalStateException(
              s"wide scan expected WideColumns, found ${other.getClass.getName}",
            )
      }
    case PhysicalOp.WideFilter(child, ordinal, compare) =>
      run(child).map { table =>
        Table(table.fields, WideBatch.filter(table.batch, ordinal, compare))
      }
    case PhysicalOp.WideCompute(child, expr, name) =>
      run(child).map { table =>
        val (fields, batch) = WideExpr.append(table.batch, table.fields, expr, name)
        Table(fields, batch)
      }
    case PhysicalOp.WideProject(child, spec) =>
      run(child).map { table =>
        val fields = spec.map { (ordinal, name) =>
          table.fields(ordinal).copy(name = name)
        }
        Table(fields, WideBatch.project(table.batch, spec.map(_._1)))
      }
    case PhysicalOp.WideHashJoin(left, right, leftKey, rightKey) =>
      Seq(join(left, right, leftKey, rightKey, broadcast = false))
    case PhysicalOp.WideBroadcastJoin(left, right, leftKey, rightKey) =>
      Seq(join(left, right, leftKey, rightKey, broadcast = true))
    case PhysicalOp.WideHashLeftJoin(left, right, leftKey, rightKey) =>
      Seq(joinLeft(left, right, leftKey, rightKey, broadcast = false))
    case PhysicalOp.WideBroadcastLeftJoin(left, right, leftKey, rightKey) =>
      Seq(joinLeft(left, right, leftKey, rightKey, broadcast = true))
    case PhysicalOp.WideGroup(child, key, measure, key2, distinct, textMin, sum2) =>
      Seq(group(child, key, measure, key2, distinct, textMin, sum2))
    case PhysicalOp.WideGroupList(child, keys, measures) =>
      Seq(groupList(child, keys, measures))
    case PhysicalOp.WideSort(child, ordinal, descending, second, secondDescending) =>
      Seq(sorted(child, ordinal, descending, second, secondDescending))
    case PhysicalOp.WideLimit(child, count, skip) =>
      Seq(limited(child, count, skip))
    case other =>
      throw new IllegalStateException(s"wide run does not accept ${other.shape}")

  private def join(
      left: PhysicalOp,
      right: PhysicalOp,
      leftKey: Int,
      rightKey: Int,
      broadcast: Boolean,
  ): Table =
    val (leftFields, leftBatches) = side(left)
    val (rightFields, rightBatches) = side(right)
    val (fields, batch) =
      if (broadcast) then
        WideJoin.broadcast(leftBatches, rightBatches, leftFields, rightFields, leftKey, rightKey)
      else WideJoin.hash(leftBatches, rightBatches, leftFields, rightFields, leftKey, rightKey)
    Table(fields, batch)

  private def joinLeft(
      left: PhysicalOp,
      right: PhysicalOp,
      leftKey: Int,
      rightKey: Int,
      broadcast: Boolean,
  ): Table =
    val (leftFields, leftBatches) = side(left)
    val (rightFields, rightBatches) = side(right)
    val (fields, batch) =
      if (broadcast) then
        WideJoin.broadcastLeft(
          leftBatches,
          rightBatches,
          leftFields,
          rightFields,
          leftKey,
          rightKey,
        )
      else WideJoin.hashLeft(leftBatches, rightBatches, leftFields, rightFields, leftKey, rightKey)
    Table(fields, batch)

  private def group(
      child: PhysicalOp,
      key: Int,
      measure: Int,
      key2: Option[Int],
      distinct: Option[Int],
      textMin: Option[Int],
      sum2: Option[Int],
  ): Table =
    val tables = run(child)
    val fields = tables.headOption
      .map(_.fields)
      .orElse(WideLowering.fieldsOf(child))
      .getOrElse(
        throw new IllegalStateException(s"wide group child ${child.shape} has no schema"),
      )
    val (outFields, batch) =
      WideGroup.aggregate(tables.map(_.batch), fields, key, measure, key2, distinct, textMin, sum2)
    Table(outFields, batch)

  private def groupList(
      child: PhysicalOp,
      keys: Vector[Int],
      measures: Vector[com.ewoodbury.scarlet.core.Measure],
  ): Table =
    val tables = run(child)
    val fields = tables.headOption
      .map(_.fields)
      .orElse(WideLowering.fieldsOf(child))
      .getOrElse(
        throw new IllegalStateException(s"wide group child ${child.shape} has no schema"),
      )
    val (outFields, batch) =
      WideGroupList.aggregate(tables.map(_.batch), fields, keys, measures)
    Table(outFields, batch)

  private def sorted(
      child: PhysicalOp,
      ordinal: Int,
      descending: Boolean,
      second: Option[Int],
      secondDescending: Boolean,
  ): Table =
    val tables = run(child)
    val fields = schema(tables, child, "wide sort")
    Table(
      fields,
      WideOrder.sort(tables.map(_.batch), ordinal, descending, second, secondDescending),
    )

  private def limited(child: PhysicalOp, count: Int, skip: Int): Table =
    val tables = run(child)
    val fields = schema(tables, child, "wide limit")
    Table(fields, WideOrder.limit(tables.map(_.batch), count, skip))

  private def schema(tables: Seq[Table], child: PhysicalOp, what: String): Vector[ColumnField] =
    tables.headOption
      .map(_.fields)
      .orElse(WideLowering.fieldsOf(child))
      .getOrElse(
        throw new IllegalStateException(s"$what child ${child.shape} has no schema"),
      )

  private def side(op: PhysicalOp): (Vector[ColumnField], Seq[ColumnBatch]) =
    val tables = run(op)
    val fields = tables.headOption
      .map(_.fields)
      .orElse(WideLowering.fieldsOf(op))
      .getOrElse(
        throw new IllegalStateException(s"wide join child ${op.shape} has no schema"),
      )
    (fields, tables.map(_.batch))
