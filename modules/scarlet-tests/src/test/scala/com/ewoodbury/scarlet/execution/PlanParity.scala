package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.{ColumnMetrics, CountingSink}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.ExecutionService
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * One recorded run of a plan: a value checksum, the output partition count, the lowered physical
 * shape, and the metrics that prove the columnar path ran. A later fold that changes a pin must
 * update [[PlanParityChecksums]] deliberately. A checksum match alone is not enough:
 * [[ColumnarFallback]] can rerun on rows and publish no batch.
 */
final case class ParityRun(
    checksum: Long,
    partitions: Int,
    shape: String,
    batches: Long,
    fused: Long,
):
  def stayedColumnar: Boolean = batches > 0L || fused > 0L

/**
 * Runs typed, wide, and SQL plans through [[ExecutionService]] and records the pins.
 *
 * Numeric cells of different widths hash as the same family so an int count and a long count can
 * agree. Unordered results are sorted before mixing. Sort and limit keep encounter order.
 */
private[execution] object PlanParity:

  def runWide(
      collection: Dataset[Row],
      ordered: Boolean,
      columns: Vector[Int] = Vector.empty,
  ): ParityRun =
    run(collection, ordered)(row => project(row.cells, columns))

  def runPairs(collection: Dataset[(Int, Int)], ordered: Boolean): ParityRun =
    run(collection, ordered)(pair => Vector(Cell.Int32(pair._1), Cell.Int32(pair._2)))

  def runCountSum(collection: Dataset[(Int, Int, Long)], ordered: Boolean): ParityRun =
    run(collection, ordered) { triple =>
      Vector(Cell.Int32(triple._1), Cell.Int32(triple._2), Cell.Int64(triple._3))
    }

  def runNestedJoin(collection: Dataset[(Int, (Int, Int))], ordered: Boolean): ParityRun =
    run(collection, ordered) { joined =>
      Vector(Cell.Int32(joined._1), Cell.Int32(joined._2._1), Cell.Int32(joined._2._2))
    }

  def runSql(
      sql: String,
      tables: Map[String, Dataset[Row]],
      ordered: Boolean,
      columns: Vector[Int] = Vector.empty,
  ): ParityRun =
    Sql.run(sql, tables) match
      case QueryResult.Rows(rows) => runWide(rows, ordered, columns)
      case QueryResult.Value(Some(_), _) =>
        throw new IllegalArgumentException(s"expected rows: $sql")
      case QueryResult.Value(None, _) =>
        throw new IllegalArgumentException(s"expected rows: $sql")
  def checksumCells(rows: Seq[Vector[Cell]], ordered: Boolean): Long =
    val encoded = rows.map(rowHash)
    val inOrder = if (ordered) then encoded else encoded.sorted
    inOrder.foldLeft(0L)((hash, row) => hash * 31L + row)

  def takeChecksum[A](rows: Seq[A], ordered: Boolean)(cellsOf: A => Vector[Cell]): Long =
    checksumCells(rows.map(cellsOf), ordered)

  def run[A](
      collection: Dataset[A],
      ordered: Boolean,
  )(cellsOf: A => Vector[Cell]): ParityRun =
    val sink = new CountingSink
    ColumnMetrics.withSink(sink) {
      val parts = ExecutionService.get.executePartitions(collection.plan)
      val cells = parts.iterator.flatMap(_.data.iterator).map(cellsOf).toSeq
      val shape = PhysicalPlanner.lower(collection.plan).map(_.shape).getOrElse("none")
      ParityRun(
        checksum = checksumCells(cells, ordered),
        partitions = parts.size,
        shape = shape,
        batches = sink.batchCount,
        fused = sink.fusedCount,
      )
    }

  private def project(cells: Vector[Cell], columns: Vector[Int]): Vector[Cell] =
    if (columns.isEmpty) then cells
    else columns.map(ordinal => cells.lift(ordinal).getOrElse(Cell.Null))

  private def rowHash(cells: Vector[Cell]): Long =
    cells.foldLeft(0L)((hash, cell) => hash * 31L + cellHash(cell))

  private def cellHash(cell: Cell): Long = cell match
    case Cell.Null => 1L
    case Cell.Int32(value) => mix(2L, value.toLong)
    case Cell.Int64(value) => mix(2L, value)
    case Cell.Float32(value) => mix(3L, java.lang.Float.floatToIntBits(value).toLong)
    case Cell.Float64(value) => mix(3L, java.lang.Double.doubleToRawLongBits(value))
    case Cell.Bool(value) => mix(4L, if (value) then 1L else 0L)
    case Cell.Utf8(value) => mix(5L, stringHash(value))
    case Cell.Decimal(precision, scale, value) =>
      mix(6L, precision.toLong) * 31L + mix(scale.toLong, value)
    case Cell.WideDecimal(precision, scale, value) =>
      mix(6L, precision.toLong) * 31L + mix(scale.toLong, value.hashCode.toLong)
    case Cell.Date(days) => mix(7L, days.toLong)
    case Cell.Timestamp(micros) => mix(8L, micros)
    case Cell.Time(micros) => mix(9L, micros)
    case Cell.Binary(value) => mix(10L, java.util.Arrays.hashCode(value.toArray).toLong)
    case Cell.Uuid(msb, lsb) => mix(11L, msb) * 31L + mix(12L, lsb)
    case Cell.Struct(row) => mix(13L, row.cells.foldLeft(0L)((hash, c) => mix(hash, cellHash(c))))
    case Cell.List(values) => mix(14L, values.foldLeft(0L)((hash, c) => mix(hash, cellHash(c))))
    case Cell.Map(entries) =>
      mix(15L, entries.foldLeft(0L)((hash, e) => mix(mix(hash, cellHash(e._1)), cellHash(e._2))))

  private def mix(left: Long, right: Long): Long = left * 31L + right

  private def stringHash(value: String): Long =
    value.foldLeft(0L)((hash, char) => hash * 31L + char.toLong)
