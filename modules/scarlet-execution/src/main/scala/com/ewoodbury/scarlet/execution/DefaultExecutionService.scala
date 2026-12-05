package com.ewoodbury.scarlet.execution

import scala.collection.mutable

import com.ewoodbury.scarlet.columnar.PairStep
import com.ewoodbury.scarlet.core.*

/**
 * Bridges the API to the execution engine. A bare source returns its partitions. Plans that
 * [[ColumnarPlanner]] accepts run on the columnar kernels. A `mapPartitions` tail runs that child
 * first, then the row function. A `flatMap` keeps a decoded child only when those partitions equal
 * the row executor's, in order, and then runs the flat-map function. `flatMapValues` uses that
 * same decode and runs the value function. It does not grow a second decoder. An untyped `sortBy`
 * sorts that decoded child with the row scheduler. A typed sort stays on its kernel. A `cogroup`
 * decodes each child on its own. One disagreement runs the original plan on rows. A `map` or
 * `mapValues` that [[ColumnarPlanner.tryRun]] accepts stays on that kernel. A refused one keeps a
 * decoded child and runs the row function. A same-type map never takes that boundary. A mismatch
 * runs the original plan on rows. A non-source child of `mapPartitions` is kept only when its
 * decoded partitions equal the row executor's, in order. A lowered filter that drops a null, or a
 * decoder that rejects a null pair, runs that child on rows. A child the planner refuses publishes
 * nothing. A join with one lowered side decodes that side and runs the join on the row executor
 * when those rows match. `take` asks [[ColumnarPlanner.tryTake]] and `count` asks
 * [[ColumnarPlanner.tryCount]] before either splits the original plan. A miss on `count` of a
 * `repartition`, `coalesce`, or `partitionBy` counts that child and does not shuffle. A wide
 * project keeps every row, so that count is the child's count. A `map` still runs once per row.
 * Neither wraps that plan in `MapPartitionsOp` first. Every other refused plan is compiled into a
 * stage graph and executed through the DAGScheduler.
 */
class DefaultExecutionService extends ExecutionService {

  /**
   * One job scope per public action; shuffle, broadcast, and leftover spill are released after.
   */
  private def runPublic[A](body: QueryContext => A): A =
    QueryContext.run(QueryContext.compatibility)(body)

  def execute[A](plan: Plan[A]): Seq[A] =
    executePartitions(plan).flatMap(_.data)

  def executePartitions[A](plan: Plan[A]): Seq[Partition[A]] =
    runPublic(query => executePartitions(plan, query))

  private[execution] def executePartitions[A](
      plan: Plan[A],
      query: QueryContext,
  ): Seq[Partition[A]] = plan match {
    case s: Plan.Source[A] =>
      // A bare source needs no tasks; its partitions are the result
      s.partitions

    case Plan.MapPartitionsOp(source, f) =>
      MixedAction.tail(source, f, query)

    case Plan.FlatMapOp(source, f) =>
      RowBoundary.flatMap(source, f, query).getOrElse(runRow(plan, query))

    case Plan.FlatMapValuesOp(source, f) =>
      RowBoundary.flatMapValues(source, f, query).getOrElse(runRow(plan, query))

    case Plan.SortByOp(source, keyFunc, ordering) =>
      RowBoundary.sortBy(source, keyFunc, ordering, query).getOrElse(runRow(plan, query))

    case Plan.CoGroupOp(left, right) =>
      RowBoundary.cogroup(left, right, query).getOrElse(runRow(plan, query))

    case Plan.MapOp(source, f) =>
      ColumnarPlanner
        .tryRun(plan, query)
        .getOrElse(RowBoundary.map(source, f, query).getOrElse(runRow(plan, query)))

    case Plan.MapValuesOp(source, mapFunction) =>
      ColumnarPlanner
        .tryRun(plan, query)
        .getOrElse(
          RowBoundary.mapValues(source, mapFunction, query).getOrElse(runRow(plan, query)),
        )

    case join: Plan.WideJoinOp =>
      wideJoinPartitions(plan, query)

    case join: Plan.WideLeftJoinOp =>
      wideLeftJoinPartitions(plan, query)

    case group: Plan.WideGroupOp =>
      wideGroupPartitions(plan, query)

    case project: Plan.WideProjectOp =>
      wideProjectPartitions(plan, query)

    case sort: Plan.WideSortOp =>
      wideSortPartitions(plan, query)

    case limit: Plan.WideLimitOp =>
      wideLimitPartitions(plan, query)

    case filter: Plan.WideFilterOp =>
      wideFilterPartitions(plan, query)

    case compute: Plan.WideComputeOp =>
      wideComputePartitions(plan, query)

    case Plan.RelOp(_, sources) if sources.isEmpty =>
      throw new IllegalArgumentException("Rel is not executed")

    case Plan.RelOp(rel, sources) =>
      relPartitions(rel, sources, query)

    case Plan.IntersectOp(left, right, all) =>
      ColumnarPlanner
        .tryRun(plan, query)
        .getOrElse(rowSet(left, right, query, present = true, all))

    case Plan.ExceptOp(left, right, all) =>
      ColumnarPlanner
        .tryRun(plan, query)
        .getOrElse(rowSet(left, right, query, present = false, all))

    case Plan.WindowOp(source, partitions, keys, calls, frame) =>
      ColumnarPlanner
        .tryRun(plan, query)
        .getOrElse(rowWindow(source, partitions, keys, calls, frame, query))

    case _ =>
      ColumnarPlanner
        .tryRun(plan, query)
        .orElse(MixedJoin.partitions(plan, query))
        .getOrElse(runRow(plan, query))
  }

  /**
   * Columnar filter when it lowers. Otherwise encode the child once and finish on [[ColumnStage]].
   * A plan that still cannot lower is refused.
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def wideFilterPartitions[A](
      plan: Plan[A],
      query: QueryContext,
  ): Seq[Partition[A]] =
    ColumnarPlanner
      .tryRun(plan, query)
      .orElse(WideMissKernels.partitions(plan, query))
      .getOrElse(WideMissKernels.refuse(plan))

  /**
   * Columnar compute when it lowers. Otherwise encode the child once and finish on
   * [[ColumnStage]].
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def wideComputePartitions[A](
      plan: Plan[A],
      query: QueryContext,
  ): Seq[Partition[A]] =
    ColumnarPlanner
      .tryRun(plan, query)
      .orElse(WideMissKernels.partitions(plan, query))
      .getOrElse(WideMissKernels.refuse(plan))

  /**
   * Columnar wide join when it lowers. Otherwise encode the children once and finish on
   * [[ColumnStage]]. `Plan` is invariant, so the row partitions are cast back to the caller's
   * element type. [[Plan.WideJoinOp]] is always `Plan[WideRow]`.
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def wideJoinPartitions[A](
      plan: Plan[A],
      query: QueryContext,
  ): Seq[Partition[A]] =
    ColumnarPlanner
      .tryRun(plan, query)
      .orElse(WideMissKernels.partitions(plan, query))
      .getOrElse(WideMissKernels.refuse(plan))

  /**
   * Columnar left outer join when it lowers. Otherwise encode once and finish on [[ColumnStage]].
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def wideLeftJoinPartitions[A](
      plan: Plan[A],
      query: QueryContext,
  ): Seq[Partition[A]] =
    ColumnarPlanner
      .tryRun(plan, query)
      .orElse(WideMissKernels.partitions(plan, query))
      .getOrElse(WideMissKernels.refuse(plan))

  /**
   * Columnar wide group when it lowers. Otherwise encode the child once and finish on
   * [[ColumnStage]]. `Plan` is invariant, so the row partitions are cast back to the caller's
   * element type. [[Plan.WideGroupOp]] is always `Plan[WideRow]`.
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def wideGroupPartitions[A](
      plan: Plan[A],
      query: QueryContext,
  ): Seq[Partition[A]] =
    ColumnarPlanner
      .tryRun(plan, query)
      .orElse(WideMissKernels.partitions(plan, query))
      .getOrElse(WideMissKernels.refuse(plan))

  /**
   * Columnar wide sort when it lowers. Otherwise encode the child once and finish on
   * [[ColumnStage]].
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def wideSortPartitions[A](
      plan: Plan[A],
      query: QueryContext,
  ): Seq[Partition[A]] =
    ColumnarPlanner
      .tryRun(plan, query)
      .orElse(WideMissKernels.partitions(plan, query))
      .getOrElse(WideMissKernels.refuse(plan))

  /**
   * Columnar wide limit when it lowers. Otherwise encode the child once and finish on
   * [[ColumnStage]].
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def wideLimitPartitions[A](
      plan: Plan[A],
      query: QueryContext,
  ): Seq[Partition[A]] =
    ColumnarPlanner
      .tryRun(plan, query)
      .orElse(WideMissKernels.partitions(plan, query))
      .getOrElse(WideMissKernels.refuse(plan))

  /**
   * Columnar project when it lowers. Otherwise encode the child once and finish on
   * [[ColumnStage]]. A plan that still cannot lower is refused.
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def wideProjectPartitions[A](
      plan: Plan[A],
      query: QueryContext,
  ): Seq[Partition[A]] =
    ColumnarPlanner
      .tryRun(plan, query)
      .orElse(WideMissKernels.partitions(plan, query))
      .getOrElse(WideMissKernels.refuse(plan))

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.MutableDataStructures",
      "org.wartremover.warts.Var",
    ),
  )
  private def rowSet[A](
      left: Plan[A],
      right: Plan[A],
      query: QueryContext,
      present: Boolean,
      all: Boolean,
  ): Seq[Partition[A]] =
    if all then
      val remaining = scala.collection.mutable.HashMap.empty[A, Int]
      executePartitions(right, query).foreach { partition =>
        partition.data.foreach { row =>
          remaining.update(row, remaining.getOrElse(row, 0) + 1)
        }
      }
      val kept = scala.collection.mutable.ArrayBuffer.empty[A]
      executePartitions(left, query).foreach { partition =>
        partition.data.foreach { row =>
          val count = remaining.getOrElse(row, 0)
          if present then
            if count > 0 then
              kept += row
              remaining.update(row, count - 1)
          else if count > 0 then remaining.update(row, count - 1)
          else kept += row
        }
      }
      Seq(Partition(kept.toSeq))
    else
      val rightSeen = scala.collection.mutable.HashSet.empty[A]
      executePartitions(right, query).foreach { partition =>
        partition.data.foreach(row => rightSeen.add(row))
      }
      val first = scala.collection.mutable.LinkedHashSet.empty[A]
      executePartitions(left, query).foreach { partition =>
        partition.data.foreach { row =>
          if rightSeen.contains(row) == present then first.add(row)
          ()
        }
      }
      Seq(Partition(first.toSeq))

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Any"))
  private def rowWindow[A](
      source: Plan[A],
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      frame: WindowFrame,
      query: QueryContext,
  ): Seq[Partition[A]] =
    val parts = executePartitions(source, query)
    val rows = parts.iterator.flatMap { part =>
      part.data match
        case columns: WideColumns => columns.iterator
        case other => WidePack.rowsOf(other)
    }.toVector
    val fields = WidePack
      .fieldsFromParts(parts)
      .orElse(rows.headOption.map(_.fields))
      .getOrElse(throw new IllegalStateException("window has no schema"))
    val batch = com.ewoodbury.scarlet.columnar.WideWindow.rank(
      Seq(com.ewoodbury.scarlet.columnar.WideBatch.encode(WidePack.toColumns(rows, fields))),
      partitions,
      keys,
      calls,
      frame,
    )
    val out = fields ++ calls.map(call => WindowFn.fieldOf(call, fields))
    val decoded = com.ewoodbury.scarlet.columnar.WideBatch.decode(batch, out)
    Seq(Partition(decoded.asInstanceOf[Seq[A]]))

  def count[A](plan: Plan[A]): Long =
    runPublic(query => count(plan, query))

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def relPartitions[A](
      rel: Rel,
      sources: Vector[Plan[WideRow]],
      query: QueryContext,
  ): Seq[Partition[A]] =
    RelStage.partitions(rel, sources, query).asInstanceOf[Seq[Partition[A]]]

  private def count[A](plan: Plan[A], query: QueryContext): Long =
    plan match
      case Plan.RelOp(_, sources) if sources.isEmpty =>
        throw new IllegalArgumentException("Rel is not executed")
      case Plan.RelOp(rel, sources) =>
        RelStage.rowCount(rel, sources, query)
      case _ =>
        ColumnarPlanner.tryCount(plan, query).getOrElse(countAfterMiss(plan, query))

  /**
   * Count when no columnar count exists. `repartition`, `coalesce`, and `partitionBy` keep every
   * row, including a null key, so the count is the child's count and no shuffle is written. A wide
   * project keeps every row and only drops columns, so the count is the child's count. A `map` is
   * not peeled: a refused map runs once per row.
   */
  private def countAfterMiss[A](plan: Plan[A], query: QueryContext): Long =
    widthChild(plan) match
      case Some(child) => count(child, query)
      case None =>
        MixedAction
          .partitions(plan, query)
          .foldLeft(0L)((total, partition) => total + partition.data.size)

  private def widthChild(plan: Plan[_]): Option[Plan[_]] =
    plan match
      case Plan.RepartitionOp(source, _) => Some(source)
      case Plan.CoalesceOp(source, _) => Some(source)
      case Plan.PartitionByOp(source, _) => Some(source)
      case Plan.WideProjectOp(source, _) => Some(source)
      case _ => None

  def sumInt(plan: Plan[Int]): Long =
    runPublic { query =>
      ColumnarPlanner.trySumInt(plan, query).getOrElse {
        rowPartitions(plan, query).foldLeft(0L) { (total, partition) =>
          partition.data.foldLeft(total)((acc, value) => acc + value.toLong)
        }
      }
    }

  def sumLong(plan: Plan[Long]): Long =
    runPublic { query =>
      ColumnarPlanner.trySumLong(plan, query).getOrElse {
        rowPartitions(plan, query).foldLeft(0L) { (total, partition) =>
          partition.data.foldLeft(total)((acc, value) => acc + value)
        }
      }
    }

  def sumWideLong(plan: Plan[WideRow], ordinal: Int): Long =
    runPublic { query =>
      WideSum.longColumn(plan, ordinal, query).getOrElse {
        // A join under this sum is not a stage. The partition path runs that join on rows.
        executePartitions(plan, query).foldLeft(0L) { (total, partition) =>
          partition.data.foldLeft(total)((acc, row) => addLongCell(acc, row, ordinal))
        }
      }
    }

  def sumWideDecimal(plan: Plan[WideRow], ordinal: Int): Long =
    runPublic { query =>
      WideSum.decimalColumn(plan, ordinal, query).getOrElse {
        rowPartitions(plan, query).foldLeft(0L) { (total, partition) =>
          partition.data.foldLeft(total)((acc, row) => addDecimalCell(acc, row, ordinal))
        }
      }
    }

  private def addLongCell(total: Long, row: WideRow, ordinal: Int): Long =
    row.cells(ordinal) match
      case Cell.Int64(value) => total + value
      case Cell.Null => total
      case other =>
        throw new IllegalArgumentException(s"column $ordinal is $other, expected a long")

  private def addDecimalCell(total: Long, row: WideRow, ordinal: Int): Long =
    row.cells(ordinal) match
      case Cell.Decimal(_, _, value) =>
        val sum =
          try Math.addExact(total, value)
          catch
            case _: ArithmeticException =>
              throw new IllegalArgumentException(
                s"decimal value does not fit precision ${DecimalRules.MaxPrecision}",
              )
        if (!DecimalRules.fits(sum, DecimalRules.MaxPrecision)) then
          throw new IllegalArgumentException(
            s"decimal value does not fit precision ${DecimalRules.MaxPrecision}",
          )
        sum
      case Cell.Null => total
      case other =>
        throw new IllegalArgumentException(s"column $ordinal is $other, expected a decimal")

  def minWideInt(plan: Plan[WideRow], ordinal: Int): Int =
    runPublic { query =>
      WideExtremum
        .minInt(plan, ordinal, query)
        .getOrElse(foldInt(plan, ordinal, least = true, query))
    }

  def maxWideInt(plan: Plan[WideRow], ordinal: Int): Int =
    runPublic { query =>
      WideExtremum
        .maxInt(plan, ordinal, query)
        .getOrElse(foldInt(plan, ordinal, least = false, query))
    }

  def minWideLong(plan: Plan[WideRow], ordinal: Int): Long =
    runPublic { query =>
      WideExtremum
        .minLong(plan, ordinal, query)
        .getOrElse(foldLong(plan, ordinal, least = true, query))
    }

  def maxWideLong(plan: Plan[WideRow], ordinal: Int): Long =
    runPublic { query =>
      WideExtremum
        .maxLong(plan, ordinal, query)
        .getOrElse(foldLong(plan, ordinal, least = false, query))
    }

  def minWideFloat(plan: Plan[WideRow], ordinal: Int): Float =
    runPublic { query =>
      WideExtremum
        .minFloat(plan, ordinal, query)
        .getOrElse(foldFloat(plan, ordinal, least = true, query))
    }

  def maxWideFloat(plan: Plan[WideRow], ordinal: Int): Float =
    runPublic { query =>
      WideExtremum
        .maxFloat(plan, ordinal, query)
        .getOrElse(foldFloat(plan, ordinal, least = false, query))
    }

  def minWideDouble(plan: Plan[WideRow], ordinal: Int): Double =
    runPublic { query =>
      WideExtremum
        .minDouble(plan, ordinal, query)
        .getOrElse(foldDouble(plan, ordinal, least = true, query))
    }

  def maxWideDouble(plan: Plan[WideRow], ordinal: Int): Double =
    runPublic { query =>
      WideExtremum
        .maxDouble(plan, ordinal, query)
        .getOrElse(foldDouble(plan, ordinal, least = false, query))
    }

  def countWideDistinct(plan: Plan[WideRow], ordinal: Int): Long =
    runPublic { query =>
      WideDistinctCount.count(plan, ordinal, query).getOrElse(foldDistinct(plan, ordinal, query))
    }

  @SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
  private def foldDistinct(plan: Plan[WideRow], ordinal: Int, query: QueryContext): Long =
    val seen = mutable.HashSet.empty[Cell]
    rowPartitions(plan, query).foreach { partition =>
      partition.data.foreach { row =>
        if (ordinal < 0 || ordinal >= row.cells.size) then
          throw new IllegalArgumentException(s"column $ordinal outside width ${row.cells.size}")
        noteDistinct(seen, row, ordinal)
      }
    }
    seen.size.toLong

  private def noteDistinct(seen: mutable.HashSet[Cell], row: WideRow, ordinal: Int): Unit =
    val kind = row.fields.lift(ordinal).map(_.kind).getOrElse {
      throw new IllegalArgumentException(s"column $ordinal outside width ${row.fields.size}")
    }
    kind match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 =>
        row.cells(ordinal) match
          case Cell.Null => ()
          case cell =>
            val _ = seen.add(cell)
      case other =>
        throw new IllegalArgumentException(s"distinct of $other is not supported")

  private def foldInt(
      plan: Plan[WideRow],
      ordinal: Int,
      least: Boolean,
      query: QueryContext,
  ): Int =
    rowPartitions(plan, query)
      .foldLeft((0, false)) { (state, partition) =>
        partition.data.foldLeft(state) { (acc, row) =>
          row.cells(ordinal) match
            case Cell.Int32(value) => keepInt(acc, value, least)
            case Cell.Null => acc
            case other =>
              throw new IllegalArgumentException(s"column $ordinal is $other, expected an int")
        }
      }
      ._1

  private def foldLong(
      plan: Plan[WideRow],
      ordinal: Int,
      least: Boolean,
      query: QueryContext,
  ): Long =
    longPartitions(plan, query)
      .foldLeft((0L, false)) { (state, partition) =>
        partition.data.foldLeft(state) { (acc, row) =>
          row.cells(ordinal) match
            case Cell.Int64(value) => keepLong(acc, value, least)
            case Cell.Null => acc
            case other =>
              throw new IllegalArgumentException(s"column $ordinal is $other, expected a long")
        }
      }
      ._1

  private def foldFloat(
      plan: Plan[WideRow],
      ordinal: Int,
      least: Boolean,
      query: QueryContext,
  ): Float =
    rowPartitions(plan, query)
      .foldLeft((0.0f, false)) { (state, partition) =>
        partition.data.foldLeft(state) { (acc, row) =>
          row.cells(ordinal) match
            case Cell.Float32(value) => keepFloat(acc, value, least)
            case Cell.Null => acc
            case other =>
              throw new IllegalArgumentException(s"column $ordinal is $other, expected a float")
        }
      }
      ._1

  private def foldDouble(
      plan: Plan[WideRow],
      ordinal: Int,
      least: Boolean,
      query: QueryContext,
  ): Double =
    rowPartitions(plan, query)
      .foldLeft((0.0, false)) { (state, partition) =>
        partition.data.foldLeft(state) { (acc, row) =>
          row.cells(ordinal) match
            case Cell.Float64(value) => keepDouble(acc, value, least)
            case Cell.Null => acc
            case other =>
              throw new IllegalArgumentException(s"column $ordinal is $other, expected a double")
        }
      }
      ._1

  private def keepInt(state: (Int, Boolean), value: Int, least: Boolean): (Int, Boolean) =
    val (best, seen) = state
    if (!seen || (least && value < best) || (!least && value > best)) then (value, true)
    else (best, true)

  private def keepLong(state: (Long, Boolean), value: Long, least: Boolean): (Long, Boolean) =
    val (best, seen) = state
    if (!seen || (least && value < best) || (!least && value > best)) then (value, true)
    else (best, true)

  private def keepFloat(state: (Float, Boolean), value: Float, least: Boolean): (Float, Boolean) =
    val (best, seen) = state
    if (!seen || (least && value < best) || (!least && value > best)) then (value, true)
    else (best, true)

  private def keepDouble(
      state: (Double, Boolean),
      value: Double,
      least: Boolean,
  ): (Double, Boolean) =
    val (best, seen) = state
    if (!seen || (least && value < best) || (!least && value > best)) then (value, true)
    else (best, true)

  def sumDouble(plan: Plan[Double]): Double =
    runPublic { query =>
      ColumnarPlanner.trySumDouble(plan, query).getOrElse {
        rowPartitions(plan, query).foldLeft(0.0) { (total, partition) =>
          partition.data.foldLeft(total)((acc, value) => acc + value)
        }
      }
    }

  def sumFloat(plan: Plan[Float]): Float =
    runPublic { query =>
      ColumnarPlanner.trySumFloat(plan, query).getOrElse {
        rowPartitions(plan, query).foldLeft(0.0f) { (total, partition) =>
          partition.data.foldLeft(total)((acc, value) => acc + value)
        }
      }
    }

  def groupedSum(plan: Plan[(Int, Int)]): Long =
    runPublic { query =>
      ColumnarPlanner.tryGroupedSum(plan, query).getOrElse(groupedSumOnRows(plan, query))
    }

  /**
   * Row fallback. Pair filters and pair maps are peeled like the wide path and run on present
   * cells, so a typed `(Int, Int)` pattern never unboxes a null to 0. Any other plan is executed
   * first, and its pairs are folded the same way.
   */
  private def groupedSumOnRows(plan: Plan[(Int, Int)], query: QueryContext): Long =
    val (base, steps) = ColumnarPlanner.peelPairOps(plan)
    base match
      case source: Plan.Source[_] if ColumnarPlanner.groupedPairSource(source) =>
        foldPartitions(source.partitions, steps)
      case _ =>
        foldPartitions(rowPartitions(plan, query), Nil)

  private def foldPartitions(partitions: Seq[Partition[_]], steps: List[PairStep]): Long =
    partitions.foldLeft(0L)((total, partition) => addRows(partition.data, steps, total))

  /**
   * Sum of present pairs. A null component drops the row before `steps`. Any other cell type
   * fails.
   *
   * Named erasure boundary. `(Int, Int)` erases its fields. `productElement` keeps a null
   * component visible without unboxing, and the two cells are matched in place so the row does not
   * allocate. A non-null cell is a reference, so the class-name cast is safe.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def addRows(rows: Iterable[_], steps: List[PairStep], total: Long): Long =
    def reject(role: String, cell: Any): Nothing =
      val found = cell match
        case null => "null"
        case other => other.asInstanceOf[AnyRef].getClass.getName
      throw new IllegalArgumentException(s"grouped sum expected an Int $role, found $found")

    def one(row: Any): Long = row match
      case pair: Tuple2[?, ?] =>
        val key = pair.productElement(0)
        val value = pair.productElement(1)
        key match
          case null =>
            value match
              case null | _: Int => 0L
              case other => reject("value", other)
          case presentKey: Int =>
            value match
              case null => 0L
              case present: Int =>
                PairStep.valueAfter(presentKey, present, steps).fold(0L)(_.toLong)
              case other => reject("value", other)
          case other => reject("key", other)
      case other => reject("key", other)

    rows.foldLeft(total)((acc, row) => acc + one(row))

  /**
   * A group, join, sort, or limit under this fold is not a stage. The row scheduler names the
   * kernel that runs it, and that path returns the partitions.
   */
  private def longPartitions(plan: Plan[WideRow], query: QueryContext): Seq[Partition[WideRow]] =
    try rowPartitions(plan, query)
    catch
      case error: UnsupportedOperationException if rowKernel(error) =>
        executePartitions(plan, query)

  private def rowKernel(error: UnsupportedOperationException): Boolean =
    Option(error.getMessage).exists(text => text.contains("executed by"))

  private def rowPartitions[A](plan: Plan[A], query: QueryContext): Seq[Partition[A]] =
    plan match {
      case source: Plan.Source[A] => source.partitions
      case Plan.RelOp(rel, sources) if sources.nonEmpty =>
        relPartitions(rel, sources, query)
      case _ => runRow(plan, query)
    }

  private def runRow[A](plan: Plan[A], query: QueryContext): Seq[Partition[A]] =
    new DAGScheduler(query).executePartitions(plan)

  def take[A](plan: Plan[A], n: Int): Seq[A] =
    if (n <= 0) Seq.empty
    else
      runPublic { query =>
        ColumnarPlanner.tryTake(plan, n, query).getOrElse {
          // First `n` rows of the split plan. Wrapping `it.take(n)` around `plan` first makes the
          // root opaque, and the row scheduler then publishes no child batch.
          MixedAction.partitions(plan, query).iterator.flatMap(_.data.iterator).take(n).toSeq
        }
      }
}

/**
 * Registers the default execution service when the execution module is loaded. A service already
 * installed in [[com.ewoodbury.scarlet.core.ExecutionService]] is left in place.
 */
object DefaultExecutionService {

  /**
   * Installs this service only while the registry still holds its unregistered placeholder.
   * Repeated calls are idempotent.
   */
  def initialize(): Unit = {
    val _ = ExecutionService.registerIfEmpty(new DefaultExecutionService())
  }
}
