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

    case Plan.RelOp(_, sources) if sources.isEmpty =>
      throw new IllegalArgumentException("Rel is not executed")

    // An element chain is the typed map/filter plan. It runs on the element kernels. The wide
    // stage refuses that pipeline, so this does not call [[relPartitions]].
    case Plan.RelOp(rel, _) if RelStage.isElement(rel) =>
      ColumnarPlanner
        .tryRun(plan, query)
        .getOrElse(runRow(plan, query))

    case Plan.RelOp(Rel.Join(_, _, _, _, _, _, place, _), _) if place != JoinPlace.Wide =>
      ColumnarPlanner
        .tryRun(plan, query)
        .orElse(MixedJoin.partitions(plan, query))
        .getOrElse(runRow(plan, query))

    // A typed aggregate is the old group, count, reduce, or extremum plan. Wide SQL leaves the
    // kind unset and stays on [[RelStage]].
    case Plan.RelOp(Rel.Aggregate(_, _, _, Some(_)), _) =>
      executePartitions(TypedAggregate.opened(plan), query)

    // A typed sort is the old key or value sort. Wide SQL leaves the kind unset and stays on
    // [[RelStage]].
    case Plan.RelOp(Rel.Sort(_, _, Some(_)), _) =>
      executePartitions(TypedSort.opened(plan), query)

    // A typed distinct is the old element distinct. Wide SQL leaves the kind unset and stays on
    // [[RelStage]].
    case Plan.RelOp(Rel.Distinct(_, Some(_)), _) =>
      executePartitions(TypedDistinct.opened(plan), query)

    // A typed set operation is the old element union, intersect, or except. Wide SQL leaves the
    // kind unset and stays on [[RelStage]].
    case Plan.RelOp(
          Rel.Union(_, _, Some(_)) | Rel.Intersect(_, _, _, Some(_)) |
          Rel.Except(_, _, _, Some(_)),
          _,
        ) =>
      executePartitions(TypedSet.opened(plan), query)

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
      sources: Vector[Plan[?]],
      query: QueryContext,
  ): Seq[Partition[A]] =
    RelStage.partitions(rel, sources, query).asInstanceOf[Seq[Partition[A]]]

  private def count[A](plan: Plan[A], query: QueryContext): Long =
    plan match
      case Plan.RelOp(_, sources) if sources.isEmpty =>
        throw new IllegalArgumentException("Rel is not executed")
      case Plan.RelOp(rel, _) if RelStage.isElement(rel) =>
        ColumnarPlanner.tryCount(plan, query).getOrElse(countAfterMiss(plan, query))
      case Plan.RelOp(Rel.Join(_, _, _, _, _, _, place, _), _) if place != JoinPlace.Wide =>
        ColumnarPlanner.tryCount(plan, query).getOrElse(countAfterMiss(plan, query))
      case Plan.RelOp(Rel.Aggregate(_, _, _, Some(_)), _) =>
        count(TypedAggregate.opened(plan), query)
      case Plan.RelOp(Rel.Sort(_, _, Some(_)), _) =>
        count(TypedSort.opened(plan), query)
      case Plan.RelOp(Rel.Distinct(_, Some(_)), _) =>
        count(TypedDistinct.opened(plan), query)
      case Plan.RelOp(
            Rel.Union(_, _, Some(_)) | Rel.Intersect(_, _, _, Some(_)) |
            Rel.Except(_, _, _, Some(_)),
            _,
          ) =>
        count(TypedSet.opened(plan), query)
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
    runPublic(query =>
      WideExtremum.minInt(plan, ordinal, query).getOrElse(ints(plan, ordinal, true, query)),
    )

  def maxWideInt(plan: Plan[WideRow], ordinal: Int): Int =
    runPublic(query =>
      WideExtremum.maxInt(plan, ordinal, query).getOrElse(ints(plan, ordinal, false, query)),
    )

  def minWideLong(plan: Plan[WideRow], ordinal: Int): Long =
    runPublic(query =>
      WideExtremum.minLong(plan, ordinal, query).getOrElse(longs(plan, ordinal, true, query)),
    )

  def maxWideLong(plan: Plan[WideRow], ordinal: Int): Long =
    runPublic(query =>
      WideExtremum.maxLong(plan, ordinal, query).getOrElse(longs(plan, ordinal, false, query)),
    )

  def minWideFloat(plan: Plan[WideRow], ordinal: Int): Float =
    runPublic(query =>
      WideExtremum.minFloat(plan, ordinal, query).getOrElse(floats(plan, ordinal, true, query)),
    )

  def maxWideFloat(plan: Plan[WideRow], ordinal: Int): Float =
    runPublic(query =>
      WideExtremum.maxFloat(plan, ordinal, query).getOrElse(floats(plan, ordinal, false, query)),
    )

  def minWideDouble(plan: Plan[WideRow], ordinal: Int): Double =
    runPublic(query =>
      WideExtremum.minDouble(plan, ordinal, query).getOrElse(doubles(plan, ordinal, true, query)),
    )

  def maxWideDouble(plan: Plan[WideRow], ordinal: Int): Double =
    runPublic(query =>
      WideExtremum.maxDouble(plan, ordinal, query).getOrElse(doubles(plan, ordinal, false, query)),
    )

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

  private def ints(plan: Plan[WideRow], ordinal: Int, least: Boolean, query: QueryContext): Int =
    extremum(rowPartitions(plan, query), ordinal, least, 0, "an int") { case Cell.Int32(value) =>
      value
    }(_ < _)

  private def longs(plan: Plan[WideRow], ordinal: Int, least: Boolean, query: QueryContext): Long =
    extremum(longPartitions(plan, query), ordinal, least, 0L, "a long") { case Cell.Int64(value) =>
      value
    }(_ < _)

  private def floats(
      plan: Plan[WideRow],
      ordinal: Int,
      least: Boolean,
      query: QueryContext,
  ): Float =
    extremum(rowPartitions(plan, query), ordinal, least, 0.0f, "a float") {
      case Cell.Float32(value) => value
    }(_ < _)

  private def doubles(
      plan: Plan[WideRow],
      ordinal: Int,
      least: Boolean,
      query: QueryContext,
  ): Double =
    extremum(rowPartitions(plan, query), ordinal, least, 0.0, "a double") {
      case Cell.Float64(value) => value
    }(_ < _)

  /**
   * Least or greatest non-null cell of one column, or `zero` when every cell is null. `less` is
   * the primitive compare, so a NaN never replaces a value and is kept only when it comes first.
   */
  private def extremum[T](
      partitions: Seq[Partition[WideRow]],
      ordinal: Int,
      least: Boolean,
      zero: T,
      expected: String,
  )(read: PartialFunction[Cell, T])(less: (T, T) => Boolean): T =
    partitions
      .foldLeft((zero, false)) { (state, partition) =>
        partition.data.foldLeft(state) { (acc, row) =>
          val (best, seen) = acc
          row.cells(ordinal) match
            case Cell.Null => acc
            case cell if read.isDefinedAt(cell) =>
              val value = read(cell)
              if (!seen || (if least then less(value, best) else less(best, value))) then
                (value, true)
              else acc
            case other =>
              throw new IllegalArgumentException(s"column $ordinal is $other, expected $expected")
        }
      }
      ._1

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
      case Plan.RelOp(rel, _) if RelStage.isElement(rel) =>
        runRow(plan, query)
      case Plan.RelOp(Rel.Join(_, _, _, _, _, _, place, _), _) if place != JoinPlace.Wide =>
        runRow(plan, query)
      case Plan.RelOp(Rel.Aggregate(_, _, _, Some(_)), _) =>
        rowPartitions(TypedAggregate.opened(plan), query)
      case Plan.RelOp(Rel.Sort(_, _, Some(_)), _) =>
        rowPartitions(TypedSort.opened(plan), query)
      case Plan.RelOp(Rel.Distinct(_, Some(_)), _) =>
        rowPartitions(TypedDistinct.opened(plan), query)
      case Plan.RelOp(
            Rel.Union(_, _, Some(_)) | Rel.Intersect(_, _, _, Some(_)) |
            Rel.Except(_, _, _, Some(_)),
            _,
          ) =>
        rowPartitions(TypedSet.opened(plan), query)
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
