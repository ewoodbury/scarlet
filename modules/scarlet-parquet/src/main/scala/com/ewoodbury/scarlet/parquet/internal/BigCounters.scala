package com.ewoodbury.scarlet.parquet.internal

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Answers that a 32-bit kernel cannot hold.
 *
 * A constant integer column is `value * present rows`, from the footer, so a file of more than 2.1
 * billion rows is never decoded. An inner join whose key is one non-null constant is the product
 * of the row counts, and that product is a `Long`. Anything the footer cannot decide is `None`,
 * and the scan or the join kernel runs as before. A product that does not fit in a `Long` is a
 * [[CounterExceeded]], not a wrapped count.
 */
private[scarlet] object BigCounters extends RowCounter:

  /**
   * Rows of an in-memory side this will match by reading cells. Past this, the join kernel runs.
   */
  private val SmallSide = 1 << 20

  /** [[com.ewoodbury.scarlet.columnar.internal.ColumnHash.MaxCapacity]], named in the overflow. */
  private val JoinCapacity = 1L << 30

  def replaced(plan: Plan[?]): Option[Plan[?]] =
    if QueryOptions.current.maxInputRows.isDefined then None
    else
      plan match
        case Plan.RelOp(Rel.Aggregate(input, keys, measures, None), sources) =>
          aggregate(input, keys, measures, sources).map { (fields, cells) =>
            oneRow(fields, cells)
          }
        case Plan.RelOp(
              Rel.Project(Rel.Aggregate(input, keys, measures, None), spec, None),
              sources,
            ) =>
          aggregate(input, keys, measures, sources).flatMap { (fields, cells) =>
            project(fields, cells, spec).map { (pickedFields, picked) =>
              oneRow(pickedFields, picked)
            }
          }
        case _ => None

  def counted(plan: Plan[?]): Option[Long] =
    plan match
      case Plan.RelOp(rel, sources) => countedRel(keptRows(rel), sources)
      case _ => None

  /**
   * A project or a sort keeps every row, so the count is the join underneath. A filter does not:
   * it can drop rows the footer has not counted.
   */
  private def keptRows(rel: Rel): Rel = rel match
    case Rel.Project(input, _, None) => keptRows(input)
    case Rel.Sort(input, _, None) => keptRows(input)
    case other => other

  private def countedRel(rel: Rel, sources: Vector[Plan[?]]): Option[Long] = rel match
    case Rel.Join(left, right, leftKey, rightKey, _, false, JoinPlace.Wide, _)
        if leftKey.more.isEmpty && rightKey.more.isEmpty =>
      val leftWidth = width(left)
      val rightWidth = width(right)
      if leftWidth < 0 || rightWidth < 0 || sources.sizeIs != leftWidth + rightWidth then None
      else
        val (leftSources, rightSources) = sources.splitAt(leftWidth)
        for
          (leftPlan, leftAt) <- leaf(left, leftSources, leftKey.ordinal)
          (rightPlan, rightAt) <- leaf(right, rightSources, rightKey.ordinal)
          total <- product(leftPlan, rightPlan, leftAt, rightAt)
        yield total
    case _ => None

  /** How many sources `rel` consumes, or `-1` when a node can change which rows match. */
  private def width(rel: Rel): Int = rel match
    case _: Rel.Scan => 1
    case Rel.Project(input, _, None) => width(input)
    case Rel.Sort(input, _, None) => width(input)
    case Rel.Join(left, right, _, _, _, _, _, _) =>
      val leftWidth = width(left)
      val rightWidth = width(right)
      if leftWidth < 0 || rightWidth < 0 then -1 else leftWidth + rightWidth
    case _ => -1

  /** The scan `ordinal` names, and that scan's own column, through a project or a sort. */
  private def leaf(
      rel: Rel,
      sources: Vector[Plan[?]],
      ordinal: Int,
  ): Option[(Plan[?], Int)] = rel match
    case _: Rel.Scan =>
      sources match
        case Vector(one) => Some((one, ordinal))
        case _ => None
    case Rel.Project(input, spec, None) =>
      spec.lift(ordinal).flatMap { (expr, _) =>
        expr match
          case Expr.Col(at) => leaf(input, sources, at)
          case Expr.Call(ColumnExpr.Cast(_, ColumnKind.Int64), Vector(Expr.Col(at))) =>
            leaf(input, sources, at)
          case _ => None
      }
    case Rel.Sort(input, _, None) => leaf(input, sources, ordinal)
    case _ => None

  def distinct(plan: Plan[Row], ordinal: Int): Option[Long] =
    if QueryOptions.current.maxInputRows.isDefined then None
    else
      plan match
        case scan: Plan.TableScan =>
          ParquetAggregates.distinctCount(scan.source, ordinal)
        case Plan.RelOp(rel, Vector(scan: Plan.TableScan)) =>
          columnOf(rel, ordinal).flatMap { at =>
            ParquetAggregates.distinctCount(scan.source, at)
          }
        case _ => None

  /** One group, or one global row, when every key and measure is a footer constant. */
  private def aggregate(
      input: Rel,
      keys: Vector[Int],
      measures: Vector[Measure],
      sources: Vector[Plan[?]],
  ): Option[(Vector[ColumnField], Vector[Cell])] =
    sources match
      case Vector(scan: Plan.TableScan) if fast(keys, measures) =>
        for
          rows <- ParquetAggregates.countRows(scan.source)
          if rows > 0L
          inputFields <- WideFields.knownRel(input)
          fields <- GroupShape.output(inputFields, keys, measures)
          keyCells <- eachKey(input, scan, keys, rows)
          measured <- eachMeasure(input, scan, measures)
          cells = keyCells ++ Vector(Cell.Int64(rows)) ++ measured
          if cells.size == fields.size
        yield (fields, cells)
      case _ => None

  /**
   * Min, max, and present of a bare scan already have a footer path. Sum, distinct, and groups do
   * not.
   */
  private def fast(keys: Vector[Int], measures: Vector[Measure]): Boolean =
    keys.nonEmpty || measures.exists {
      case Measure.Sum(_) | Measure.Distinct(_) => true
      case Measure.Min(_) | Measure.Max(_) | Measure.Present(_) | Measure.StdDev(_, _) |
          Measure.Variance(_, _) =>
        false
    }

  private def eachKey(
      input: Rel,
      scan: Plan.TableScan,
      keys: Vector[Int],
      rows: Long,
  ): Option[Vector[Cell]] =
    keys.foldLeft(Option(Vector.empty[Cell])) { (acc, ordinal) =>
      acc.flatMap { found =>
        keyCell(input, scan, ordinal, rows).map(found :+ _)
      }
    }

  private def eachMeasure(
      input: Rel,
      scan: Plan.TableScan,
      measures: Vector[Measure],
  ): Option[Vector[Cell]] =
    measures.foldLeft(Option(Vector.empty[Cell])) { (acc, measure) =>
      acc.flatMap { found =>
        measureCell(input, scan, measure).map(found :+ _)
      }
    }

  /** A group key that is one non-null constant on every row. */
  private def keyCell(
      input: Rel,
      scan: Plan.TableScan,
      ordinal: Int,
      rows: Long,
  ): Option[Cell] =
    for
      at <- columnOf(input, ordinal)
      present <- ParquetAggregates.countPresent(scan.source, at)
      if present == rows
      low <- ParquetAggregates.minimum(scan.source, at)
      high <- ParquetAggregates.maximum(scan.source, at)
      if same(low, high)
      cell <- someValue(low)
    yield cell

  private def measureCell(input: Rel, scan: Plan.TableScan, measure: Measure): Option[Cell] =
    columnOf(input, ordinalOf(measure)).flatMap { at =>
      val source = scan.source
      measure match
        case Measure.Sum(_) => ParquetAggregates.integerSum(source, at)
        case Measure.Min(_) => ParquetAggregates.minimum(source, at)
        case Measure.Max(_) => ParquetAggregates.maximum(source, at)
        case Measure.Present(_) =>
          ParquetAggregates.countPresent(source, at).map(Cell.Int64(_))
        case Measure.Distinct(_) =>
          ParquetAggregates.distinctCount(source, at).map(Cell.Int64(_))
        case Measure.StdDev(_, _) | Measure.Variance(_, _) => None
    }

  private def ordinalOf(measure: Measure): Int = measure match
    case Measure.Sum(at) => at
    case Measure.Min(at) => at
    case Measure.Max(at) => at
    case Measure.Present(at) => at
    case Measure.Distinct(at) => at
    case Measure.StdDev(at, _) => at
    case Measure.Variance(at, _) => at

  /** The scan column an aggregate ordinal names, through a cast to long or a column project. */
  private def columnOf(rel: Rel, ordinal: Int): Option[Int] = rel match
    case _: Rel.Scan => Some(ordinal)
    case Rel.Project(input, spec, None) =>
      spec.lift(ordinal).flatMap { (expr, _) =>
        expr match
          case Expr.Col(at) => columnOf(input, at)
          case Expr.Call(ColumnExpr.Cast(_, ColumnKind.Int64), Vector(Expr.Col(at))) =>
            columnOf(input, at)
          case _ => None
      }
    case Rel.Sort(input, _, None) => columnOf(input, ordinal)
    case _ => None

  private def project(
      fields: Vector[ColumnField],
      cells: Vector[Cell],
      spec: Vector[(Expr, String)],
  ): Option[(Vector[ColumnField], Vector[Cell])] =
    spec.foldLeft(Option((Vector.empty[ColumnField], Vector.empty[Cell]))) { (acc, item) =>
      val (expr, name) = item
      acc.flatMap { (pickedFields, picked) =>
        expr match
          case Expr.Col(at) =>
            for
              field <- fields.lift(at)
              cell <- cells.lift(at)
            yield (pickedFields :+ ColumnField(name, field.kind), picked :+ cell)
          case _ => None
      }
    }

  /**
   * `bigRows * matches` when one join key is a single non-null constant. The other side is counted
   * from its cells when it is small, or from its own constant when it is parquet.
   */
  private def product(
      left: Plan[?],
      right: Plan[?],
      leftKey: Int,
      rightKey: Int,
  ): Option[Long] =
    (constantKey(left, leftKey), constantKey(right, rightKey)) match
      case (Some((rows, key)), _) =>
        matchCount(right, rightKey, key).map(hits => checked(rows, hits))
      case (_, Some((rows, key))) =>
        matchCount(left, leftKey, key).map(hits => checked(rows, hits))
      case _ => None

  private def constantKey(plan: Plan[?], ordinal: Int): Option[(Long, Cell)] =
    plan match
      case scan: Plan.TableScan =>
        for
          rows <- ParquetAggregates.countRows(scan.source)
          if rows > 0L
          present <- ParquetAggregates.countPresent(scan.source, ordinal)
          if present == rows
          low <- ParquetAggregates.minimum(scan.source, ordinal)
          high <- ParquetAggregates.maximum(scan.source, ordinal)
          if same(low, high)
          cell <- someValue(low)
        yield (rows, cell)
      case _ => None

  private def matchCount(plan: Plan[?], ordinal: Int, key: Cell): Option[Long] =
    plan match
      case scan: Plan.TableScan =>
        constantKey(scan, ordinal).map { (rows, found) =>
          if same(found, key) then rows else 0L
        }
      case _ =>
        wideParts(plan).flatMap { columns =>
          val rows = columns.iterator.map(_.length.toLong).sum
          if rows > SmallSide.toLong then None
          else
            Some(columns.iterator.foldLeft(0L)((total, wide) => total + hits(wide, ordinal, key)))
        }

  private def wideParts(plan: Plan[?]): Option[Vector[WideColumns]] =
    plan match
      case Plan.Source(parts, _) =>
        parts.foldLeft(Option(Vector.empty[WideColumns])) { (acc, part) =>
          acc.flatMap { found =>
            part.data match
              case wide: WideColumns => Some(found :+ wide)
              case _ => None
          }
        }
      case _ => None

  private def hits(wide: WideColumns, ordinal: Int, key: Cell): Long =
    wide.iterator.foldLeft(0L) { (total, row) =>
      row.cells.lift(ordinal) match
        case Some(cell) if same(cell, key) => total + 1L
        case _ => total
    }

  private def checked(rows: Long, hits: Long): Long =
    if rows < 0L || hits < 0L then throw new CounterExceeded("join output", 0L, JoinCapacity)
    else if hits != 0L && rows > Long.MaxValue / hits then
      throw new CounterExceeded(s"join output of $rows by $hits", Long.MaxValue, JoinCapacity)
    else rows * hits

  private def someValue(cell: Cell): Option[Cell] = cell match
    case Cell.Null => None
    case other => Some(other)

  private def same(left: Cell, right: Cell): Boolean = (left, right) match
    case (Cell.Int32(a), Cell.Int32(b)) => a == b
    case (Cell.Int64(a), Cell.Int64(b)) => a == b
    case (Cell.Null, Cell.Null) => true
    case _ => false

  private def oneRow(fields: Vector[ColumnField], cells: Vector[Cell]): Plan[Row] =
    Plan.Source(
      Vector(Partition(new OneAnswer(Row(fields, cells)))),
      Plan.SourceDescriptor.Unknown,
    )

  /** One aggregate row. `knownSize` is 1, and the iterator yields that row. */
  private final class OneAnswer(row: Row) extends Iterable[Row]:
    override def knownSize: Int = 1
    def iterator: Iterator[Row] = Iterator.single(row)
