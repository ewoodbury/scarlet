package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.LongAdder

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}

/**
 * Groups that cannot be merged from partial ones, such as several distinct counts or a sum of
 * doubles, over rows that do not fit in memory. [[GroupSpill]] is for the others.
 */
private[execution] object RowGroupSpill:

  type Groups = (Vector[ColumnField], ColumnBatch)

  type Fold = (Seq[ColumnBatch], Vector[Measure]) => Groups

  /** What the rows of a file and their groups take for each byte of the file, roughly. */
  private val FileGrowth = 6L

  /**
   * Splits the rows on their keys into files and folds each file. The rows of a key stay in order.
   * A file that does not fit is split again on other bits of the hash, and the query is refused
   * when that does not help, as one key has all rows. A group that `merges` holds one row for each
   * key, so it goes on past the budget.
   */
  def keyed(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      merges: Boolean,
      query: QueryContext,
  )(fold: Seq[ColumnBatch] => Groups): Groups =
    val (outFields, none) = fold(Seq(ColumnSlices.empty(fields)))
    val conf = query.conf
    val own = new SpillReservation(query.memory)
    val results = new SpilledRows(query)
    def split(store: SpillStore, rows: Iterator[ColumnBatch], level: Int): Vector[SpillFile] =
      val parts = new SpillParts(store, keys, level)
      rows.foreach { batch =>
        query.token.foreach(_.throwIfCancelled())
        parts.add(batch)
      }
      val files = parts.finish()
      files.foreach(file => query.metrics.spillPublished(file.size))
      files
    def finish(store: SpillStore, file: SpillFile, level: Int): Unit =
      val want = FileGrowth * file.size
      val last = level + 1 >= SpillParts.Levels
      if own.fits(want) || want <= query.memory.leastPart || last && merges then
        own.set(want)
        val rows = file.read()
        file.delete()
        results.add(fold(rows)._2)
        own.set(0L)
      else if last then throw new SpillHotKeyException("spill cannot split hot key")
      else
        val rows = file.batches()
        val files =
          try split(store, rows, level + 1)
          finally rows.close()
        file.delete()
        files.foreach(finish(store, _, level + 1))
    try
      SpillPublish.using("group") {
        SpillStore.withSpill(conf)(store =>
          split(store, batches.iterator, 0).foreach(finish(store, _, 0)),
        )
      }
      val groups = results.batches.filter(_.length > 0)
      (outFields, if groups.isEmpty then none else ColumnBatches.concat(groups))
    finally
      results.close()
      own.close()

  /**
   * The one row of a group without keys. It is made of a row for each slice of the input, which
   * wait in a file. A measure that cannot be made that way is folded at once, as it takes no
   * memory to speak of.
   */
  def global(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      measures: Vector[Measure],
      query: QueryContext,
  )(fold: Seq[ColumnBatch] => Groups): Groups =
    val (out, none) = fold(Seq(ColumnSlices.empty(fields)))
    if !measures.forall(LocalGroup.mergeable(fields, _)) then fold(batches)
    else
      val conf = query.conf
      SpillStore.withSpill(conf) { store =>
        val writer = store.openPacked(none.schema)
        val file =
          try
            batches.foreach { batch =>
              query.token.foreach(_.throwIfCancelled())
              ColumnBatches
                .slice(batch, SpillParts.SliceRows)
                .foreach(slice => writer.write(fold(Seq(slice))._2))
            }
            SpillPublish.using("group")(writer.finish())
          finally writer.close()
        file.foreach(written => query.metrics.spillPublished(written.size))
        val rows = file.fold(Vector(none))(_.read())
        (out, FusedScanGroup.mergePartialBatches(rows, out, LocalGroup.mergeOf(0, measures)))
      }

  private def isSpread(measure: Measure): Boolean = measure match
    case Measure.StdDev(_, _) | Measure.Variance(_, _) => true
    case _ => false

  /** One picked cell across the slice rows of a partial file, in row order. */
  private def pickCell(
      partials: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      measure: Measure,
      index: Int,
  ): Cell =
    val how = measure match
      case Measure.Pick(_, found, _) => found
      case _ => PickKind.AnyValue
    val rows = partials.iterator.flatMap { batch =>
      Iterator.range(0, batch.length).map(row => WideBatch.cellAt(batch, fields, index + 1, row))
    }
    how match
      case PickKind.First => rows.nextOption().getOrElse(Cell.Null)
      case PickKind.Last => rows.foldLeft(Cell.Null)((_, cell) => cell)
      case PickKind.AnyValue =>
        rows
          .find {
            case Cell.Null => false
            case _ => true
          }
          .getOrElse(Cell.Null)

  private def logical(kind: ColumnKind): LogicalType = kind match
    case ColumnKind.Int32 => LogicalType.Int32
    case ColumnKind.Int64 => LogicalType.Int64
    case ColumnKind.Float64 => LogicalType.Float64
    case ColumnKind.Float32 => LogicalType.Float32
    case ColumnKind.Bool => LogicalType.Bool
    case ColumnKind.Utf8 => LogicalType.Utf8Dict
    case ColumnKind.Date => LogicalType.Date
    case ColumnKind.Timestamp => LogicalType.Timestamp
    case ColumnKind.Time => LogicalType.Time
    case ColumnKind.Binary => LogicalType.Binary
    case ColumnKind.Uuid => LogicalType.Uuid
    case ColumnKind.Decimal(precision, scale) => LogicalType.Decimal(precision, scale)
    case other => throw new IllegalArgumentException(s"spill cannot write $other")

  /**
   * The one row of a group without keys when a measure is a spread. Each spread measure writes its
   * Welford count, mean and squared difference to a file, and the partial states are combined with
   * the parallel form. The other measures are folded with `fold`.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.SeqApply"))
  def globalSpread(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      measures: Vector[Measure],
      query: QueryContext,
  )(fold: Fold): Groups =
    val spreadMeasures = measures.filter(isSpread)
    val otherMeasures = measures.filterNot(isSpread)
    val out = GroupShape
      .output(fields, Vector.empty, measures)
      .getOrElse(throw new IllegalStateException("a spread group has no type"))
    val (otherFields, emptyOther) = fold(Seq(ColumnSlices.empty(fields)), otherMeasures)
    val stateFields = spreadMeasures.flatMap { _ =>
      Vector(
        ColumnField("spread_count", ColumnKind.Int64),
        ColumnField("spread_mean", ColumnKind.Float64),
        ColumnField("spread_m2", ColumnKind.Float64),
      )
    }
    val partialFields = otherFields ++ stateFields
    val own = new SpillReservation(query.memory)
    val stateBytes = spreadMeasures.size * 24L + partialFields.size * 8L
    try
      own.set(stateBytes)
      val conf = query.conf
      val result = SpillStore.withSpill(
        SpillStore.directory(conf),
        conf.spillMaxFiles,
        conf.spillMaxBytes,
      ) { store =>
        val writer = store.openWriter(partialFields.map(field => logical(field.kind)))
        val file =
          try
            batches.foreach { batch =>
              query.token.foreach(_.throwIfCancelled())
              ColumnBatches.slice(batch, SpillParts.SliceRows).foreach { slice =>
                if slice.length > 0 then
                  val rows = WideGroupList.read(
                    slice,
                    fields,
                    Vector.empty,
                    otherMeasures ++ spreadMeasures,
                  )
                  val otherRow = GroupList
                    .fold(fields, Vector.empty, otherMeasures, rows)
                    .headOption
                    .getOrElse(throw new IllegalStateException("a global group has no row"))
                  val states = GroupList.spreadStates(spreadMeasures, rows)
                  val stateCells = states.flatMap { state =>
                    Vector(
                      Cell.Int64(state.count),
                      Cell.Float64(state.mean),
                      Cell.Float64(state.m2),
                    )
                  }
                  writer.write(WideGroupList.write(partialFields, Vector(otherRow ++ stateCells)))
              }
            }
            SpillPublish.using("group")(writer.finish())
          finally writer.close()
        file.foreach(written => query.metrics.spillPublished(written.size))
        val loaded = file.fold(Vector.empty[ColumnBatch])(_.read())
        val partials = if loaded.isEmpty then Vector(emptyOther) else loaded
        val picks = otherMeasures.indices.filter { index =>
          otherMeasures(index) match
            case Measure.Pick(_, _, _) => true
            case _ => false
        }.toVector
        val mergeIndexes = otherMeasures.indices.filterNot(picks.contains).toVector
        val mergeMeasures = mergeIndexes.map(otherMeasures)
        val mergePositions = 0 +: mergeIndexes.map(_ + 1)
        val mergeFields = mergePositions.map(otherFields)
        val otherProjected = partials.map(batch => WideBatch.project(batch, mergePositions))
        val merged = FusedScanGroup.mergePartialBatches(
          otherProjected,
          mergeFields,
          LocalGroup.mergeOf(0, mergeMeasures),
        )
        val states = Array.fill(spreadMeasures.size)(SpreadState(0L, 0.0, 0.0))
        loaded.foreach { batch =>
          var row = 0
          while row < batch.length do
            var index = 0
            while index < spreadMeasures.size do
              val base = otherFields.size + index * 3
              val count = WideBatch.cellAt(batch, partialFields, base, row) match
                case Cell.Int64(value) => value
                case _ => 0L
              val mean = WideBatch.cellAt(batch, partialFields, base + 1, row) match
                case Cell.Float64(value) => value
                case _ => 0.0
              val m2 = WideBatch.cellAt(batch, partialFields, base + 2, row) match
                case Cell.Float64(value) => value
                case _ => 0.0
              states(index) = states(index).merge(SpreadState(count, mean, m2))
              index += 1
            row += 1
        }
        val picked = picks
          .map(index => index -> pickCell(partials, otherFields, otherMeasures(index), index))
          .toMap
        val mergeAt = mergeIndexes.zipWithIndex.toMap
        val otherValues = otherMeasures.indices.map { index =>
          picked.getOrElse(
            index,
            WideBatch.cellAt(merged, mergeFields, 1 + mergeAt.getOrElse(index, -1), 0),
          )
        }.toVector
        val spreadValues = spreadMeasures.zipWithIndex.map { (measure, index) =>
          val state = states(index)
          measure match
            case Measure.StdDev(_, sample) => state.cell(sample, root = true)
            case Measure.Variance(_, sample) => state.cell(sample, root = false)
            case _ => Cell.Null
        }
        val count = WideBatch.cellAt(merged, mergeFields, 0, 0)
        var otherAt = 0
        var spreadAt = 0
        val cells = Vector(count) ++ measures.map { measure =>
          if isSpread(measure) then
            val cell = spreadValues(spreadAt)
            spreadAt += 1
            cell
          else
            val cell = otherValues(otherAt)
            otherAt += 1
            cell
        }
        (out, WideGroupList.write(out, Vector(cells)))
      }
      result
    finally own.close()

  /** A global group with a spread and a distinct count. */
  @SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.SeqApply"))
  def spreadDistinctCounts(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      measures: Vector[Measure],
      query: QueryContext,
  )(fold: Fold): Groups =
    val out = GroupShape
      .output(fields, Vector.empty, measures)
      .getOrElse(throw new IllegalStateException("a spread group has no type"))
    val counts = measures
      .collect { case Measure.Distinct(at) => at }
      .distinct
      .map(at => at -> distinctCount(batches, at, query))
      .toMap
    val nonDistinct = measures.filterNot(_.isInstanceOf[Measure.Distinct])
    val (otherFields, otherBatch) = globalSpread(batches, fields, nonDistinct, query)(fold)
    var next = 1
    val cells = Vector(WideBatch.cellAt(otherBatch, otherFields, 0, 0)) ++ measures.map {
      case Measure.Distinct(at) => Cell.Int64(counts.getOrElse(at, 0L))
      case _ =>
        val cell = WideBatch.cellAt(otherBatch, otherFields, next, 0)
        next += 1
        cell
    }
    (out, WideGroupList.write(out, Vector(cells)))

  /**
   * The one row of a group without keys. Each distinct count goes through files on its own, and
   * `fold` makes the other measures, which take no memory to speak of.
   */
  def distinctCounts(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      measures: Vector[Measure],
      query: QueryContext,
  )(fold: Vector[Measure] => Groups): Groups =
    val out = GroupShape
      .output(fields, Vector.empty, measures)
      .getOrElse(throw new IllegalStateException("a distinct count has no type"))
    val others = measures.collect {
      case measure @ (Measure.Sum(_) | Measure.Min(_) | Measure.Max(_) | Measure.Present(_) |
          Measure.Pick(_, _, _) | Measure.StringAgg(_, _, _) | Measure.Quantile(_, _, _, _, _)) =>
        measure
    }
    val counts = measures
      .collect { case Measure.Distinct(at) => at }
      .distinct
      .map { at =>
        at -> distinctCount(batches, at, query)
      }
      .toMap
    // The count of the rows comes first, and then a column for each measure.
    val made = fold(others)._2.columns.iterator
    val columns = Vector(made.next()) ++ measures.map {
      case Measure.Distinct(at) =>
        Int64Column.of(Array(counts.getOrElse(at, 0L)), Validity.allValid(1), 1)
      case _ => made.next()
    }
    (out, new ColumnBatch(columns.map(_.logicalType), columns, 1))

  private def distinctCount(batches: Seq[ColumnBatch], at: Int, query: QueryContext): Long =
    val count = new LongAdder
    val values = batches.iterator.map { batch =>
      val column = columnAt(batch, at)
      new ColumnBatch(Vector(column.logicalType), Vector(column), batch.length)
    }
    BagSpill.eachDistinct(values.toVector, 1, query) { bag =>
      // At most one row is the null.
      val column = columnAt(bag, 0)
      count.add((0 until bag.length).count(column.isValid).toLong)
    }
    count.sum()

  private def columnAt(batch: ColumnBatch, at: Int): Column =
    batch.columns.lift(at).getOrElse(throw new IllegalStateException(s"no column $at"))
