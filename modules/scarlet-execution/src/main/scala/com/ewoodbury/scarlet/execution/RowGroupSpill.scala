package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.LongAdder

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.ColumnField
import com.ewoodbury.scarlet.core.internal.{GroupShape, Measure, SpillHotKeyException}

/**
 * Groups that cannot be merged from partial ones, such as several distinct counts or a sum of
 * doubles, over rows that do not fit in memory. [[GroupSpill]] is for the others.
 */
private[execution] object RowGroupSpill:

  type Groups = (Vector[ColumnField], ColumnBatch)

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
        SpillStore.withSpill(
          SpillStore.directory(conf),
          conf.spillMaxFiles,
          conf.spillMaxBytes,
        )(store => split(store, batches.iterator, 0).foreach(finish(store, _, 0)))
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
      SpillStore.withSpill(
        SpillStore.directory(conf),
        conf.spillMaxFiles,
        conf.spillMaxBytes,
      ) { store =>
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
      case measure @ (Measure.Sum(_) | Measure.Min(_) | Measure.Max(_) | Measure.Present(_)) =>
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
