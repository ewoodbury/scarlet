package com.ewoodbury.scarlet.columnar

import com.ewoodbury.scarlet.core.*

/**
 * One int key whose measures are sums or presents of int or long columns, folded without boxing a
 * row. Same output as the list fold: key, count, then one column per measure, first-seen order. A
 * null key drops the row; a null measure counts but is skipped; a sum that saw nothing is null.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] object IntKeyGroupList:

  /**
   * Some(batch) for one int key with sum or present measures over int or long columns, None for
   * any other shape or a batch whose columns are not the ones the shape names.
   */
  def aggregate(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Option[ColumnBatch] =
    val shaped = keys.size == 1 && fields.lift(keys(0)).exists(_.kind == ColumnKind.Int32) &&
      measures.forall(measure => ordinal(measure).exists(at => intOrLong(fields, at)))
    if !shaped || !batches.forall(batch => typed(batch, keys(0), measures)) then None
    else Some(run(batches, keys(0), measures))

  private def ordinal(measure: Measure): Option[Int] = measure match
    case Measure.Sum(at) => Some(at)
    case Measure.Present(at) => Some(at)
    case Measure.Min(_) | Measure.Max(_) | Measure.Distinct(_) => None

  private def intOrLong(fields: Vector[ColumnField], at: Int): Boolean =
    fields
      .lift(at)
      .exists(field => field.kind == ColumnKind.Int32 || field.kind == ColumnKind.Int64)

  private def typed(batch: ColumnBatch, key: Int, measures: Vector[Measure]): Boolean =
    batch.columns.lift(key).exists(_.isInstanceOf[Int32Column]) &&
      measures.forall(measure => ordinal(measure).flatMap(batch.columns.lift).exists(longish))

  private def longish(column: Column): Boolean = column match
    case _: Int32Column | _: Int64Column => true
    case _ => false

  private def longAt(column: Column, row: Int): Long = column match
    case ints: Int32Column => ints.values(row).toLong
    case longs: Int64Column => longs.values(row)
    case _ => 0L

  private def run(batches: Seq[ColumnBatch], key: Int, measures: Vector[Measure]): ColumnBatch =
    val width = measures.size
    val sums = measures.map { measure =>
      measure match
        case Measure.Sum(_) => true
        case _ => false
    }.toArray
    val ords = measures.flatMap(ordinal).toArray
    val table = new Table(width)
    batches.foreach { batch =>
      val keyColumn = batch.columns(key) match
        case ints: Int32Column => ints
        case other => throw new IllegalArgumentException(s"key column is ${other.logicalType}")
      val cols = ords.map(index => batch.columns(index))
      var row = 0
      while row < batch.length do
        if keyColumn.isValid(row) then
          val base = table.slot(keyColumn.values(row)) * width
          var measure = 0
          while measure < width do
            val col = cols(measure)
            if col.isValid(row) then
              table.seen(base + measure) = true
              table.acc(base + measure) += (if sums(measure) then longAt(col, row) else 1L)
            measure += 1
        row += 1
    }
    val groups = table.size
    val all = Validity.allValid(groups)
    val measureColumns = (0 until width).map { measure =>
      val values = Array.tabulate(groups)(group => table.acc(group * width + measure))
      val validity =
        if sums(measure) then Validity.pack(groups, group => table.seen(group * width + measure))
        else all
      Int64Column.of(values, validity, groups)
    }
    val columns: IndexedSeq[Column] = Vector(
      Int32Column.of(java.util.Arrays.copyOf(table.keys, groups), all, groups),
      Int64Column.of(java.util.Arrays.copyOf(table.counts, groups), all, groups),
    ) ++ measureColumns
    new ColumnBatch(columns.map(_.logicalType), columns, groups)

  /** Open addressing from key to group; groups are numbered in first-seen order. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private final class Table(val width: Int):
    private var mask = 1023
    private var slots = Array.fill(mask + 1)(-1)
    var size = 0
    var keys = new Array[Int](256)
    var counts = new Array[Long](256)
    var acc = new Array[Long](256 * width)
    var seen = new Array[Boolean](256 * width)

    def slot(key: Int): Int =
      var probe = mix(key) & mask
      while slots(probe) >= 0 && keys(slots(probe)) != key do probe = (probe + 1) & mask
      val found = slots(probe)
      val group =
        if found >= 0 then found
        else
          if size == keys.length then grow()
          keys(size) = key
          slots(probe) = size
          size += 1
          if size * 2 > mask then rehash()
          size - 1
      counts(group) += 1L
      group

    private def mix(key: Int): Int =
      val mixed = key * 0x9e3779b9
      mixed ^ (mixed >>> 16)

    private def grow(): Unit =
      val next = keys.length * 2
      keys = java.util.Arrays.copyOf(keys, next)
      counts = java.util.Arrays.copyOf(counts, next)
      acc = java.util.Arrays.copyOf(acc, next * width)
      seen = java.util.Arrays.copyOf(seen, next * width)

    private def rehash(): Unit =
      mask = mask * 2 + 1
      slots = Array.fill(mask + 1)(-1)
      var group = 0
      while group < size do
        var probe = mix(keys(group)) & mask
        while slots(probe) >= 0 do probe = (probe + 1) & mask
        slots(probe) = group
        group += 1
