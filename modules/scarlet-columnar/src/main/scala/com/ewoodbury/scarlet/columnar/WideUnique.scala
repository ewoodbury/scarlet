package com.ewoodbury.scarlet.columnar

/**
 * First-seen distinct rows of wide batches. Nulls in a column compare equal. A later duplicate is
 * dropped. Output order is the first time each tuple appeared.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.Equals",
    "org.wartremover.warts.SeqApply",
  ),
)
object WideUnique:

  def apply(batches: Seq[ColumnBatch]): ColumnBatch =
    require(batches.nonEmpty, "distinct needs a batch")
    val indexed = batches.toIndexedSeq
    val kept = firstSeen(indexed)
    val total = indexed.foldLeft(0)((sum, batch) => sum + batch.length)
    if kept.length == total && indexed.size == 1 then atBatch(indexed, 0)
    else WideOrder.gather(indexed, kept)

  private def firstSeen(batches: IndexedSeq[ColumnBatch]): Array[Int] =
    val total = batches.foldLeft(0)((sum, batch) => sum + batch.length)
    if total == 0 then Array.emptyIntArray
    else
      val starts = prefix(batches)
      val cap = ColumnHash.tableSize(total)
      val table = Array.fill(cap)(-1)
      val kept = new Array[Int](total)
      var count = 0
      var global = 0
      var batch = 0
      while batch < batches.size do
        val rows = atBatch(batches, batch).length
        var row = 0
        while row < rows do
          val hash = hashRow(batches, batch, row)
          var slot = ColumnHash.mix(hash) & (cap - 1)
          var placed = false
          while !placed do
            val existing = table(slot)
            if existing < 0 then
              table(slot) = global
              kept(count) = global
              count += 1
              placed = true
            else if sameRow(batches, starts, existing, batch, row) then placed = true
            else slot = (slot + 1) & (cap - 1)
          global += 1
          row += 1
        batch += 1
      java.util.Arrays.copyOf(kept, count)

  private def prefix(batches: IndexedSeq[ColumnBatch]): Array[Int] =
    val starts = new Array[Int](batches.size)
    var at = 0
    var batch = 0
    while batch < batches.size do
      starts(batch) = at
      at += atBatch(batches, batch).length
      batch += 1
    starts

  private def locate(starts: Array[Int], global: Int): (Int, Int) =
    var batch = 0
    var found = 0
    while batch < starts.length && starts(batch) <= global do
      found = batch
      batch += 1
    (found, global - starts(found))

  private def sameRow(
      batches: IndexedSeq[ColumnBatch],
      starts: Array[Int],
      global: Int,
      rightBatch: Int,
      rightRow: Int,
  ): Boolean =
    val (leftBatch, leftRow) = locate(starts, global)
    val left = atBatch(batches, leftBatch)
    val right = atBatch(batches, rightBatch)
    var ordinal = 0
    var same = left.columns.size == right.columns.size
    while same && ordinal < left.columns.size do
      same = sameCell(left, right, ordinal, leftRow, rightRow)
      ordinal += 1
    same

  private def hashRow(batches: IndexedSeq[ColumnBatch], batch: Int, row: Int): Int =
    val table = atBatch(batches, batch)
    var hash = 1
    var ordinal = 0
    while ordinal < table.columns.size do
      hash = 31 * hash + hashCell(table, ordinal, row)
      ordinal += 1
    hash

  private def hashCell(batch: ColumnBatch, ordinal: Int, row: Int): Int =
    val column = columnAt(batch, ordinal)
    if !column.isValid(row) then 0 else hashTyped(column, row)

  private def hashTyped(column: Column, row: Int): Int = column match
    case ints: Int32Column => ints.values(row)
    case longs: Int64Column => java.lang.Long.hashCode(longs.values(row))
    case doubles: Float64Column =>
      java.lang.Long.hashCode(java.lang.Double.doubleToLongBits(doubles.values(row)))
    case floats: Float32Column =>
      java.lang.Integer.hashCode(java.lang.Float.floatToIntBits(floats.values(row)))
    case bools: BoolColumn => bools.values(row).toInt
    case text: DictUtf8Column => text.dictionary(text.codes(row)).hashCode
    case decimals: DecimalColumn =>
      31 * decimals.scale + java.lang.Long.hashCode(decimals.values(row))

  private def sameCell(
      left: ColumnBatch,
      right: ColumnBatch,
      ordinal: Int,
      leftRow: Int,
      rightRow: Int,
  ): Boolean =
    val a = columnAt(left, ordinal)
    val b = columnAt(right, ordinal)
    val leftPresent = a.isValid(leftRow)
    val rightPresent = b.isValid(rightRow)
    if !leftPresent && !rightPresent then true
    else if leftPresent != rightPresent then false
    else
      (a, b) match
        case (l: Int32Column, r: Int32Column) => l.values(leftRow) == r.values(rightRow)
        case (l: Int64Column, r: Int64Column) => l.values(leftRow) == r.values(rightRow)
        case (l: Float64Column, r: Float64Column) =>
          java.lang.Double.doubleToLongBits(l.values(leftRow)) ==
            java.lang.Double.doubleToLongBits(r.values(rightRow))
        case (l: Float32Column, r: Float32Column) =>
          java.lang.Float.floatToIntBits(l.values(leftRow)) ==
            java.lang.Float.floatToIntBits(r.values(rightRow))
        case (l: BoolColumn, r: BoolColumn) => l.values(leftRow) == r.values(rightRow)
        case (l: DictUtf8Column, r: DictUtf8Column) =>
          l.dictionary(l.codes(leftRow)) == r.dictionary(r.codes(rightRow))
        case (l: DecimalColumn, r: DecimalColumn) =>
          l.scale == r.scale && l.values(leftRow) == r.values(rightRow)
        case _ => false

  private def atBatch(batches: IndexedSeq[ColumnBatch], index: Int): ColumnBatch =
    batches.lift(index).getOrElse {
      throw new IllegalArgumentException(s"batch $index outside ${batches.size}")
    }

  private def columnAt(batch: ColumnBatch, ordinal: Int): Column =
    ColumnKernel.columnAt(batch, ordinal)
