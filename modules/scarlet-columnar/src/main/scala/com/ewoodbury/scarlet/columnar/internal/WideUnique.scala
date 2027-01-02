package com.ewoodbury.scarlet.columnar.internal

/**
 * First-seen distinct rows of wide batches. Nulls in a column compare equal. `-0.0` and `0.0`
 * compare equal, and the first value's bits are kept. A later duplicate is dropped. Output order
 * is the first time each tuple appeared. Distinct INTERSECT keeps first-seen left rows that appear
 * on the right. Distinct EXCEPT keeps first-seen left rows that do not. `all` keeps or subtracts
 * copies by multiplicity, in left order.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.Equals",
    "org.wartremover.warts.SeqApply",
  ),
)
private[scarlet] object WideUnique:

  def apply(batches: Seq[ColumnBatch]): ColumnBatch =
    require(batches.nonEmpty, "distinct needs a batch")
    val indexed = batches.toIndexedSeq
    val kept =
      singleKey(indexed).map(key => firstSeenSingle(indexed)(key)).getOrElse(firstSeen(indexed))
    val total = indexed.foldLeft(0)((sum, batch) => sum + batch.length)
    if kept.length == total && indexed.size == 1 then atBatch(indexed, 0)
    else WideOrder.gather(indexed, kept)

  def intersect(left: Seq[ColumnBatch], right: Seq[ColumnBatch], all: Boolean): ColumnBatch =
    keep(left, right, present = true, all)

  def except(left: Seq[ColumnBatch], right: Seq[ColumnBatch], all: Boolean): ColumnBatch =
    keep(left, right, present = false, all)

  private def keep(
      left: Seq[ColumnBatch],
      right: Seq[ColumnBatch],
      present: Boolean,
      all: Boolean,
  ): ColumnBatch =
    require(left.nonEmpty, "set op needs a left batch")
    require(right.nonEmpty, "set op needs a right batch")
    val lefts = left.toIndexedSeq
    val rights = right.toIndexedSeq
    val kept =
      if all then bagMatching(lefts, rights, present)
      else
        singleKey(lefts, rights)
          .map(key => firstSeenMatchingSingle(lefts, rights, present)(key))
          .getOrElse(firstSeenMatching(lefts, rights, present))
    val total = lefts.foldLeft(0)((sum, batch) => sum + batch.length)
    if kept.length == total && lefts.size == 1 then atBatch(lefts, 0)
    else WideOrder.gather(lefts, kept)

  private def firstSeenMatching(
      lefts: IndexedSeq[ColumnBatch],
      rights: IndexedSeq[ColumnBatch],
      present: Boolean,
  ): Array[Int] =
    val total = lefts.foldLeft(0)((sum, batch) => sum + batch.length)
    if total == 0 then Array.emptyIntArray
    else
      val member = members(rights)
      val starts = prefix(lefts)
      val cap = ColumnHash.tableSize(total)
      val table = Array.fill(cap)(-1)
      val kept = new Array[Int](total)
      var count = 0
      var global = 0
      var batch = 0
      while batch < lefts.size do
        val rows = atBatch(lefts, batch).length
        var row = 0
        while row < rows do
          val hash = hashRow(lefts, batch, row)
          var slot = ColumnHash.mix(hash) & (cap - 1)
          var placed = false
          var novel = false
          while !placed do
            val existing = table(slot)
            if existing < 0 then
              table(slot) = global
              novel = true
              placed = true
            else if sameRow(lefts, starts, existing, batch, row) then placed = true
            else slot = (slot + 1) & (cap - 1)
          if novel && member.contains(lefts, batch, row) == present then
            kept(count) = global
            count += 1
          global += 1
          row += 1
        batch += 1
      java.util.Arrays.copyOf(kept, count)

  private def bagMatching(
      lefts: IndexedSeq[ColumnBatch],
      rights: IndexedSeq[ColumnBatch],
      present: Boolean,
  ): Array[Int] =
    val total = lefts.foldLeft(0)((sum, batch) => sum + batch.length)
    if total == 0 then Array.emptyIntArray
    else
      val bag = bags(rights)
      val kept = new Array[Int](total)
      var count = 0
      var global = 0
      var batch = 0
      while batch < lefts.size do
        val rows = atBatch(lefts, batch).length
        var row = 0
        while row < rows do
          if bag.take(lefts, batch, row) == present then
            kept(count) = global
            count += 1
          global += 1
          row += 1
        batch += 1
      java.util.Arrays.copyOf(kept, count)

  private def bags(batches: IndexedSeq[ColumnBatch]): Bags =
    val total = batches.foldLeft(0)((sum, batch) => sum + batch.length)
    if total == 0 then Bags.empty
    else
      val starts = prefix(batches)
      val cap = ColumnHash.tableSize(total)
      val table = Array.fill(cap)(-1)
      val counts = new Array[Int](total)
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
              counts(global) = 1
              placed = true
            else if sameRow(batches, starts, existing, batch, row) then
              counts(existing) += 1
              placed = true
            else slot = (slot + 1) & (cap - 1)
          global += 1
          row += 1
        batch += 1
      Bags(batches, starts, table, counts, cap)

  private final class Bags(
      batches: IndexedSeq[ColumnBatch],
      starts: Array[Int],
      table: Array[Int],
      counts: Array[Int],
      cap: Int,
  ):
    def take(lefts: IndexedSeq[ColumnBatch], batch: Int, row: Int): Boolean =
      if table.isEmpty then false
      else
        val hash = hashRow(lefts, batch, row)
        var slot = ColumnHash.mix(hash) & (cap - 1)
        var found = false
        var done = false
        while !done do
          val existing = table(slot)
          if existing < 0 then done = true
          else if sameAcross(batches, starts, existing, lefts, batch, row) then
            if counts(existing) > 0 then
              counts(existing) -= 1
              found = true
            done = true
          else slot = (slot + 1) & (cap - 1)
        found

  private object Bags:
    val empty: Bags =
      Bags(IndexedSeq.empty, Array.emptyIntArray, Array.emptyIntArray, Array.emptyIntArray, 1)

  private def members(batches: IndexedSeq[ColumnBatch]): Members =
    val total = batches.foldLeft(0)((sum, batch) => sum + batch.length)
    if total == 0 then Members.empty
    else
      val starts = prefix(batches)
      val cap = ColumnHash.tableSize(total)
      val table = Array.fill(cap)(-1)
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
              placed = true
            else if sameRow(batches, starts, existing, batch, row) then placed = true
            else slot = (slot + 1) & (cap - 1)
          global += 1
          row += 1
        batch += 1
      Members(batches, starts, table, cap)

  private final class Members(
      batches: IndexedSeq[ColumnBatch],
      starts: Array[Int],
      table: Array[Int],
      cap: Int,
  ):
    def contains(lefts: IndexedSeq[ColumnBatch], batch: Int, row: Int): Boolean =
      if table.isEmpty then false
      else
        val hash = hashRow(lefts, batch, row)
        var slot = ColumnHash.mix(hash) & (cap - 1)
        var found = false
        var done = false
        while !done do
          val existing = table(slot)
          if existing < 0 then done = true
          else if sameAcross(batches, starts, existing, lefts, batch, row) then
            found = true
            done = true
          else slot = (slot + 1) & (cap - 1)
        found

  private object Members:
    val empty: Members = Members(IndexedSeq.empty, Array.emptyIntArray, Array.emptyIntArray, 1)

  private def sameAcross(
      rights: IndexedSeq[ColumnBatch],
      starts: Array[Int],
      global: Int,
      lefts: IndexedSeq[ColumnBatch],
      leftBatch: Int,
      leftRow: Int,
  ): Boolean =
    val (rightBatch, rightRow) = locate(starts, global)
    val left = atBatch(lefts, leftBatch)
    val right = atBatch(rights, rightBatch)
    var ordinal = 0
    var same = left.columns.size == right.columns.size
    while same && ordinal < left.columns.size do
      same = sameCell(right, left, ordinal, rightRow, leftRow)
      ordinal += 1
    same

  private def int32Column(batch: ColumnBatch): Int32Column =
    batch.columns match
      case (ints: Int32Column) +: _ => ints
      case other =>
        throw new IllegalArgumentException(s"single-key path needs an Int32 column, found $other")

  private def int64Column(batch: ColumnBatch): Int64Column =
    batch.columns match
      case (longs: Int64Column) +: _ => longs
      case other =>
        throw new IllegalArgumentException(s"single-key path needs an Int64 column, found $other")

  /** One Int32 or Int64 column, the same kind in every batch of both sides. */
  private enum SingleKey:
    case Int32
    case Int64

  private def singleKey(batches: IndexedSeq[ColumnBatch]): Option[SingleKey] =
    if (batches.isEmpty) then None
    else if (batches.forall(singleInt32)) then Some(SingleKey.Int32)
    else if (batches.forall(singleInt64)) then Some(SingleKey.Int64)
    else None

  private def singleKey(
      lefts: IndexedSeq[ColumnBatch],
      rights: IndexedSeq[ColumnBatch],
  ): Option[SingleKey] =
    (singleKey(lefts), singleKey(rights)) match
      case (Some(left), Some(right)) if left == right => Some(left)
      case _ => None

  private def singleInt32(batch: ColumnBatch): Boolean =
    batch.columns match
      case (_: Int32Column) +: Nil => true
      case _ => false

  private def singleInt64(batch: ColumnBatch): Boolean =
    batch.columns match
      case (_: Int64Column) +: Nil => true
      case _ => false

  /**
   * First-seen globals for a single int or long key, through the primitive sets of
   * [[DistinctKernel]]. A null is one value, as in the generic path.
   */
  private def firstSeenSingle(batches: IndexedSeq[ColumnBatch])(key: SingleKey): Array[Int] =
    val total = batches.foldLeft(0)((sum, batch) => sum + batch.length)
    if (total == 0) then Array.emptyIntArray
    else
      val kept = new Array[Int](total)
      var count = 0
      var global = 0
      var hasNull = false
      var batch = 0
      key match
        case SingleKey.Int32 =>
          val set = new DistinctKernel.IntSet(total)
          while (batch < batches.size) do
            val column = int32Column(atBatch(batches, batch))
            var row = 0
            while (row < column.length) do
              if (column.isValid(row)) then
                if (set.add(column.values(row))) then
                  kept(count) = global
                  count += 1
              else if (!hasNull) then
                hasNull = true
                kept(count) = global
                count += 1
              global += 1
              row += 1
            batch += 1
        case SingleKey.Int64 =>
          val set = new DistinctKernel.LongSet(total)
          while (batch < batches.size) do
            val column = int64Column(atBatch(batches, batch))
            var row = 0
            while (row < column.length) do
              if (column.isValid(row)) then
                if (set.add(column.values(row))) then
                  kept(count) = global
                  count += 1
              else if (!hasNull) then
                hasNull = true
                kept(count) = global
                count += 1
              global += 1
              row += 1
            batch += 1
      java.util.Arrays.copyOf(kept, count)

  /**
   * First-seen left globals present (or absent) on the right, for a single int or long key. The
   * right side is one set, the left side one more for first-seen; nulls are one value on each
   * side, as in the generic path.
   */
  private def firstSeenMatchingSingle(
      lefts: IndexedSeq[ColumnBatch],
      rights: IndexedSeq[ColumnBatch],
      present: Boolean,
  )(key: SingleKey): Array[Int] =
    val total = lefts.foldLeft(0)((sum, batch) => sum + batch.length)
    if (total == 0) then Array.emptyIntArray
    else
      val kept = new Array[Int](total)
      var count = 0
      var global = 0
      key match
        case SingleKey.Int32 =>
          val right =
            new DistinctKernel.IntSet(rights.foldLeft(0)((sum, batch) => sum + batch.length))
          var rightHasNull = false
          rights.foreach { batch =>
            val column = int32Column(batch)
            var row = 0
            while (row < column.length) do
              if (column.isValid(row)) then
                val _ = right.add(column.values(row))
              else rightHasNull = true
              row += 1
          }
          val seen = new DistinctKernel.IntSet(total)
          var seenNull = false
          var batch = 0
          while (batch < lefts.size) do
            val column = int32Column(atBatch(lefts, batch))
            var row = 0
            while (row < column.length) do
              if (column.isValid(row)) then
                if (seen.add(column.values(row)) && right.contains(column.values(row)) == present)
                then
                  kept(count) = global
                  count += 1
              else if (!seenNull) then
                seenNull = true
                if (rightHasNull == present) then
                  kept(count) = global
                  count += 1
              global += 1
              row += 1
            batch += 1
        case SingleKey.Int64 =>
          val right =
            new DistinctKernel.LongSet(rights.foldLeft(0)((sum, batch) => sum + batch.length))
          var rightHasNull = false
          rights.foreach { batch =>
            val column = int64Column(batch)
            var row = 0
            while (row < column.length) do
              if (column.isValid(row)) then
                val _ = right.add(column.values(row))
              else rightHasNull = true
              row += 1
          }
          val seen = new DistinctKernel.LongSet(total)
          var seenNull = false
          var batch = 0
          while (batch < lefts.size) do
            val column = int64Column(atBatch(lefts, batch))
            var row = 0
            while (row < column.length) do
              if (column.isValid(row)) then
                if (seen.add(column.values(row)) && right.contains(column.values(row)) == present)
                then
                  kept(count) = global
                  count += 1
              else if (!seenNull) then
                seenNull = true
                if (rightHasNull == present) then
                  kept(count) = global
                  count += 1
              global += 1
              row += 1
            batch += 1
      java.util.Arrays.copyOf(kept, count)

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
    var lo = 0
    var hi = starts.length - 1
    while lo < hi do
      val mid = (lo + hi + 1) >>> 1
      if starts(mid) <= global then lo = mid
      else hi = mid - 1
    (lo, global - starts(lo))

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
    case dates: DateColumn => dates.values(row)
    case longs: Int64Column => java.lang.Long.hashCode(longs.values(row))
    case stamps: TimestampColumn => java.lang.Long.hashCode(stamps.values(row))
    case times: TimeColumn => java.lang.Long.hashCode(times.values(row))
    case doubles: Float64Column =>
      java.lang.Long.hashCode(canonicalDouble(doubles.values(row)))
    case floats: Float32Column =>
      java.lang.Integer.hashCode(canonicalFloat(floats.values(row)))
    case bools: BoolColumn => bools.values(row).toInt
    case text: DictUtf8Column => text.texts(text.codes(row)).hashCode
    case decimals: DecimalColumn =>
      31 * decimals.scale + java.lang.Long.hashCode(decimals.lows(row)) ^
        Decimal128.highHash(decimals, row)
    case binary: BinaryColumn =>
      BinaryKey.hashBinary(binary.bytes, binary.offsets(row), binary.offsets(row + 1))
    case uuid: UuidColumn =>
      BinaryKey.hashUuid(uuid.msbs(row), uuid.lssbs(row))
    case nested: NestedColumn =>
      com.ewoodbury.scarlet.core.internal.UnsupportedColumn.nested(nested.kind)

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
        case (l: DateColumn, r: DateColumn) => l.values(leftRow) == r.values(rightRow)
        case (l: Int64Column, r: Int64Column) => l.values(leftRow) == r.values(rightRow)
        case (l: TimestampColumn, r: TimestampColumn) => l.values(leftRow) == r.values(rightRow)
        case (l: TimeColumn, r: TimeColumn) => l.values(leftRow) == r.values(rightRow)
        case (l: Float64Column, r: Float64Column) =>
          canonicalDouble(l.values(leftRow)) == canonicalDouble(r.values(rightRow))
        case (l: Float32Column, r: Float32Column) =>
          canonicalFloat(l.values(leftRow)) == canonicalFloat(r.values(rightRow))
        case (l: BoolColumn, r: BoolColumn) => l.values(leftRow) == r.values(rightRow)
        case (l: DictUtf8Column, r: DictUtf8Column) =>
          l.texts(l.codes(leftRow)) == r.texts(r.codes(rightRow))
        case (l: DecimalColumn, r: DecimalColumn) =>
          l.scale == r.scale && l.lows(leftRow) == r.lows(rightRow) &&
          l.highAt(leftRow) == r.highAt(rightRow)
        case (l: BinaryColumn, r: BinaryColumn) =>
          java.util.Arrays.equals(
            l.bytes,
            l.offsets(leftRow),
            l.offsets(leftRow + 1),
            r.bytes,
            r.offsets(rightRow),
            r.offsets(rightRow + 1),
          )
        case (l: UuidColumn, r: UuidColumn) =>
          l.msbs(leftRow) == r.msbs(rightRow) && l.lssbs(leftRow) == r.lssbs(rightRow)
        case _ => false

  private def atBatch(batches: IndexedSeq[ColumnBatch], index: Int): ColumnBatch =
    batches.lift(index).getOrElse {
      throw new IllegalArgumentException(s"batch $index outside ${batches.size}")
    }

  private def columnAt(batch: ColumnBatch, ordinal: Int): Column =
    ColumnKernel.columnAt(batch, ordinal)

  /**
   * `-0.0` bits are `Long.MinValue`. Scala `==` treats that value as `0.0`, whose bits are `0`.
   * Same canonicalization as `DistinctKernel`.
   */
  private def canonicalDouble(value: Double): Long =
    val bits = java.lang.Double.doubleToLongBits(value)
    if bits == Long.MinValue then 0L else bits

  /** `-0.0f` bits are `Int.MinValue`. Scala `==` treats that value as `0.0f`. */
  private def canonicalFloat(value: Float): Int =
    val bits = java.lang.Float.floatToIntBits(value)
    if bits == Int.MinValue then 0 else bits
