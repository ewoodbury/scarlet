package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.UnsupportedColumn

/**
 * Rows that are kept once, with counts. The first `keys` columns make a row, and nulls in them
 * compare equal. Each column after them is a count, which is never null, and [[merge]] adds the
 * counts of equal rows. Rows are equal here when [[WideUnique]] calls them equal.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object WideBags:

  /** The rows of `batches`, each once, in the order they first appear. */
  def merge(batches: Vector[ColumnBatch], keys: Int): ColumnBatch =
    require(batches.nonEmpty, "a merge of rows needs a batch")
    val all = batches match
      case Vector(one) => one
      case several => ColumnBatches.concat(several)
    val rows = all.length
    if rows < 2 then all
    else
      val counts = Vector.range(keys, all.columns.length)
      val groupOf = new Array[Int](rows)
      val firsts = firstSeen(all, keys, groupOf)
      if firsts.length == rows then all
      else
        val kept = all.columns.take(keys).map { column =>
          ColumnBatches.gather(column, firsts, firsts.length, firsts.length)
        }
        val sums = counts.map(at => sum(longs(all, at), groupOf, firsts.length))
        ColumnBatches.compactDictionaries(
          new ColumnBatch(all.schema, kept.toVector ++ sums, firsts.length),
        )

  /** `batch` with the counts `left` and `right` for each of its rows. */
  def counted(batch: ColumnBatch, left: Long, right: Long): ColumnBatch =
    val added = Vector(left, right).map { count =>
      val values = new Array[Long](batch.length)
      if count != 0L then java.util.Arrays.fill(values, count)
      Int64Column.of(values, Validity.allValid(batch.length), batch.length)
    }
    new ColumnBatch(batch.schema ++ added.map(_.logicalType), batch.columns ++ added, batch.length)

  /** The rows of `bag`, with their counts, that `copies` wants at least once. */
  def wanted(bag: ColumnBatch, keys: Int)(copies: (Long, Long) => Long): ColumnBatch =
    val left = longs(bag, keys)
    val right = longs(bag, keys + 1)
    val picked = new Array[Int](bag.length)
    var taken = 0
    var row = 0
    while row < bag.length do
      if copies(left(row), right(row)) > 0L then
        picked(taken) = row
        taken += 1
      row += 1
    if taken == bag.length then bag
    else WideOrder.gather(IndexedSeq(bag), java.util.Arrays.copyOf(picked, taken))

  /**
   * Gives `out` each row of `bag` as often as `copies` says for its two counts, without the
   * counts, in batches of at most `most` rows.
   */
  def expand(bag: ColumnBatch, keys: Int, most: Int)(copies: (Long, Long) => Long)(
      out: ColumnBatch => Unit,
  ): Unit =
    val left = longs(bag, keys)
    val right = longs(bag, keys + 1)
    val rows = new ColumnBatch(bag.schema.take(keys), bag.columns.take(keys), bag.length)
    val picked = new Array[Int](most)
    var taken = 0
    def flush(): Unit =
      if taken > 0 then
        out(WideOrder.gather(IndexedSeq(rows), java.util.Arrays.copyOf(picked, taken)))
        taken = 0
    var row = 0
    while row < bag.length do
      var more = copies(left(row), right(row))
      while more > 0L do
        val now = math.min(more, (most - taken).toLong).toInt
        java.util.Arrays.fill(picked, taken, taken + now, row)
        taken += now
        more -= now
        if taken == most then flush()
      row += 1
    flush()

  /** The first row of each group, in order. Sets the group of every row. */
  private def firstSeen(batch: ColumnBatch, keys: Int, groupOf: Array[Int]): Array[Int] =
    val rows = batch.length
    val hashAt = KeyHash.of(batch, Vector.range(0, keys))
    val same = Array.tabulate(keys)(at => RowSame.of(ColumnKernel.columnAt(batch, at)))
    val mask = ColumnHash.tableSize(rows) - 1
    // A group plus one in each slot that is taken.
    val slots = new Array[Int](mask + 1)
    val hashes = new Array[Int](rows)
    val firsts = new Array[Int](rows)
    var groups = 0
    var row = 0
    while row < rows do
      val hash = hashAt(row)
      // A part that was split on some bits of the hash has the same ones in every row.
      var slot = ColumnHash.mix(hash) & mask
      var found = -1
      while found < 0 do
        val group = slots(slot) - 1
        if group < 0 then
          slots(slot) = groups + 1
          hashes(groups) = hash
          firsts(groups) = row
          found = groups
          groups += 1
        else if hashes(group) == hash && sameRow(same, firsts(group), row) then found = group
        else slot = (slot + 1) & mask
      groupOf(row) = found
      row += 1
    java.util.Arrays.copyOf(firsts, groups)

  private def sameRow(columns: Array[RowSame], left: Int, right: Int): Boolean =
    var at = 0
    while at < columns.length && columns(at).same(left, right) do at += 1
    at == columns.length

  private def sum(values: Array[Long], groupOf: Array[Int], groups: Int): Column =
    val sums = new Array[Long](groups)
    var row = 0
    while row < groupOf.length do
      sums(groupOf(row)) += values(row)
      row += 1
    Int64Column.of(sums, Validity.allValid(groups), groups)

  private def longs(batch: ColumnBatch, at: Int): Array[Long] =
    ColumnHash.int64At(batch, at).values

/** Whether two rows of one column hold the same value, or both none. */
private[columnar] sealed abstract class RowSame(words: Array[Long]):

  protected def equal(left: Int, right: Int): Boolean

  final def same(left: Int, right: Int): Boolean =
    val present = Validity.isSet(words, left)
    present == Validity.isSet(words, right) && (!present || equal(left, right))

private[columnar] object RowSame:

  def of(column: Column): RowSame =
    val words = column.validity.words
    column match
      case c: Int32Column => new Ints(c.values, words)
      case c: DateColumn => new Ints(c.values, words)
      case c: Int64Column => new Longs(c.values, words)
      case c: TimestampColumn => new Longs(c.values, words)
      case c: TimeColumn => new Longs(c.values, words)
      case c: DecimalColumn if c.isWide => new Wides(c.highs, c.lows, words)
      case c: DecimalColumn => new Longs(c.values, words)
      case c: BoolColumn => new Bytes(c.values, words)
      case c: DictUtf8Column => new Strings(c, words)
      case c: Float64Column =>
        new RowSame(words):
          protected def equal(left: Int, right: Int): Boolean =
            java.lang.Double.doubleToLongBits(c.values(left)) ==
              java.lang.Double.doubleToLongBits(c.values(right))
      case c: Float32Column =>
        new RowSame(words):
          protected def equal(left: Int, right: Int): Boolean =
            java.lang.Float.floatToIntBits(c.values(left)) ==
              java.lang.Float.floatToIntBits(c.values(right))
      case c: BinaryColumn =>
        new RowSame(words):
          protected def equal(left: Int, right: Int): Boolean =
            java.util.Arrays.equals(
              c.bytes,
              c.offsets(left),
              c.offsets(left + 1),
              c.bytes,
              c.offsets(right),
              c.offsets(right + 1),
            )
      case c: UuidColumn =>
        new RowSame(words):
          protected def equal(left: Int, right: Int): Boolean =
            c.msbs(left) == c.msbs(right) && c.lssbs(left) == c.lssbs(right)
      case nested: NestedColumn => UnsupportedColumn.nested(nested.kind)

  private final class Ints(values: Array[Int], words: Array[Long]) extends RowSame(words):
    protected def equal(left: Int, right: Int): Boolean = values(left) == values(right)

  private final class Longs(values: Array[Long], words: Array[Long]) extends RowSame(words):
    protected def equal(left: Int, right: Int): Boolean = values(left) == values(right)

  private final class Wides(highs: Array[Long], lows: Array[Long], words: Array[Long])
      extends RowSame(words):
    protected def equal(left: Int, right: Int): Boolean =
      lows(left) == lows(right) && highs(left) == highs(right)

  private final class Bytes(values: Array[Byte], words: Array[Long]) extends RowSame(words):
    protected def equal(left: Int, right: Int): Boolean = values(left) == values(right)

  private final class Strings(column: DictUtf8Column, words: Array[Long]) extends RowSame(words):
    private val codes = column.codes
    private val texts = column.texts
    protected def equal(left: Int, right: Int): Boolean =
      // One dictionary can name a text twice.
      codes(left) == codes(right) || texts.same(codes(left), texts, codes(right))
