package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.ColumnField
import com.ewoodbury.scarlet.core.internal.{JoinKey, Reservation, Texts}

/**
 * An index over join keys that one long does not hold: text, or several columns.
 *
 * Every key becomes a number that stands for its value on the build side. A text is the code of
 * its first equal entry in the build dictionary, found by the bytes of the entry, so two sides
 * with different dictionaries agree and no string is made for a row. A value past 32 bits is its
 * rank among the build values. Two numbers make one long, and that long gets a number again when a
 * further key follows. The last long is hashed by [[LongHashJoin]].
 *
 * A null, or a value the build side does not have, is a null number, and matches nothing.
 */
private[columnar] final class JoinCodes private (
    parts: Vector[JoinCodes.Part],
    merges: Vector[JoinCodes.LongCodes],
    table: LongHashJoin.BuildOnce,
):
  /** The matching rows: of the build side, of the probe side, and how many. */
  def matches(probe: ColumnBatch, keys: Vector[Int]): (Array[Int], Array[Int], Int) =
    coded(probe, keys)
      .fold((Array.emptyIntArray, Array.emptyIntArray, 0))(table.writeIndices)

  /** The most build rows that have one key. */
  def most: Int = table.most

  /** How many build rows each row of `probe` matches. */
  def counts(probe: ColumnBatch, keys: Vector[Int]): Array[Int] =
    coded(probe, keys).fold(new Array[Int](probe.length))(table.counts)

  private def coded(probe: ColumnBatch, keys: Vector[Int]): Option[Int64Column] =
    val codes = parts.zip(keys).map((part, key) => part.of(ColumnKernel.columnAt(probe, key)))
    codes.drop(1).zip(merges.map(Option(_)) :+ None).foldLeft(codes.headOption) {
      case (done, (next, merge)) =>
        done.map { first =>
          val both = JoinCodes.packed(first, next)
          merge.fold(both)(_.of(both))
        }
    }

@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] object JoinCodes:

  /** `keys` are columns of `build`, all of a kind that [[JoinKey.together]] knows. */
  def apply(build: ColumnBatch, keys: Vector[Int], held: Reservation): JoinCodes =
    val parts = keys.map(key => partOf(ColumnKernel.columnAt(build, key), held))
    val first = parts.headOption.map(_.built).getOrElse {
      throw new IllegalArgumentException("a join needs a key")
    }
    val (whole, merges) =
      parts.drop(1).zipWithIndex.foldLeft((first, Vector.empty[LongCodes])) {
        case ((done, merges), (part, at)) =>
          held.add(build.length * 8L)
          val both = packed(done, part.built)
          if at + 2 == parts.size then (both, merges)
          else
            val merge = new LongCodes(both, held)
            (merge.built, merges :+ merge)
      }
    new JoinCodes(parts, merges, LongHashJoin.buildOnce(whole, held))

  /** About what an index over `rows` rows takes on top of their own columns. */
  def bytes(rows: Int): Long =
    LongHashJoin.retainedBuildBytes(rows) + rows * 16L + ColumnHash.tableSize(rows) * 4L

  /** Those of `pairs`, a left column and a right one each, that an index can test. */
  def tested(
      pairs: Vector[(Int, Int)],
      left: Vector[ColumnField],
      right: Vector[ColumnField],
  ): Vector[(Int, Int)] =
    pairs.filter { (a, b) =>
      left.lift(a).exists { field =>
        right.lift(b).exists(other => JoinKey.together(field.kind, other.kind))
      }
    }

  /** An outer join cannot leave a key to a filter. */
  def requireAll(pairs: Vector[(Int, Int)], tested: Vector[(Int, Int)]): Unit =
    require(tested.size == pairs.size, s"a left join cannot compare the columns $pairs")

  /** The numbers of one key: of the build rows, and of the rows of a probe column. */
  private sealed trait Part:
    def built: Int64Column
    def of(probe: Column): Int64Column

  /** Values that are their own numbers. A probe value past 32 bits is dropped by [[packed]]. */
  private final class Plain(val built: Int64Column) extends Part:
    def of(probe: Column): Int64Column = longs(probe)

  private final class Ranked(codes: LongCodes) extends Part:
    def built: Int64Column = codes.built
    def of(probe: Column): Int64Column = codes.of(longs(probe))

  private final class Worded(codes: TextCodes) extends Part:
    def built: Int64Column = codes.built
    def of(probe: Column): Int64Column = codes.of(text(probe))

  private def partOf(column: Column, held: Reservation): Part = column match
    case words: DictUtf8Column => new Worded(new TextCodes(words, held))
    case other =>
      other match
        case _: (Int32Column | DateColumn) => held.add(other.length * 8L)
        case _ => ()
      val values = longs(other)
      if narrow(values) then new Plain(values) else new Ranked(new LongCodes(values, held))

  private def text(column: Column): DictUtf8Column = column match
    case words: DictUtf8Column => words
    case other => throw refused(other)

  private def refused(column: Column): IllegalArgumentException =
    new IllegalArgumentException(s"join key ${column.logicalType} has no code")

  /**
   * The stored value of each row. The view is read-only. An int or date column may keep spare
   * slots past its live length. The widened array has to match the validity capacity, which is the
   * value-array length, or [[Column.check]] rejects the column.
   */
  private def longs(column: Column): Int64Column = column match
    case c: Int64Column => c
    case c: TimestampColumn => Int64Column.of(c.values, c.validity, c.length)
    case c: TimeColumn => Int64Column.of(c.values, c.validity, c.length)
    case c: DecimalColumn => Int64Column.of(c.values, c.validity, c.length)
    case c: Int32Column =>
      Int64Column.of(widened(c.values, c.values.length), c.validity, c.length)
    case c: DateColumn =>
      Int64Column.of(widened(c.values, c.values.length), c.validity, c.length)
    case other => throw refused(other)

  private def widened(values: Array[Int], rows: Int): Array[Long] =
    val out = new Array[Long](rows)
    var row = 0
    while row < rows do
      out(row) = values(row).toLong
      row += 1
    out

  /** Whether every present value fits 32 bits. */
  private def narrow(column: Int64Column): Boolean =
    val values = column.values
    val words = column.validity.words
    var wide = 0L
    var row = 0
    while row < column.length do
      val value = values(row)
      if Validity.isSet(words, row) then wide |= value ^ value.toInt
      row += 1
    wide == 0L

  /** Two numbers of each row in one long. A null, or a value past 32 bits, makes it null. */
  private def packed(left: Int64Column, right: Int64Column): Int64Column =
    val rows = left.length
    val (first, second) = (left.values, right.values)
    val (firstBits, secondBits) = (left.validity.words, right.validity.words)
    val out = new Array[Long](rows)
    val words = Validity.allocate(rows)
    var row = 0
    while row < rows do
      val (a, b) = (first(row), second(row))
      if a == a.toInt && b == b.toInt && Validity.isSet(firstBits, row) &&
        Validity.isSet(secondBits, row)
      then
        out(row) = (a << 32) | (b & 0xffffffffL)
        Validity.setBit(words, row)
      row += 1
    Int64Column.of(out, Validity.fromWords(words, rows), rows)

  /** The build values of a long column, numbered in the order they first appear. */
  private final class LongCodes(column: Int64Column, held: Reservation):
    private val mask = ColumnHash.tableSize(column.length) - 1
    held.add((mask + 1L) * 12L + column.length * 8L)
    private val keys = new Array[Long](mask + 1)
    // The number of the key plus one, zero for an empty slot.
    private val numbers = new Array[Int](mask + 1)

    val built: Int64Column = numbered()

    private def numbered(): Int64Column =
      val rows = column.length
      val values = column.values
      val words = column.validity.words
      val out = new Array[Long](rows)
      var size = 0
      var row = 0
      while row < rows do
        if Validity.isSet(words, row) then
          val slot = slotOf(values(row))
          if numbers(slot) == 0 then
            size += 1
            keys(slot) = values(row)
            numbers(slot) = size
          out(row) = numbers(slot) - 1L
        row += 1
      Int64Column.of(out, column.validity, rows)

    /** The slot that holds `value`, or the empty one where it belongs. */
    private def slotOf(value: Long): Int =
      var slot = ColumnHash.mix(ColumnHash.mixLong(value)) & mask
      while numbers(slot) != 0 && keys(slot) != value do slot = (slot + 1) & mask
      slot

    def of(probe: Int64Column): Int64Column =
      val rows = probe.length
      val values = probe.values
      val present = probe.validity.words
      val out = new Array[Long](rows)
      val words = Validity.allocate(rows)
      var row = 0
      while row < rows do
        if Validity.isSet(present, row) then
          val number = numbers(slotOf(values(row)))
          if number != 0 then
            out(row) = number - 1L
            Validity.setBit(words, row)
        row += 1
      Int64Column.of(out, Validity.fromWords(words, rows), rows)

  /** The build texts, each named by the code of its first equal entry in their dictionary. */
  private final class TextCodes(source: DictUtf8Column, held: Reservation):
    private val column = source.fitted(source.length)
    private val texts = column.texts
    private val hashes = column.hashes
    private val mask = ColumnHash.tableSize(texts.length) - 1
    held.add((mask + 1L) * 4L + texts.length * 4L + column.length * 8L)
    // The code of an entry plus one, zero for an empty slot.
    private val slots = new Array[Int](mask + 1)

    val built: Int64Column = coded()

    private def coded(): Int64Column =
      val rows = column.length
      val codes = column.codes
      val words = column.validity.words
      val out = new Array[Long](rows)
      // The code that stands for each entry plus one, zero until a row uses the entry.
      val known = new Array[Int](texts.length)
      var row = 0
      while row < rows do
        if Validity.isSet(words, row) then
          val code = codes(row)
          if known(code) == 0 then
            val slot = slotOf(hashes(code), texts, code)
            if slots(slot) == 0 then slots(slot) = code + 1
            known(code) = slots(slot)
          out(row) = known(code) - 1L
        row += 1
      Int64Column.of(out, column.validity, rows)

    /** The slot of the text that entry `code` of `other` is, or the empty one where it belongs. */
    private def slotOf(hash: Int, other: Texts, code: Int): Int =
      var slot = ColumnHash.mix(hash) & mask
      while slots(slot) != 0 && !holds(slots(slot) - 1, hash, other, code) do
        slot = (slot + 1) & mask
      slot

    private def holds(entry: Int, hash: Int, other: Texts, code: Int): Boolean =
      hashes(entry) == hash && texts.same(entry, other, code)

    def of(probe: DictUtf8Column): Int64Column =
      val rows = probe.length
      val present = probe.validity.words
      val codes = probe.codes
      val other = probe.texts
      val found = probe.hashesFor(rows)
      // One look for each entry when the rows are at least as many, else one for each run of rows.
      val memo = if other.length <= rows then new Array[Int](other.length) else Array.emptyIntArray
      val out = new Array[Long](rows)
      val words = Validity.allocate(rows)
      var last = -1
      var number = 0
      var row = 0
      while row < rows do
        if Validity.isSet(present, row) then
          val code = codes(row)
          if code != last then
            last = code
            number = if memo.length > 0 then memo(code) else 0
            if number == 0 then
              val hash = DictUtf8Column.hashAt(found, other, code)
              val slot = slotOf(hash, other, code)
              number = if slots(slot) == 0 then -1 else slots(slot)
              if memo.length > 0 then memo(code) = number
          if number > 0 then
            out(row) = number - 1L
            Validity.setBit(words, row)
        row += 1
      Int64Column.of(out, Validity.fromWords(words, rows), rows)
