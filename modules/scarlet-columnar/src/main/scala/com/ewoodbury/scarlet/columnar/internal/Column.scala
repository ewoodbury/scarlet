package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.core.internal.Check.require

/**
 * One primitive column. The value array and the validity bitmap share one capacity. `length` is
 * the live row count and may be shorter. Slots at `length` and beyond are undefined.
 *
 * A null slot stores `0` and must not be read as a value. A boolean slot is `0` or `1`. A
 * dictionary string stores an int code, and code `0` is also what a null slot stores, so a reader
 * checks the validity bit before indexing the dictionary. `of` does not scan those conventions:
 * the encoders write them, and a kernel that calls `of` must too.
 *
 * The column keeps the arrays it is given. Callers do not mutate them after publication. Kernels
 * allocate a fresh column for their output.
 */
private[scarlet] sealed trait Column:
  def logicalType: LogicalType
  def validity: Validity
  def length: Int

  def isValid(row: Int): Boolean =
    require(row >= 0 && row < length, s"row $row outside column length $length")
    Validity.isSet(validity.words, row)

private[scarlet] object Column:

  private[columnar] def check(length: Int, valueCapacity: Int, validity: Validity): Unit =
    require(length >= 0, s"length must be >= 0, got $length")
    require(
      valueCapacity >= length,
      s"value capacity $valueCapacity is shorter than length $length",
    )
    require(
      validity.capacity == valueCapacity,
      s"validity capacity ${validity.capacity} does not match value capacity $valueCapacity",
    )

/**
 * An `Int32` column. `absence` is an outer-join mark: this side has no partner. `None` means no
 * row is absent. A set absence bit is not a null value. The validity bit still says whether an int
 * is stored.
 */
private[scarlet] final class Int32Column private (
    val values: Array[Int],
    val validity: Validity,
    val length: Int,
    private[columnar] val absence: Option[Validity],
) extends Column:
  def logicalType: LogicalType = LogicalType.Int32

  /** True when row `row` has no join partner. Bounds match [[isValid]]. */
  def isAbsent(row: Int): Boolean =
    require(row >= 0 && row < length, s"row $row outside column length $length")
    absence.exists(_.isValid(row))

  /** True when any row has no join partner. An empty bitmap is not stored. */
  private[scarlet] def anyAbsent: Boolean = absence.isDefined

private[scarlet] object Int32Column:

  def apply(values: Seq[Int]): Int32Column =
    val buffer = values.toArray
    of(buffer, Validity.allValid(buffer.length), buffer.length)

  def fromNullable(values: Seq[Option[Int]]): Int32Column =
    val buffer = new Array[Int](values.size)
    val present = new Array[Boolean](values.size)
    values.iterator.zipWithIndex.foreach { (cell, row) =>
      cell.foreach { value =>
        buffer(row) = value
        present(row) = true
      }
    }
    of(buffer, Validity.packed(present), present.length)

  /** Retains `values`. Capacity may exceed `length`. No row is absent. */
  def of(values: Array[Int], validity: Validity, length: Int): Int32Column =
    of(values, validity, None, length)

  /**
   * Retains `values`. `absence` follows the same capacity rule as `validity`. When no bit in
   * `0 until length` is set, the column stores no bitmap, so a fully matched column stays on the
   * path that has no absence word.
   */
  private[columnar] def withAbsence(
      values: Array[Int],
      validity: Validity,
      absence: Validity,
      length: Int,
  ): Int32Column =
    Column.check(length, values.length, validity)
    require(
      absence.capacity == values.length,
      s"absence capacity ${absence.capacity} does not match value capacity ${values.length}",
    )
    val stored = if (Validity.anySet(absence.words, length)) then Some(absence) else None
    of(values, validity, stored, length)

  private def of(
      values: Array[Int],
      validity: Validity,
      absence: Option[Validity],
      length: Int,
  ): Int32Column =
    Column.check(length, values.length, validity)
    new Int32Column(values, validity, length, absence)

/**
 * An `Int64` column. `absence` is an outer-join mark: this side has no partner. `None` means no
 * row is absent. A set absence bit is not a null value. The validity bit still says whether a long
 * is stored.
 */
private[scarlet] final class Int64Column private (
    val values: Array[Long],
    val validity: Validity,
    val length: Int,
    private[columnar] val absence: Option[Validity],
) extends Column:
  def logicalType: LogicalType = LogicalType.Int64

  /** True when row `row` has no join partner. Bounds match [[Column.isValid]]. */
  def isAbsent(row: Int): Boolean =
    require(row >= 0 && row < length, s"row $row outside column length $length")
    absence.exists(_.isValid(row))

  /** True when any row has no join partner. An empty bitmap is not stored. */
  private[scarlet] def anyAbsent: Boolean = absence.isDefined

private[scarlet] object Int64Column:

  def apply(values: Seq[Long]): Int64Column =
    val buffer = values.toArray
    of(buffer, Validity.allValid(buffer.length), buffer.length)

  def fromNullable(values: Seq[Option[Long]]): Int64Column =
    val buffer = new Array[Long](values.size)
    val present = new Array[Boolean](values.size)
    values.iterator.zipWithIndex.foreach { (cell, row) =>
      cell.foreach { value =>
        buffer(row) = value
        present(row) = true
      }
    }
    of(buffer, Validity.packed(present), present.length)

  /** Retains `values`. Capacity may exceed `length`. No row is absent. */
  def of(values: Array[Long], validity: Validity, length: Int): Int64Column =
    of(values, validity, None, length)

  /**
   * Retains `values`. `absence` follows the same capacity rule as `validity`. When no bit in
   * `0 until length` is set, the column stores no bitmap, so a fully matched column stays on the
   * path that has no absence word.
   */
  private[columnar] def withAbsence(
      values: Array[Long],
      validity: Validity,
      absence: Validity,
      length: Int,
  ): Int64Column =
    Column.check(length, values.length, validity)
    require(
      absence.capacity == values.length,
      s"absence capacity ${absence.capacity} does not match value capacity ${values.length}",
    )
    val stored = if (Validity.anySet(absence.words, length)) then Some(absence) else None
    of(values, validity, stored, length)

  private def of(
      values: Array[Long],
      validity: Validity,
      absence: Option[Validity],
      length: Int,
  ): Int64Column =
    Column.check(length, values.length, validity)
    new Int64Column(values, validity, length, absence)

private[scarlet] final class Float64Column private (
    val values: Array[Double],
    val validity: Validity,
    val length: Int,
) extends Column:
  def logicalType: LogicalType = LogicalType.Float64

private[scarlet] object Float64Column:

  def apply(values: Seq[Double]): Float64Column =
    val buffer = values.toArray
    of(buffer, Validity.allValid(buffer.length), buffer.length)

  def fromNullable(values: Seq[Option[Double]]): Float64Column =
    val buffer = new Array[Double](values.size)
    val present = new Array[Boolean](values.size)
    values.iterator.zipWithIndex.foreach { (cell, row) =>
      cell.foreach { value =>
        buffer(row) = value
        present(row) = true
      }
    }
    of(buffer, Validity.packed(present), present.length)

  def of(values: Array[Double], validity: Validity, length: Int): Float64Column =
    Column.check(length, values.length, validity)
    new Float64Column(values, validity, length)

/** One `Float32` column. A null slot stores `0.0f` and is not a value. */
private[scarlet] final class Float32Column private (
    val values: Array[Float],
    val validity: Validity,
    val length: Int,
) extends Column:
  def logicalType: LogicalType = LogicalType.Float32

private[scarlet] object Float32Column:

  def fromNullable(values: Seq[Option[Float]]): Float32Column =
    val buffer = new Array[Float](values.size)
    val present = new Array[Boolean](values.size)
    values.iterator.zipWithIndex.foreach { (cell, row) =>
      cell.foreach { value =>
        buffer(row) = value
        present(row) = true
      }
    }
    of(buffer, Validity.packed(present), present.length)

  def of(values: Array[Float], validity: Validity, length: Int): Float32Column =
    Column.check(length, values.length, validity)
    new Float32Column(values, validity, length)

/**
 * Boolean values are bytes, `0` or `1`, not a bitset. A later filter kernel can scan them without
 * unpacking. Nulls still use [[Validity]].
 */
private[scarlet] final class BoolColumn private (
    val values: Array[Byte],
    val validity: Validity,
    val length: Int,
) extends Column:
  def logicalType: LogicalType = LogicalType.Bool

private[scarlet] object BoolColumn:

  def apply(values: Seq[Boolean]): BoolColumn =
    val buffer = new Array[Byte](values.length)
    values.iterator.zipWithIndex.foreach { (value, row) =>
      buffer(row) = if (value) 1.toByte else 0.toByte
    }
    of(buffer, Validity.allValid(buffer.length), buffer.length)

  def fromNullable(values: Seq[Option[Boolean]]): BoolColumn =
    val buffer = new Array[Byte](values.size)
    val present = new Array[Boolean](values.size)
    values.iterator.zipWithIndex.foreach { (cell, row) =>
      cell.foreach { value =>
        buffer(row) = if (value) 1.toByte else 0.toByte
        present(row) = true
      }
    }
    of(buffer, Validity.packed(present), present.length)

  def of(values: Array[Byte], validity: Validity, length: Int): BoolColumn =
    Column.check(length, values.length, validity)
    new BoolColumn(values, validity, length)

/**
 * Dictionary-coded strings. `texts` holds the distinct strings in first-seen order, and `codes`
 * indexes it. A scan leaves them as UTF-8 bytes, so read one entry with `texts(code)`, or its hash
 * or length without the string. `dictionary` makes every one of them a string.
 *
 * Filter, slice, and the hash exchange keep this dictionary. Concat keeps the head dictionary when
 * every piece contains the same strings in the same order, and otherwise remaps each present code
 * into a new dictionary.
 */
private[scarlet] final class DictUtf8Column private (
    val texts: Texts,
    val codes: Array[Int],
    val validity: Validity,
    val length: Int,
    private[columnar] val hashStore: DictHashes,
) extends Column:
  def logicalType: LogicalType = LogicalType.Utf8Dict

  /** Every entry as a string. The same array each time. */
  def dictionary: Array[String] = texts.all

  /** Codes over this dictionary. The entries stay bytes until a reader asks for one. */
  private[scarlet] def view(codes: Array[Int]): Utf8Codes =
    new Utf8Codes(codes, texts, hashStore)

  /** `String.hashCode` of each dictionary entry. Made once for all columns that share it. */
  private[columnar] def hashes: Array[Int] = hashStore.values

  /** [[hashes]], or null when the few strings `rows` rows use are cheaper to read. */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private[columnar] def hashesFor(rows: Int): Array[Int] =
    if hashStore.known || texts.length <= rows then hashStore.values else null

  /** Other rows of the same dictionary. */
  private[columnar] def withCodes(
      codes: Array[Int],
      validity: Validity,
      length: Int,
  ): DictUtf8Column =
    Column.check(length, codes.length, validity)
    new DictUtf8Column(texts, codes, validity, length, hashStore)

  /** Returns the dictionary code for `value`, or `-1` when this batch does not contain it. */
  private[columnar] def codeOf(value: String): Int = hashStore.codeOf(value)

  /**
   * The same rows over a dictionary no longer than `count`. Work done once per entry then costs no
   * more than work done once per row, however many entries these rows leave unused.
   */
  private[columnar] def fitted(count: Int): DictUtf8Column =
    if texts.length <= math.max(count, 1) then this
    else
      val present = Array.tabulate(length)(validity.isValid)
      val live = if codes.length == length then codes else Arrays.copyOf(codes, length)
      DictCode.recode(new Utf8Codes(live, texts, hashStore), present, length, false)

private[scarlet] object DictUtf8Column:

  def apply(values: Seq[String]): DictUtf8Column = fromIterable(values)

  def fromNullable(values: Seq[Option[String]]): DictUtf8Column =
    encode(values.size, values.iterator.map(BatchCodec.stringElement))

  /**
   * One fill. `size` then the iterator, so a `Seq` is not copied twice. Null elements are empty
   * slots.
   */
  def fromIterable(values: Iterable[String]): DictUtf8Column =
    encode(values.size, values.iterator)

  /**
   * Dictionary-codes an owned array. Every element is present, including `""`. First-seen order
   * uses the same [[Words]] table as [[fromIterable]]. There is no presence array and no
   * [[Validity.pack]]. The column does not retain `values`. Nullable input stays on
   * [[fromIterable]] and [[fromNullable]].
   */
  def allValid(values: Array[String]): DictUtf8Column =
    val codes = new Array[Int](values.length)
    val words = Words.empty
    fillPresent(values, words, codes)
    words.column(codes, Validity.allValid(values.length), values.length)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def fillPresent(values: Array[String], words: Words, codes: Array[Int]): Unit =
    val count = values.length
    var row = 0
    while (row < count) {
      codes(row) = words.intern(values(row))
      row += 1
    }

  private def encode(count: Int, cells: Iterator[String]): DictUtf8Column =
    val codes = new Array[Int](count)
    val present = new Array[Boolean](count)
    val words = Words.empty
    fill(count, cells, words, codes, present)
    publish(words, codes, present)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def fill(
      count: Int,
      cells: Iterator[String],
      words: Words,
      codes: Array[Int],
      present: Array[Boolean],
  ): Unit =
    var row = 0
    while (row < count) {
      val text = cells.next()
      if (!BatchCodec.isAbsent(text)) then
        present(row) = true
        codes(row) = words.intern(text)
      row += 1
    }

  /** Retains `dictionary` and `codes`. Capacity may exceed `length`. */
  def of(
      dictionary: Array[String],
      codes: Array[Int],
      validity: Validity,
      length: Int,
  ): DictUtf8Column =
    hashed(dictionary, new DictHashes(dictionary), codes, validity, length)

  def of(texts: Texts, codes: Array[Int], validity: Validity, length: Int): DictUtf8Column =
    hashed(texts, new DictHashes(texts), codes, validity, length)

  private[columnar] def hashed(
      dictionary: Array[String],
      hashes: DictHashes,
      codes: Array[Int],
      validity: Validity,
      length: Int,
  ): DictUtf8Column = hashed(Texts.of(dictionary), hashes, codes, validity, length)

  private[columnar] def hashed(
      texts: Texts,
      hashes: DictHashes,
      codes: Array[Int],
      validity: Validity,
      length: Int,
  ): DictUtf8Column =
    Column.check(length, codes.length, validity)
    new DictUtf8Column(texts, codes, validity, length, hashes)

  /** The hash of entry `code`. `hashes` is what [[DictUtf8Column.hashesFor]] gave. */
  private[columnar] inline def hashAt(
      hashes: Array[Int],
      dictionary: Array[String],
      code: Int,
  ): Int = if hashes ne null then hashes(code) else StringHash.hash(dictionary(code))

  private[columnar] inline def hashAt(hashes: Array[Int], texts: Texts, code: Int): Int =
    if hashes ne null then hashes(code) else texts.hash(code)

  private def publish(words: Words, codes: Array[Int], present: Array[Boolean]): DictUtf8Column =
    words.column(codes, Validity.packed(present), present.length)

  private[columnar] type Words = com.ewoodbury.scarlet.columnar.internal.Words
  private[columnar] val Words: com.ewoodbury.scarlet.columnar.internal.Words.type =
    com.ewoodbury.scarlet.columnar.internal.Words

/**
 * A decimal column stored as a scaled long.
 *
 * Precision is 1 through 18 and scale is 0 through that precision. `values` holds the unscaled
 * integer, multiplied by `10^scale`. A present value that does not fit the precision is refused.
 * There is no absence bitmap: a decimal is not an outer-join key.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[scarlet] final class DecimalColumn private (
    val precision: Int,
    val scale: Int,
    unscaled: Array[Long],
    upper: Array[Long],
    val validity: Validity,
    val length: Int,
) extends Column:
  def logicalType: LogicalType = LogicalType.Decimal(precision, scale)

  /** True when some value has more than 18 digits. Only a result has one. */
  def isWide: Boolean = upper ne null

  /**
   * The unscaled values, of at most 18 digits each. A wide column refuses, so code that does not
   * know of the high halves cannot read a part of a value.
   */
  def values: Array[Long] =
    if upper ne null then DecimalColumn.refuseWide()
    unscaled

  /**
   * The low halves of the unscaled values. A column that is not wide has the whole values here.
   */
  def lows: Array[Long] = unscaled

  /** The high halves of a wide column. */
  def highs: Array[Long] =
    if upper eq null then throw new IllegalStateException("a decimal column of one long")
    upper

  def highAt(row: Int): Long = if upper eq null then unscaled(row) >> 63 else upper(row)

  def bigAt(row: Int): java.math.BigInteger =
    if upper eq null then java.math.BigInteger.valueOf(unscaled(row))
    else Decimal38.big(upper(row), unscaled(row))

  /** Zero until asked for. Threads that race store the same number. */
  @volatile private var largest = 0L

  /** At least the magnitude of every value, or negative when that needs 64 bits. */
  private[columnar] def magnitude: Long =
    if largest == 0L then largest = DecimalGroup.magnitude(values, length)
    largest

  /** This column, whose maker knows that no value has a magnitude above `bound`. */
  private[columnar] def bounded(bound: Long): DecimalColumn =
    if bound > 0L then largest = bound
    this

@SuppressWarnings(Array("org.wartremover.warts.Null"))
private[scarlet] object DecimalColumn:

  private def refuseWide(): Nothing =
    throw new IllegalArgumentException(
      "a decimal of more than 18 digits is not supported in this operation",
    )

  /** Retains arrays that [[Decimal128.column]] has checked. */
  private[columnar] def wide(
      precision: Int,
      scale: Int,
      highs: Array[Long],
      lows: Array[Long],
      validity: Validity,
      length: Int,
  ): DecimalColumn =
    DecimalRules.check(precision, scale)
    Column.check(length, lows.length, validity)
    Column.check(length, highs.length, validity)
    new DecimalColumn(precision, scale, lows, highs, validity, length)

  /**
   * Retains `values`. A present slot that needs a 19th digit, or more than `precision`, refuses.
   */
  def of(
      precision: Int,
      scale: Int,
      values: Array[Long],
      validity: Validity,
      length: Int,
  ): DecimalColumn =
    DecimalRules.check(precision, scale)
    Column.check(length, values.length, validity)
    requireFits(precision, values, validity, length)
    new DecimalColumn(precision, scale, values, null, validity, length)

  /**
   * Retains `values` when every present value already fits `precision`. Internal callers that
   * copied a checked decimal column or validated each value use this to avoid a second full scan.
   */
  private[columnar] def trusted(
      precision: Int,
      scale: Int,
      values: Array[Long],
      validity: Validity,
      length: Int,
  ): DecimalColumn =
    DecimalRules.check(precision, scale)
    Column.check(length, values.length, validity)
    new DecimalColumn(precision, scale, values, null, validity, length)

  /** One contiguous range. `start` is a row of `column` and `length` is the copied live count. */
  def slice(column: DecimalColumn, start: Int, length: Int): DecimalColumn =
    if column.isWide then Decimal128.slice(column, start, length)
    else
      val values = new Array[Long](length)
      System.arraycopy(column.values, start, values, 0, length)
      of(
        column.precision,
        column.scale,
        values,
        Validity.pack(length, row => column.validity.isValid(start + row)),
        length,
      )

  /**
   * Rows `index(0 until count)` in that order. `capacity` is the value-array length and must be at
   * least `count`. A null source row stays null. The gathered values come from a checked decimal
   * column, so they already fit the precision.
   */
  def gather(
      column: DecimalColumn,
      index: Array[Int],
      count: Int,
      capacity: Int,
  ): DecimalColumn =
    if column.isWide then Decimal128.gather(column, index, count, capacity)
    else gatherValues(column, index, count, capacity)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def gatherValues(
      column: DecimalColumn,
      index: Array[Int],
      count: Int,
      capacity: Int,
  ): DecimalColumn =
    val values = new Array[Long](capacity)
    val sourceValues = column.values
    val whole = Validity.livePresent(column.validity, column.length)
    if whole then
      var slot = 0
      while (slot < count) do
        values(slot) = sourceValues(index(slot))
        slot += 1
      val validity = Validity.prefixValid(capacity, count)
      Column.check(count, values.length, validity)
      new DecimalColumn(column.precision, column.scale, values, null, validity, count)
    else
      val words = Validity.allocate(capacity)
      val source = column.validity.words
      var slot = 0
      var word = 0L
      var wordAt = 0
      while (slot < count) do
        val row = index(slot)
        if Validity.isSet(source, row) then
          values(slot) = sourceValues(row)
          word |= 1L << (slot & 63)
        if (slot & 63) == 63 then
          words(wordAt) = word
          word = 0L
          wordAt += 1
        slot += 1
      if (count & 63) != 0 then words(wordAt) = word
      val validity = Validity.fromWords(words, capacity)
      Column.check(count, values.length, validity)
      new DecimalColumn(column.precision, column.scale, values, null, validity, count)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def requireFits(
      precision: Int,
      values: Array[Long],
      validity: Validity,
      length: Int,
  ): Unit =
    var row = 0
    while (row < length) {
      if (validity.isValid(row) && !DecimalRules.fits(values(row), precision)) then
        throw new IllegalArgumentException(s"decimal value does not fit precision $precision")
      row += 1
    }

/**
 * Days since 1970-01-01, stored as `Int32`. A null slot stores `0` and is not a value. There is no
 * absence bitmap: a date is not an outer-join mark.
 */
private[scarlet] final class DateColumn private (
    val values: Array[Int],
    val validity: Validity,
    val length: Int,
) extends Column:
  def logicalType: LogicalType = LogicalType.Date

private[scarlet] object DateColumn:

  def of(values: Array[Int], validity: Validity, length: Int): DateColumn =
    Column.check(length, values.length, validity)
    new DateColumn(values, validity, length)

/**
 * Microseconds since 1970-01-01T00:00:00, with no zone, stored as `Int64`. A null slot stores `0`
 * and is not a value. There is no absence bitmap.
 */
private[scarlet] final class TimestampColumn private (
    val values: Array[Long],
    val validity: Validity,
    val length: Int,
) extends Column:
  def logicalType: LogicalType = LogicalType.Timestamp

private[scarlet] object TimestampColumn:

  def of(values: Array[Long], validity: Validity, length: Int): TimestampColumn =
    Column.check(length, values.length, validity)
    new TimestampColumn(values, validity, length)

/**
 * Microseconds since midnight, 00:00:00 through 23:59:59.999999, stored as `Int64`. A null slot
 * stores `0` and is not a value. A present value outside that range is refused. There is no
 * absence bitmap.
 */
private[scarlet] final class TimeColumn private (
    val values: Array[Long],
    val validity: Validity,
    val length: Int,
) extends Column:
  def logicalType: LogicalType = LogicalType.Time

private[scarlet] object TimeColumn:

  // Validation walks the caller array by index; a while loop avoids an iterator allocation.
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def of(values: Array[Long], validity: Validity, length: Int): TimeColumn =
    Column.check(length, values.length, validity)
    var row = 0
    while (row < length) {
      if (validity.isValid(row)) then DateRule.requireTime(values(row))
      row += 1
    }
    new TimeColumn(values, validity, length)

/**
 * One run of bytes per row in an offsets and bytes layout: row `row` spans `bytes` from
 * `offsets(row)` up to `offsets(row + 1)`. `offsets` has `length + 1` entries and never decreases.
 * A null slot is not a value; its two offsets are equal. There is no absence bitmap.
 */
private[scarlet] final class BinaryColumn private (
    val offsets: Array[Int],
    val bytes: Array[Byte],
    val validity: Validity,
    val length: Int,
) extends Column:
  def logicalType: LogicalType = LogicalType.Binary

  /** A fresh copy of the bytes of row `row`. Bounds match [[isValid]]. */
  def value(row: Int): Array[Byte] =
    require(row >= 0 && row < length, s"row $row outside column length $length")
    Arrays.copyOfRange(bytes, offsets(row), offsets(row + 1))

private[scarlet] object BinaryColumn:

  /**
   * Retains `offsets` and `bytes`. The offsets must never decrease and the last must fit `bytes`.
   */
  def of(offsets: Array[Int], bytes: Array[Byte], validity: Validity, length: Int): BinaryColumn =
    require(length >= 0, s"length must be >= 0, got $length")
    require(
      offsets.length == length + 1,
      s"offsets capacity ${offsets.length} must be length + 1",
    )
    require(
      validity.capacity >= length,
      s"validity capacity ${validity.capacity} is shorter than length $length",
    )
    require(
      bytes.length >= offsets(length),
      s"bytes length ${bytes.length} is shorter than the last offset ${offsets(length)}",
    )
    new BinaryColumn(offsets, bytes, validity, length)

  /** One contiguous range. `start` is a row of `column` and `length` is the copied live count. */
  // The slice walks offsets by index; a while loop avoids an iterator allocation.
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def slice(column: BinaryColumn, start: Int, length: Int): BinaryColumn =
    val base = column.offsets(start)
    val offsets = new Array[Int](length + 1)
    var row = 0
    while (row <= length) {
      offsets(row) = column.offsets(start + row) - base
      row += 1
    }
    val bytes = Arrays.copyOfRange(column.bytes, base, column.offsets(start + length))
    of(
      offsets,
      bytes,
      Validity.pack(length, index => column.validity.isValid(start + index)),
      length,
    )

  /**
   * Rows `index(0 until count)` in that order. A null source row stays null. `capacity` is at
   * least `count` and sizes the presence flags.
   */
  // The gather walks the index twice by slot; while loops avoid iterator allocations.
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def gather(column: BinaryColumn, index: Array[Int], count: Int, capacity: Int): BinaryColumn =
    val offsets = new Array[Int](count + 1)
    val present = new Array[Boolean](capacity)
    var slot = 0
    var total = 0
    while (slot < count) {
      val row = index(slot)
      if (column.isValid(row)) then
        present(slot) = true
        total += column.offsets(row + 1) - column.offsets(row)
      slot += 1
      offsets(slot) = total
    }
    val bytes = new Array[Byte](total)
    var write = 0
    slot = 0
    while (slot < count) {
      if (present(slot)) then
        val row = index(slot)
        val size = offsets(slot + 1) - offsets(slot)
        System.arraycopy(column.bytes, column.offsets(row), bytes, write, size)
        write += size
      slot += 1
    }
    of(offsets, bytes, Validity.pack(capacity, row => present(row)), count)

/**
 * The two longs of a UUID per row: the most significant bits and the least significant bits. A
 * null slot stores `0` and is not a value. There is no absence bitmap.
 */
private[scarlet] final class UuidColumn private (
    val msbs: Array[Long],
    val lssbs: Array[Long],
    val validity: Validity,
    val length: Int,
) extends Column:
  def logicalType: LogicalType = LogicalType.Uuid

private[scarlet] object UuidColumn:

  /** Retains `msbs` and `lssbs`; both must have the same capacity. */
  def of(msbs: Array[Long], lssbs: Array[Long], validity: Validity, length: Int): UuidColumn =
    Column.check(length, msbs.length, validity)
    require(
      msbs.length == lssbs.length,
      s"lsb capacity ${lssbs.length} does not match msb capacity ${msbs.length}",
    )
    new UuidColumn(msbs, lssbs, validity, length)

  /** One contiguous range. `start` is a row of `column` and `length` is the copied live count. */
  def slice(column: UuidColumn, start: Int, length: Int): UuidColumn =
    val msbs = new Array[Long](length)
    val lssbs = new Array[Long](length)
    System.arraycopy(column.msbs, start, msbs, 0, length)
    System.arraycopy(column.lssbs, start, lssbs, 0, length)
    of(
      msbs,
      lssbs,
      Validity.pack(length, index => column.validity.isValid(start + index)),
      length,
    )

  /**
   * Rows `index(0 until count)` in that order. A null source row stays null. `capacity` is at
   * least `count` and sizes the value arrays.
   */
  // The gather walks the index by slot; a while loop avoids an iterator allocation.
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def gather(column: UuidColumn, index: Array[Int], count: Int, capacity: Int): UuidColumn =
    val msbs = new Array[Long](capacity)
    val lssbs = new Array[Long](capacity)
    val present = new Array[Boolean](capacity)
    var slot = 0
    while (slot < count) {
      val row = index(slot)
      if (column.isValid(row)) then
        present(slot) = true
        msbs(slot) = column.msbs(row)
        lssbs(slot) = column.lssbs(row)
      slot += 1
    }
    of(msbs, lssbs, Validity.pack(capacity, row => present(row)), count)

/**
 * A struct, list or map column. `children` has one column for each field of a struct, the elements
 * of a list, or the keys and the values of a map.
 *
 * A struct has no `offsets`, and its children have a slot for each row. In a list or map, row `r`
 * has the slots from `offsets(r)` until `offsets(r + 1)` of the children. A null row has none. So
 * a null list, an empty list and a list of one null stay different.
 */
private[scarlet] final class NestedColumn private (
    val kind: ColumnKind.Nested,
    val offsets: Array[Int],
    val children: Vector[Column],
    val validity: Validity,
    val length: Int,
) extends Column:
  def logicalType: LogicalType = LogicalType.Nested(kind)

@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object NestedColumn:

  def struct(
      kind: ColumnKind.Struct,
      children: Vector[Column],
      validity: Validity,
      length: Int,
  ): NestedColumn =
    require(length >= 0 && validity.capacity >= length, s"$length rows outside the validity")
    require(
      children.sizeCompare(kind.fields) == 0 && children.forall(_.length >= length),
      s"the children do not fit ${kind.label} of $length rows",
    )
    new NestedColumn(kind, Array.emptyIntArray, children, validity, length)

  /** A list has one child and a map has two. */
  def repeated(
      kind: ColumnKind.List | ColumnKind.Map,
      offsets: Array[Int],
      children: Vector[Column],
      validity: Validity,
      length: Int,
  ): NestedColumn =
    require(length >= 0 && validity.capacity >= length, s"$length rows outside the validity")
    require(offsets.length > length, s"${offsets.length} offsets for $length rows")
    val width = kind match
      case _: ColumnKind.List => 1
      case _: ColumnKind.Map => 2
    require(
      children.sizeIs == width && children.forall(_.length >= offsets(length)),
      s"the children do not fit ${kind.label} of ${offsets(length)} elements",
    )
    new NestedColumn(kind, offsets, children, validity, length)

  /** `length` null rows. A struct child is as long as the struct, and `bits` has no set bit. */
  def absent(kind: ColumnKind.Nested, bits: Validity, length: Int): NestedColumn =
    def none(child: ColumnKind, rows: Int): Column =
      new AbsentColumns(rows).ofKind(child, rows)
    kind match
      case struct: ColumnKind.Struct =>
        val children = struct.fields.map(field => none(field.kind, length))
        NestedColumn.struct(struct, children, bits, length)
      case list: ColumnKind.List =>
        repeated(list, new Array[Int](length + 1), Vector(none(list.element, 0)), bits, length)
      case map: ColumnKind.Map =>
        val children = Vector(none(map.key, 0), none(map.value, 0))
        repeated(map, new Array[Int](length + 1), children, bits, length)

  /** The rows `rowsOf(i)` of each source `i`, one source after the other, `total` rows in all. */
  def taken(
      kind: ColumnKind.Nested,
      sources: Vector[NestedColumn],
      rowsOf: Int => Array[Int],
      total: Int,
  ): NestedColumn =
    val parts = sources.zipWithIndex.map { (source, index) =>
      val rows = rowsOf(index)
      gather(source, rows, rows.length, rows.length)
    }
    concat(kind, parts, total)

  /** One contiguous range. The elements of a list or map are shared, not copied. */
  def slice(column: NestedColumn, start: Int, length: Int): NestedColumn =
    val validity = Validity.pack(length, row => column.validity.isValid(start + row))
    column.kind match
      case kind: ColumnKind.Struct =>
        struct(
          kind,
          column.children.map(ColumnBatches.childSlice(_, start, length)),
          validity,
          length,
        )
      case kind: (ColumnKind.List | ColumnKind.Map) =>
        val offsets = java.util.Arrays.copyOfRange(column.offsets, start, start + length + 1)
        repeated(kind, offsets, column.children, validity, length)

  /** Rows `index(0 until count)` in that order. The elements of a list or map are copied. */
  def gather(column: NestedColumn, index: Array[Int], count: Int, capacity: Int): NestedColumn =
    val validity =
      Validity.pack(capacity, slot => slot < count && column.isValid(index(slot)))
    column.kind match
      case kind: ColumnKind.Struct =>
        val children = column.children.map(ColumnGather.gather(_, index, count, capacity))
        struct(kind, children, validity, count)
      case kind: (ColumnKind.List | ColumnKind.Map) =>
        val from = column.offsets
        val offsets = new Array[Int](count + 1)
        var total = 0L
        var slot = 0
        while slot < count do
          total += from(index(slot) + 1) - from(index(slot))
          if total > Int.MaxValue then
            throw ScarletFailure.unsupported("the elements of one nested column exceed 2^31 - 1")
          offsets(slot + 1) = total.toInt
          slot += 1
        val elements = new Array[Int](total.toInt)
        slot = 0
        while slot < count do
          var source = from(index(slot))
          var target = offsets(slot)
          while target < offsets(slot + 1) do
            elements(target) = source
            source += 1
            target += 1
          slot += 1
        val children = column.children
          .map(ColumnGather.gather(_, elements, elements.length, elements.length))
        repeated(kind, offsets, children, validity, count)

  /** The rows of all `parts`, which have the same kind, one after the other. */
  def concat(kind: ColumnKind.Nested, parts: Vector[NestedColumn], total: Int): NestedColumn =
    val present = new Array[Boolean](total)
    var at = 0
    parts.foreach { part =>
      var row = 0
      while row < part.length do
        present(at) = part.isValid(row)
        at += 1
        row += 1
    }
    val validity = Validity.packed(present)
    kind match
      case struct: ColumnKind.Struct =>
        val children = struct.fields.indices.toVector.map { field =>
          joined(parts.map(part => (child(part, field), 0, part.length)))
        }
        NestedColumn.struct(struct, children, validity, total)
      case repeated: (ColumnKind.List | ColumnKind.Map) =>
        val offsets = new Array[Int](total + 1)
        var row = 0
        var base = 0L
        parts.foreach { part =>
          val first = part.offsets(0)
          var local = 0
          while local < part.length do
            val end = base + part.offsets(local + 1) - first
            if end > Int.MaxValue then
              throw ScarletFailure.unsupported("the elements of one nested column exceed 2^31 - 1")
            offsets(row + 1) = end.toInt
            row += 1
            local += 1
          base = offsets(row).toLong
        }
        val width = repeated match
          case _: ColumnKind.List => 1
          case _: ColumnKind.Map => 2
        val children = Vector.range(0, width).map { place =>
          joined(parts.map { part =>
            val first = part.offsets(0)
            (child(part, place), first, part.offsets(part.length) - first)
          })
        }
        NestedColumn.repeated(repeated, offsets, children, validity, total)

  private def child(column: NestedColumn, place: Int): Column =
    column.children
      .lift(place)
      .getOrElse(throw new IllegalStateException(s"${column.kind.label} has no child $place"))

  private def joined(ranges: Vector[(Column, Int, Int)]): Column =
    ColumnBatches.childConcat(
      ranges.map((column, start, length) =>
        if start == 0 && length == column.length then column
        else ColumnBatches.childSlice(column, start, length),
      ),
      ranges.foldLeft(0)((sum, range) => sum + range._3),
    )
