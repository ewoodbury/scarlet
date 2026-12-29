package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

import com.ewoodbury.scarlet.core.internal.{DateRule, DecimalRules, DictHashes, Utf8Codes}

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
    validity.isValid(row)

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
 * Dictionary-coded strings. `dictionary` holds the distinct JVM strings in first-seen order, and
 * `codes` indexes it. There is no separate UTF-8 byte buffer.
 *
 * Filter, slice, and the hash exchange keep this dictionary. Concat keeps the head dictionary when
 * every piece contains the same strings in the same order, and otherwise remaps each present code
 * into a new dictionary.
 */
private[scarlet] final class DictUtf8Column private (
    val dictionary: Array[String],
    val codes: Array[Int],
    val validity: Validity,
    val length: Int,
    private[columnar] val hashStore: DictHashes,
) extends Column:
  def logicalType: LogicalType = LogicalType.Utf8Dict

  /** `String.hashCode` of each dictionary entry. Made once for all columns that share it. */
  private[columnar] def hashes: Array[Int] = hashStore.values

  /** [[hashes]], or null when the few strings `rows` rows use are cheaper to read. */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private[columnar] def hashesFor(rows: Int): Array[Int] =
    if hashStore.known || dictionary.length <= rows then hashStore.values else null

  /** Other rows of the same dictionary. */
  private[columnar] def withCodes(
      codes: Array[Int],
      validity: Validity,
      length: Int,
  ): DictUtf8Column =
    Column.check(length, codes.length, validity)
    new DictUtf8Column(dictionary, codes, validity, length, hashStore)

  /** Returns the dictionary code for `value`, or `-1` when this batch does not contain it. */
  private[columnar] def codeOf(value: String): Int = hashStore.codeOf(value)

  /**
   * The same rows over a dictionary no longer than `count`. Work done once per entry then costs no
   * more than work done once per row, however many entries these rows leave unused.
   */
  private[columnar] def fitted(count: Int): DictUtf8Column =
    if dictionary.length <= math.max(count, 1) then this
    else
      val present = Array.tabulate(length)(validity.isValid)
      val live = if codes.length == length then codes else Arrays.copyOf(codes, length)
      DictCode.recode(new Utf8Codes(live, dictionary, hashStore), present, length, false)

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

  private[columnar] def hashed(
      dictionary: Array[String],
      hashes: DictHashes,
      codes: Array[Int],
      validity: Validity,
      length: Int,
  ): DictUtf8Column =
    Column.check(length, codes.length, validity)
    new DictUtf8Column(dictionary, codes, validity, length, hashes)

  /** The hash of entry `code`. `hashes` is what [[DictUtf8Column.hashesFor]] gave. */
  private[columnar] inline def hashAt(
      hashes: Array[Int],
      dictionary: Array[String],
      code: Int,
  ): Int = if hashes ne null then hashes(code) else StringHash.hash(dictionary(code))

  private def publish(words: Words, codes: Array[Int], present: Array[Boolean]): DictUtf8Column =
    words.column(codes, Validity.packed(present), present.length)

  /**
   * First-seen strings, interned by open addressing: `slots` holds code+1 per occupied slot (0 is
   * empty), `strings` and the cached `hashes` are append-only per code, probing is linear over a
   * power-of-two `mask`, and slots double when the load passes 0.5. Confined to construction;
   * [[toArray]] is the published dictionary, in first-seen order.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private[columnar] final class Words(initialSlots: Int, initialStrings: Int):
    private var slots = new Array[Int](initialSlots)
    private var mask = slots.length - 1
    private var size = 0
    private var strings = new Array[String](initialStrings)
    private var hashes = new Array[Int](initialStrings)
    // True after [[adopt]], until a string has to be looked up.
    private var unindexed = false

    /**
     * Takes the dictionary of `column` as the first entries of an empty table: the id of each code
     * is the code. False when the table has entries, or the dictionary may repeat a string. The
     * arrays are shared and never written, because a new entry finds them full.
     */
    def adopt(column: DictUtf8Column): Boolean =
      val store = column.hashStore
      if size > 0 || !store.knownDistinct || column.dictionary.length == 0 then false
      else
        strings = column.dictionary
        hashes = store.values
        size = strings.length
        unindexed = true
        true

    private def index(): Unit =
      unindexed = false
      val room = Integer.highestOneBit(math.max(size, 8)) * 4
      mask = room - 1
      slots = new Array[Int](room)
      place()

    /** The `hashCode` of the string `code` stands for. */
    def hashOf(code: Int): Int = hashes(code)

    def intern(text: String): Int = intern(text, text.hashCode())

    /** [[intern]] of a string whose `hashCode` is already at hand. */
    def intern(text: String, hash: Int): Int =
      if unindexed then index()
      var slot = mix(hash) & mask
      var code = slots(slot) - 1
      while (
        code >= 0 &&
        (hashes(code) != hash || ((strings(code) ne text) && strings(code) != text))
      )
        slot = (slot + 1) & mask
        code = slots(slot) - 1
      if (code >= 0) then code
      else
        if (size == strings.length) then
          strings = java.util.Arrays.copyOf(strings, strings.length * 2)
          hashes = java.util.Arrays.copyOf(hashes, hashes.length * 2)
        strings(size) = text
        hashes(size) = hash
        size += 1
        slots(slot) = size
        if (size * 2 > slots.length) then growSlots()
        size - 1

    /** Mixes the full [[String.hashCode]] so every character feeds the probe start. */
    private def mix(hash: Int): Int =
      val mixed = hash * 0x9e3779b1
      mixed ^ (mixed >>> 16)

    private def growSlots(): Unit =
      val grown = new Array[Int](slots.length * 2)
      mask = grown.length - 1
      slots = grown
      place()

    private def place(): Unit =
      var code = 0
      while (code < size)
        var slot = mix(hashes(code)) & mask
        while (slots(slot) != 0) slot = (slot + 1) & mask
        slots(slot) = code + 1
        code += 1

    def toArray: Array[String] = java.util.Arrays.copyOf(strings, size)

    def count: Int = size

    /** The dictionary with the hashes it was built from. */
    def hashStore(dictionary: Array[String]): DictHashes =
      DictHashes.ofDistinct(dictionary, java.util.Arrays.copyOf(hashes, size))

    /** A column of codes this table gave. */
    def column(codes: Array[Int], validity: Validity, length: Int): DictUtf8Column =
      val dictionary = toArray
      hashed(dictionary, hashStore(dictionary), codes, validity, length)

  private[columnar] object Words:
    def empty: Words = new Words(16, 16)

    /** Pre-sized open-addressing table for roughly `expected` distinct strings. */
    def withExpected(expected: Int): Words =
      val capped = math.min(math.max(16, expected), 1 << 16)
      val targetSlots = math.min(1 << 17, math.max(16, nextPow2(capped * 2)))
      new Words(targetSlots, capped)

    private def nextPow2(n: Int): Int =
      val v = Integer.highestOneBit(math.max(1, n - 1)) << 1
      if (v > 0) then v else 1 << 30

/**
 * A decimal column stored as a scaled long.
 *
 * Precision is 1 through 18 and scale is 0 through that precision. `values` holds the unscaled
 * integer, multiplied by `10^scale`. A present value that does not fit the precision is refused.
 * There is no absence bitmap: a decimal is not an outer-join key.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] final class DecimalColumn private (
    val precision: Int,
    val scale: Int,
    val values: Array[Long],
    val validity: Validity,
    val length: Int,
) extends Column:
  def logicalType: LogicalType = LogicalType.Decimal(precision, scale)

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

private[scarlet] object DecimalColumn:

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
    new DecimalColumn(precision, scale, values, validity, length)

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
    new DecimalColumn(precision, scale, values, validity, length)

  /** One contiguous range. `start` is a row of `column` and `length` is the copied live count. */
  def slice(column: DecimalColumn, start: Int, length: Int): DecimalColumn =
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
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def gather(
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
      new DecimalColumn(column.precision, column.scale, values, validity, count)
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
      new DecimalColumn(column.precision, column.scale, values, validity, count)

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
