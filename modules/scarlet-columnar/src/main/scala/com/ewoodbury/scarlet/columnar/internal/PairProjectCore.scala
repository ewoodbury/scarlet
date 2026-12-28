package com.ewoodbury.scarlet.columnar.internal

/**
 * The row and survivor-id loops [[IntPairProject]] and [[LongPairProject]] share.
 *
 * Each loop runs the kind's pair map once per row, including a null key and a null value, and
 * hands the projected cell to an inline `each`. A dense range does not read validity. A sparse
 * range picks the absent apply for a null component. The kind overrides the primitives as
 * `inline`, and each visit expands these bodies in the kind's object, so a key read stays a
 * primitive array read and the map call stays the kind's own trait call.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Equals",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.Throw",
    "org.wartremover.warts.Var",
  ),
)
private[scarlet] abstract class PairProjectCore[K]:

  /** The key and value column class of this kind. */
  type Col <: Column

  /** The pair map trait of this kind. */
  type Map

  /** The pair sink trait of this kind: present keys and null-value groups. */
  type Sink

  private[scarlet] def columnAt(batch: ColumnBatch, ordinal: Int): Col

  private[scarlet] inline def valuesOf(column: Col): Array[K]

  /** A fresh output array of `length` cells. */
  private[scarlet] inline def empty(length: Int): Array[K]

  private[scarlet] inline def call(mapper: Map, key: K, value: K): Any

  private[scarlet] inline def callNullValue(mapper: Map, key: K): Any

  private[scarlet] inline def callNullKey(mapper: Map, value: K): Any

  private[scarlet] inline def callNulls(mapper: Map): Any

  /** The kind's cell type in the `pair map did not stay` decline, e.g. `(Int, Int)`. */
  private[scarlet] inline def shapeName: String

  /**
   * Writes one projected cell into `into(out)`, returning its presence bit. A null cell writes 0
   * and returns 0; any other shape declines.
   */
  private[scarlet] inline def writeCell(cell: Any, into: Array[K], out: Int, bit: Int): Int

  /** Publishes the output batch, counting the publish in the kind's counter. */
  private[scarlet] inline def publish(
      schema: IndexedSeq[LogicalType],
      outKeys: Array[K],
      outValues: Array[K],
      keyWords: Array[Long],
      valueWords: Array[Long],
      length: Int,
  ): ColumnBatch

  /** [[visitKeys]]' per-row offer: keep a present projected key, drop a null one. */
  private[scarlet] inline def offerKey(projected: Any, add: K => Unit): Unit

  /** [[visitPairs]]' per-row offer: pass a present pair, or a present key with a null value. */
  private[scarlet] inline def offerPair(projected: Any, sink: Sink): Unit

  /** [[visitFiltered]]' per-row offer: one filtered slot above [[offerPair]]. */
  private[scarlet] inline def offerFiltered(
      projected: Any,
      column: Int,
      keep: K => Boolean,
      sink: Sink,
  ): Unit

  /**
   * The two pair columns, checked for a pair schema, equal length, and an in-bounds range. A wrong
   * column kind declines through [[columnAt]].
   */
  private[columnar] inline def checkedPair(
      batch: ColumnBatch,
      start: Int,
      length: Int,
  ): (Col, Col) =
    require(
      batch.columns.length == 2,
      s"pair project expected 2 columns, got ${batch.columns.length}",
    )
    val keys = columnAt(batch, 0)
    val values = columnAt(batch, 1)
    require(keys.length == values.length, "key and value columns differ in length")
    Ranges.check(start, length, keys.length)
    (keys, values)

  /** Both columns are present in `[start, start + length)`. */
  private[columnar] final def bothPresent(
      keys: Col,
      values: Col,
      start: Int,
      length: Int,
  ): Boolean =
    Validity.rangePresent(keys.validity, start, length) &&
      Validity.rangePresent(values.validity, start, length)

  /**
   * One map call per row of a checked, non-empty `[start, start + length)`. `dense` must mean both
   * columns are present in that range. Each loop is a local def, so it lifts to its own method:
   * one loop per JIT unit, as when each visit had its own dense and sparse methods.
   */
  private[columnar] inline def eachRow(
      keys: Col,
      values: Col,
      start: Int,
      length: Int,
      mapper: Map,
      dense: Boolean,
  )(inline each: Any => Unit): Unit =
    def denseRows(keyArr: Array[K], valueArr: Array[K]): Unit =
      val end = start + length
      var row = start
      while (row < end) {
        each(call(mapper, keyArr(row), valueArr(row)))
        row += 1
      }
    def sparseRows(keyArr: Array[K], valueArr: Array[K]): Unit =
      val keyIn = keys.validity.words
      val valueIn = values.validity.words
      val end = start + length
      var row = start
      while (row < end) {
        each(mapRow(mapper, keyArr, valueArr, keyIn, valueIn, row))
        row += 1
      }
    if (dense) then denseRows(valuesOf(keys), valuesOf(values))
    else sparseRows(valuesOf(keys), valuesOf(values))

  /** [[eachRow]] over absolute ids `ids[from until until)`. `dense` covers the whole batch. */
  private[columnar] inline def eachId(
      keys: Col,
      values: Col,
      ids: Array[Int],
      from: Int,
      until: Int,
      mapper: Map,
      dense: Boolean,
  )(inline each: Any => Unit): Unit =
    def denseIds(keyArr: Array[K], valueArr: Array[K]): Unit =
      var slot = from
      while (slot < until) {
        val row = ids(slot)
        each(call(mapper, keyArr(row), valueArr(row)))
        slot += 1
      }
    def sparseIds(keyArr: Array[K], valueArr: Array[K]): Unit =
      val keyIn = keys.validity.words
      val valueIn = values.validity.words
      var slot = from
      while (slot < until) {
        each(mapRow(mapper, keyArr, valueArr, keyIn, valueIn, ids(slot)))
        slot += 1
      }
    if (dense) then denseIds(valuesOf(keys), valuesOf(values))
    else sparseIds(valuesOf(keys), valuesOf(values))

  /** The map call for one row that may hold a null key or a null value. */
  private[columnar] inline def mapRow(
      mapper: Map,
      keyArr: Array[K],
      valueArr: Array[K],
      keyIn: Array[Long],
      valueIn: Array[Long],
      row: Int,
  ): Any =
    val keyOn = Validity.isSet(keyIn, row)
    val valueOn = Validity.isSet(valueIn, row)
    if (keyOn && valueOn) then call(mapper, keyArr(row), valueArr(row))
    else if (keyOn) then callNullValue(mapper, keyArr(row))
    else if (valueOn) then callNullKey(mapper, valueArr(row))
    else callNulls(mapper)

  /** The two pair columns, checked. */
  private[columnar] inline def pairColumns(
      batch: ColumnBatch,
      start: Int,
      length: Int,
  ): (Col, Col) =
    checkedPair(batch, start, length)

  /** Bit 0 is a present key. Bit 1 is a present value. Any other shape declines. */
  private[columnar] inline def write(
      projected: Any,
      keys: Array[K],
      values: Array[K],
      out: Int,
  ): Int =
    projected match
      case null => decline("null")
      case row: Product if row.productArity == 2 =>
        writeCell(row.productElement(0), keys, out, KeyBit) |
          writeCell(row.productElement(1), values, out, ValueBit)
      case other => decline(foundName(other))

  /** Both columns are present in the range. The loop does not read validity. */
  private[columnar] inline def projectDense(
      schema: IndexedSeq[LogicalType],
      keys: Col,
      values: Col,
      start: Int,
      length: Int,
      mapper: Map,
  ): ColumnBatch =
    val outKeys = empty(length)
    val outValues = empty(length)
    val keyArr = valuesOf(keys)
    val valueArr = valuesOf(values)
    val end = start + length
    var keyWords: Array[Long] = null
    var valueWords: Array[Long] = null
    var row = start
    var out = 0
    while (row < end) {
      val bits = write(call(mapper, keyArr(row), valueArr(row)), outKeys, outValues, out)
      if (bits != BothPresent) then
        if (keyWords == null) then
          keyWords = ownedAllValid(length)
          valueWords = ownedAllValid(length)
        if ((bits & KeyBit) == 0) then Validity.clearBit(keyWords, out)
        if ((bits & ValueBit) == 0) then Validity.clearBit(valueWords, out)
      out += 1
      row += 1
    }
    publish(schema, outKeys, outValues, keyWords, valueWords, length)

  /** Every row is one call, including a null key, a null value, or both. */
  private[columnar] inline def projectSparse(
      schema: IndexedSeq[LogicalType],
      keys: Col,
      values: Col,
      start: Int,
      length: Int,
      mapper: Map,
  ): ColumnBatch =
    val outKeys = empty(length)
    val outValues = empty(length)
    val keyWords = Validity.allocate(length)
    val valueWords = Validity.allocate(length)
    val keyArr = valuesOf(keys)
    val valueArr = valuesOf(values)
    val keyIn = keys.validity.words
    val valueIn = values.validity.words
    val end = start + length
    var row = start
    var out = 0
    while (row < end) {
      val bits =
        write(mapRow(mapper, keyArr, valueArr, keyIn, valueIn, row), outKeys, outValues, out)
      if ((bits & KeyBit) != 0) then Validity.setBit(keyWords, out)
      if ((bits & ValueBit) != 0) then Validity.setBit(valueWords, out)
      out += 1
      row += 1
    }
    publish(schema, outKeys, outValues, keyWords, valueWords, length)

  /** Runs `mapper` on `[start, start + length)` and passes each present projected key to `add`. */
  private[columnar] inline def visitKeys(
      batch: ColumnBatch,
      start: Int,
      length: Int,
      mapper: Map,
      add: K => Unit,
  ): Unit =
    val (keys, values) = pairColumns(batch, start, length)
    if (length > 0) then
      eachRow(keys, values, start, length, mapper, bothPresent(keys, values, start, length))(
        offerKey(_, add),
      )

  /** Runs `mapper` on `[start, start + length)` and passes each projected pair to `sink`. */
  private[columnar] inline def visitPairs(
      batch: ColumnBatch,
      start: Int,
      length: Int,
      mapper: Map,
      sink: Sink,
  ): Unit =
    val (keys, values) = pairColumns(batch, start, length)
    if (length > 0) then
      eachRow(keys, values, start, length, mapper, bothPresent(keys, values, start, length))(
        offerPair(_, sink),
      )

  /** [[visitPairs]] for one slot above the project. */
  private[columnar] inline def visitFiltered(
      batch: ColumnBatch,
      start: Int,
      length: Int,
      mapper: Map,
      column: Int,
      keep: K => Boolean,
      sink: Sink,
  ): Unit =
    require(column == 0 || column == 1, s"pair slot must be a key or a value, got $column")
    val (keys, values) = pairColumns(batch, start, length)
    if (length > 0) then
      eachRow(keys, values, start, length, mapper, bothPresent(keys, values, start, length))(
        offerFiltered(_, column, keep, sink),
      )

  private[columnar] inline def decline(found: String): Nothing =
    throw new ColumnarFallback(s"pair map did not stay $shapeName: found $found")

  private[columnar] inline def foundName(value: Any): String = value match
    case null => "null"
    case other => other.asInstanceOf[AnyRef].getClass.getName

  /**
   * A private copy of an all-valid bitmap. [[Validity.allocate]] owns the array.
   * [[Validity.allValid]] is only the fill source, and its words are not written.
   */
  private[columnar] inline def ownedAllValid(length: Int): Array[Long] =
    val words = Validity.allocate(length)
    if (words.length > 0) then
      val filled = Validity.allValid(length).words
      System.arraycopy(filled, 0, words, 0, words.length)
    words

  private val KeyBit = 1
  private val ValueBit = 2
  private val BothPresent = KeyBit | ValueBit
