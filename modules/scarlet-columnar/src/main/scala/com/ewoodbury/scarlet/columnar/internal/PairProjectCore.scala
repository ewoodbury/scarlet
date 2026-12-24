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
@SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.Var"))
private[scarlet] abstract class PairProjectCore[K]:

  /** The key and value column class of this kind. */
  type Col <: Column

  /** The pair map trait of this kind. */
  type Map

  private[scarlet] def columnAt(batch: ColumnBatch, ordinal: Int): Col

  private[scarlet] inline def valuesOf(column: Col): Array[K]

  private[scarlet] inline def call(mapper: Map, key: K, value: K): Any

  private[scarlet] inline def callNullValue(mapper: Map, key: K): Any

  private[scarlet] inline def callNullKey(mapper: Map, value: K): Any

  private[scarlet] inline def callNulls(mapper: Map): Any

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
