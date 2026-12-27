package com.ewoodbury.scarlet.columnar.internal

import java.util.concurrent.atomic.AtomicInteger

/**
 * Projects one long-pair batch through a `(Long, Long) => (Long, Long)`.
 *
 * The function runs once per row in `[start, start + length)`, including a null key and a null
 * value. That is the row path: `map` passes the pair through, and a null key is not a reason to
 * skip the call. [[com.ewoodbury.scarlet.columnar.ColumnKernel.projectInt64]] skips a null and is
 * not this kernel. A result that is not a pair of longs, or of nulls, throws [[ColumnarFallback]]
 * before the batch is published. `productElement` is the erasure boundary: it keeps a null cell
 * visible. The output has one row per input row, written from index 0. An empty range publishes an
 * empty batch and does not call the function.
 *
 * Each column owns its validity words. A present result uses [[Validity.allValid]] and does not
 * read those words. A null cell copies them with [[Validity.allocate]] and clears the copy. The
 * child kind selects this kernel. The function body is not inspected.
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
private[scarlet] object LongPairProject extends PairProjectCore[Long]:

  type Col = Int64Column
  type Map = LongPairMap
  type Sink = LongPairSink

  private[scarlet] def columnAt(batch: ColumnBatch, ordinal: Int): Int64Column =
    ColumnKernel.asInt64(ColumnKernel.columnAt(batch, ordinal), ordinal)
  private[scarlet] inline def valuesOf(column: Int64Column): Array[Long] = column.values
  private[scarlet] inline def call(mapper: LongPairMap, key: Long, value: Long): Any =
    mapper(key, value)
  private[scarlet] inline def callNullValue(mapper: LongPairMap, key: Long): Any =
    mapper.applyNullValue(key)
  private[scarlet] inline def callNullKey(mapper: LongPairMap, value: Long): Any =
    mapper.applyNullKey(value)
  private[scarlet] inline def callNulls(mapper: LongPairMap): Any = mapper.applyNulls()

  private[scarlet] inline def empty(length: Int): Array[Long] = new Array[Long](length)
  private[scarlet] inline def shapeName: String = "(Long, Long)"

  private val published = new AtomicInteger

  /** Successful [[project]] calls since the last [[resetPublishedForTest]]. */
  private[scarlet] def publishedForTest: Int = published.get

  /** Clears [[publishedForTest]]. */
  private[scarlet] def resetPublishedForTest(): Unit =
    published.set(0)

  /** Present cells are unboxed. A null component uses the absent apply. */
  trait LongPairMap:
    def apply(key: Long, value: Long): Any
    def applyNullValue(key: Long): Any
    def applyNullKey(value: Long): Any
    def applyNulls(): Any

  /**
   * One present projected pair, or a present key whose value is null.
   *
   * A null key is not passed. [[addMissing]] is the [[LongHashReduce]] null group: it stays
   * missing until another value arrives, and a later combine unboxes that null to `0`.
   */
  private[scarlet] trait LongPairSink:
    def add(key: Long, value: Long): Unit
    def addMissing(key: Long): Unit

  /**
   * Adapts a `Tuple2 => Tuple2`. The cast is not a call. A hidden lambda and an anonymous
   * `Function1` both land here after the declared `apply` check. Each absent apply builds the pair
   * the row path would pass, so a null stays null instead of unboxing to `0`.
   */
  def adapt(mapper: Any): LongPairMap =
    val fn = mapper.asInstanceOf[((Long, Long)) => Any]
    new LongPairMap:
      def apply(key: Long, value: Long): Any = fn((key, value))
      def applyNullValue(key: Long): Any = fn(erased(Long.box(key), null))
      def applyNullKey(value: Long): Any = fn(erased(null, Long.box(value)))
      def applyNulls(): Any = fn(erased(null, null))

  def project(
      batch: ColumnBatch,
      start: Int,
      length: Int,
      mapper: LongPairMap,
  ): ColumnBatch =
    val (keys, values) = pairColumns(batch, start, length)
    if (length == 0) then
      publish(batch.schema, new Array[Long](0), new Array[Long](0), null, null, 0)
    else if (bothPresent(keys, values, start, length)) then
      projectDense(batch.schema, keys, values, start, length, mapper)
    else projectSparse(batch.schema, keys, values, start, length, mapper)

  /**
   * [[visitFiltered]] over absolute ids `ids[from until until)`.
   *
   * `dense` is true when both source columns are present for the whole batch. The caller computes
   * that once, so a survivor index is not scanned again per morsel. The adapter calls match
   * [[project]], including a null key and a null value at a selected id. A null projected key is
   * dropped. A null projected value is [[LongPairSink.addMissing]] when the slot keeps the key.
   * This does not allocate an output column and does not resize the source columns.
   */
  private[scarlet] def visitFilteredSelected(
      batch: ColumnBatch,
      ids: Array[Int],
      from: Int,
      until: Int,
      mapper: LongPairMap,
      column: Int,
      keep: Long => Boolean,
      sink: LongPairSink,
      dense: Boolean,
  ): Unit =
    require(column == 0 || column == 1, s"pair slot must be a key or a value, got $column")
    require(
      batch.columns.length == 2,
      s"pair project expected 2 columns, got ${batch.columns.length}",
    )
    require(from >= 0, s"selection start must be >= 0, got $from")
    require(until >= from, s"selection end $until is before start $from")
    require(until <= ids.length, s"selection end $until exceeds ids ${ids.length}")
    val keys = columnAt(batch, 0)
    val values = columnAt(batch, 1)
    require(keys.length == values.length, "key and value columns differ in length")
    if (until > from) then
      eachId(keys, values, ids, from, until, mapper, dense)(offerFiltered(_, column, keep, sink))

  /** Both live columns are present. One bitmap scan for a whole source batch. */
  private[scarlet] def sourcesPresent(batch: ColumnBatch): Boolean =
    val keys = columnAt(batch, 0)
    val values = columnAt(batch, 1)
    Validity.rangePresent(keys.validity, 0, keys.length) &&
    Validity.rangePresent(values.validity, 0, values.length)

  /**
   * Keeps a present key. A null key is dropped. A null value is a null group. A cell that is not a
   * long declines, and the value is checked first.
   */
  private[scarlet] inline def offerPair(projected: Any, sink: LongPairSink): Unit =
    projected match
      case null => decline("null")
      case row: Product if row.productArity == 2 =>
        val valueCell = row.productElement(1)
        valueCell match
          case null | _: Long => ()
          case other => decline(foundName(other))
        row.productElement(0) match
          case null => ()
          case key: Long =>
            valueCell match
              case value: Long => sink.add(key, value)
              case _ => sink.addMissing(key)
          case other => decline(foundName(other))
      case other => decline(foundName(other))

  /**
   * [[offerPair]] plus one long slot. The value cell is checked first, matching [[offerPair]]. A
   * null slot cell is dropped and `keep` is not called. A key slot that keeps a present key still
   * records a null value. A value slot that keeps a present value still drops a null key.
   */
  private[scarlet] inline def offerFiltered(
      projected: Any,
      column: Int,
      keep: Long => Boolean,
      sink: LongPairSink,
  ): Unit =
    projected match
      case null => decline("null")
      case row: Product if row.productArity == 2 =>
        val valueCell = row.productElement(1)
        valueCell match
          case null | _: Long => ()
          case other => decline(foundName(other))
        val keyCell = row.productElement(0)
        keyCell match
          case null | _: Long => ()
          case other => decline(foundName(other))
        if (column == 0) then keepKey(keyCell, valueCell, keep, sink)
        else keepValue(keyCell, valueCell, keep, sink)
      case other => decline(foundName(other))

  private def keepKey(
      keyCell: Any,
      valueCell: Any,
      keep: Long => Boolean,
      sink: LongPairSink,
  ): Unit =
    keyCell match
      case key: Long if keep(key) =>
        valueCell match
          case value: Long => sink.add(key, value)
          case _ => sink.addMissing(key)
      case _ => ()

  private def keepValue(
      keyCell: Any,
      valueCell: Any,
      keep: Long => Boolean,
      sink: LongPairSink,
  ): Unit =
    valueCell match
      case value: Long if keep(value) =>
        keyCell match
          case key: Long => sink.add(key, value)
          case _ => ()
      case _ => ()

  /** Keeps a present key. A null key is dropped. The value is only a type check. */
  private[scarlet] inline def offerKey(projected: Any, add: Long => Unit): Unit =
    projected match
      case null => decline("null")
      case row: Product if row.productArity == 2 =>
        row.productElement(1) match
          case null | _: Long => ()
          case other => decline(foundName(other))
        row.productElement(0) match
          case null => ()
          case present: Long => add(present)
          case other => decline(foundName(other))
      case other => decline(foundName(other))

  private[scarlet] inline def writeCell(cell: Any, into: Array[Long], out: Int, bit: Int): Int =
    cell match
      case null =>
        into(out) = 0L
        0
      case present: Long =>
        into(out) = present
        bit
      case other => decline(foundName(other))

  private[scarlet] inline def publish(
      schema: IndexedSeq[LogicalType],
      outKeys: Array[Long],
      outValues: Array[Long],
      keyWords: Array[Long],
      valueWords: Array[Long],
      length: Int,
  ): ColumnBatch =
    val keyValidity =
      if (keyWords == null) then Validity.allValid(length)
      else Validity.fromWords(keyWords, length)
    val valueValidity =
      if (valueWords == null) then Validity.allValid(length)
      else Validity.fromWords(valueWords, length)
    val _ = published.incrementAndGet()
    new ColumnBatch(
      schema,
      Vector(
        Int64Column.of(outKeys, keyValidity, length),
        Int64Column.of(outValues, valueValidity, length),
      ),
      length,
    )

  private def erased(key: java.lang.Long, value: java.lang.Long): (Long, Long) =
    Tuple2(key, value).asInstanceOf[(Long, Long)]
