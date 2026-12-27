package com.ewoodbury.scarlet.columnar.internal

import java.util.concurrent.atomic.AtomicInteger

/**
 * Projects one int-pair batch through an `(Int, Int) => (Int, Int)`.
 *
 * The function runs once per row in `[start, start + length)`, including a null key and a null
 * value. That is the row path: `map` passes the pair through, and a null key is not a reason to
 * skip the call. [[com.ewoodbury.scarlet.columnar.ColumnKernel.projectInt32]] skips a null and is
 * not this kernel. A result that is not a pair of ints, or of nulls, throws [[ColumnarFallback]]
 * before the batch is published. `productElement` is the erasure boundary: it keeps a null cell
 * visible. The output has one row per input row, written from index 0. An empty range publishes an
 * empty batch and does not call the function.
 *
 * Each column owns its validity words. A present result uses [[Validity.allValid]] and does not
 * read those words. A null cell copies them with [[Validity.allocate]] and clears the copy.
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
private[scarlet] object IntPairProject extends PairProjectCore[Int]:

  type Col = Int32Column
  type Map = IntPairMap
  type Sink = IntPairSink

  private[scarlet] def columnAt(batch: ColumnBatch, ordinal: Int): Int32Column =
    ColumnKernel.asInt32(ColumnKernel.columnAt(batch, ordinal), ordinal)
  private[scarlet] inline def valuesOf(column: Int32Column): Array[Int] = column.values
  private[scarlet] inline def call(mapper: IntPairMap, key: Int, value: Int): Any =
    mapper(key, value)
  private[scarlet] inline def callNullValue(mapper: IntPairMap, key: Int): Any =
    mapper.applyNullValue(key)
  private[scarlet] inline def callNullKey(mapper: IntPairMap, value: Int): Any =
    mapper.applyNullKey(value)
  private[scarlet] inline def callNulls(mapper: IntPairMap): Any = mapper.applyNulls()

  private[scarlet] inline def empty(length: Int): Array[Int] = new Array[Int](length)
  private[scarlet] inline def shapeName: String = "(Int, Int)"

  private val published = new AtomicInteger

  /** Successful [[project]] calls since the last [[resetPublishedForTest]]. */
  private[scarlet] def publishedForTest: Int = published.get

  /** Clears [[publishedForTest]]. */
  private[scarlet] def resetPublishedForTest(): Unit =
    published.set(0)

  /** Present cells are unboxed. A null component uses the absent apply. */
  trait IntPairMap:
    def apply(key: Int, value: Int): Any
    def applyNullValue(key: Int): Any
    def applyNullKey(value: Int): Any
    def applyNulls(): Any

  /**
   * One projected pair. A null key is not passed. A null value is [[addMissing]]. The caller owns
   * the group.
   */
  private[scarlet] trait IntPairSink:
    def add(key: Int, value: Int): Unit

    /** A present key whose value is null. The reduce keeps that group. */
    def addMissing(key: Int): Unit

  /**
   * Adapts a `Tuple2 => Tuple2`. The cast is not a call. A hidden lambda and an anonymous
   * `Function1` both land here after the declared `apply` check. Each absent apply builds the pair
   * the row path would pass, so a null stays null instead of unboxing to `0`.
   */
  def adapt(mapper: Any): IntPairMap =
    val fn = mapper.asInstanceOf[((Int, Int)) => Any]
    new IntPairMap:
      def apply(key: Int, value: Int): Any = fn((key, value))
      def applyNullValue(key: Int): Any = fn(erased(Int.box(key), null))
      def applyNullKey(value: Int): Any = fn(erased(null, Int.box(value)))
      def applyNulls(): Any = fn(erased(null, null))

  def project(
      batch: ColumnBatch,
      start: Int,
      length: Int,
      mapper: IntPairMap,
  ): ColumnBatch =
    val (keys, values) = pairColumns(batch, start, length)
    if (length == 0) then
      publish(batch.schema, new Array[Int](0), new Array[Int](0), null, null, 0)
    else if (bothPresent(keys, values, start, length)) then
      projectDense(batch.schema, keys, values, start, length, mapper)
    else projectSparse(batch.schema, keys, values, start, length, mapper)

  /**
   * Keeps a present key. A null key is dropped. A null value is [[IntPairSink.addMissing]]. A cell
   * that is not an int declines, and the value is checked first.
   */
  private[scarlet] inline def offerPair(projected: Any, sink: IntPairSink): Unit =
    projected match
      case null => decline("null")
      case row: Product if row.productArity == 2 =>
        val valueCell = row.productElement(1)
        valueCell match
          case null | _: Int => ()
          case other => decline(foundName(other))
        row.productElement(0) match
          case null => ()
          case key: Int =>
            valueCell match
              case value: Int => sink.add(key, value)
              case null => sink.addMissing(key)
              case _ => ()
          case other => decline(foundName(other))
      case other => decline(foundName(other))

  /**
   * [[offerPair]] plus one int slot. The value cell is checked first, matching [[offerPair]]. A
   * null slot cell is dropped and `keep` is not called. `keep` sees a present partner even when
   * the other cell is null. A kept key with a null value calls [[IntPairSink.addMissing]]. A value
   * slot still requires a present value before `sink.add`.
   */
  private[scarlet] inline def offerFiltered(
      projected: Any,
      column: Int,
      keep: Int => Boolean,
      sink: IntPairSink,
  ): Unit =
    projected match
      case null => decline("null")
      case row: Product if row.productArity == 2 =>
        val valueCell = row.productElement(1)
        valueCell match
          case null | _: Int => ()
          case other => decline(foundName(other))
        val keyCell = row.productElement(0)
        keyCell match
          case null | _: Int => ()
          case other => decline(foundName(other))
        if (column == 0) then keepKey(keyCell, valueCell, keep, sink)
        else keepValue(keyCell, valueCell, keep, sink)
      case other => decline(foundName(other))

  private def keepKey(
      keyCell: Any,
      valueCell: Any,
      keep: Int => Boolean,
      sink: IntPairSink,
  ): Unit =
    keyCell match
      case key: Int if keep(key) =>
        valueCell match
          case value: Int => sink.add(key, value)
          case null => sink.addMissing(key)
          case _ => ()
      case _ => ()

  private def keepValue(
      keyCell: Any,
      valueCell: Any,
      keep: Int => Boolean,
      sink: IntPairSink,
  ): Unit =
    valueCell match
      case value: Int if keep(value) =>
        keyCell match
          case key: Int => sink.add(key, value)
          case _ => ()
      case _ => ()

  /** Keeps a present key. A null key is dropped. The value is only a type check. */
  private[scarlet] inline def offerKey(projected: Any, add: Int => Unit): Unit =
    projected match
      case null => decline("null")
      case row: Product if row.productArity == 2 =>
        row.productElement(1) match
          case null | _: Int => ()
          case other => decline(foundName(other))
        row.productElement(0) match
          case null => ()
          case present: Int => add(present)
          case other => decline(foundName(other))
      case other => decline(foundName(other))

  private[scarlet] inline def writeCell(cell: Any, into: Array[Int], out: Int, bit: Int): Int =
    cell match
      case null =>
        into(out) = 0
        0
      case present: Int =>
        into(out) = present
        bit
      case other => decline(foundName(other))

  private[scarlet] inline def publish(
      schema: IndexedSeq[LogicalType],
      outKeys: Array[Int],
      outValues: Array[Int],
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
        Int32Column.of(outKeys, keyValidity, length),
        Int32Column.of(outValues, valueValidity, length),
      ),
      length,
    )

  private def erased(key: java.lang.Integer, value: java.lang.Integer): (Int, Int) =
    Tuple2(key, value).asInstanceOf[(Int, Int)]
