package com.ewoodbury.scarlet.columnar.internal

/**
 * The scatter loop of a rank split, once for every kind. Boundaries are [[RankBounds]]. Each kind
 * keeps its own `Sink` with its typed arrays and its own `write`, so the per-row store stays a
 * monomorphic call on primitive arrays; only this once-per-split driver is shared.
 */
private[columnar] object RankScatterLoop:

  /**
   * Scatters `rows` ordered rows into `partitions` sinks. Every sink is allocated before the first
   * row. `ready` is polled before each row and `write` appends that row to the sink it is given.
   * An empty partition is `empty`. The `ClassTag` is the one `Array.tabulate` already used per
   * call.
   */
  inline def scatter[S: scala.reflect.ClassTag](
      rows: Int,
      partitions: Int,
      ready: () => Boolean,
      empty: ColumnBatch,
      inline newSink: Int => S,
      inline toBatch: S => ColumnBatch,
  )(write: S => Unit): Vector[ColumnBatch] =
    val sizes = RankBounds.outputSizes(rows, partitions)
    val sinks = Array.tabulate(partitions)(bucket => newSink(sizes(bucket)))
    RankBounds.place(rows, partitions, ready)(part => write(sinks(part)))
    Vector.tabulate(partitions) { bucket =>
      if (sizes(bucket) == 0) then empty else toBatch(sinks(bucket))
    }

/** Int-pair scatter. [[RankSplit]] and [[RankSplitRuns]] both call [[scatter]]. */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] object RankScatter:

  val pairSchema: Vector[LogicalType] = Vector(LogicalType.Int32, LogicalType.Int32)

  def pairs(
      keys: Array[Int],
      keyWords: Array[Long],
      values: Array[Int],
      valueWords: Array[Long],
      rows: Int,
  ): ColumnBatch =
    new ColumnBatch(
      pairSchema,
      Vector(
        Int32Column.of(keys, Validity.fromWords(keyWords, rows), rows),
        Int32Column.of(values, Validity.fromWords(valueWords, rows), rows),
      ),
      rows,
    )

  def scatter(rows: Int, partitions: Int, ready: () => Boolean)(
      write: Sink => Unit,
  ): Vector[ColumnBatch] =
    RankScatterLoop.scatter(
      rows,
      partitions,
      ready,
      ColumnBatches.emptyIntPairs,
      new Sink(_),
      _.toBatch,
    )(
      write,
    )

  /** One output partition. `write` is one row, and it does not read a missing payload. */
  final class Sink(val size: Int):

    private val keys = new Array[Int](size)
    private val values = new Array[Int](size)
    private val keyWords = Validity.allocate(size)
    private val valueWords = Validity.allocate(size)
    private var filled: Int = 0

    def write(keyPresent: Boolean, key: Int, valuePresent: Boolean, value: Int): Unit =
      require(filled < size, s"rank split overflowed a partition of $size rows")
      if (keyPresent) then
        keys(filled) = key
        Validity.setBit(keyWords, filled)
      if (valuePresent) then
        values(filled) = value
        Validity.setBit(valueWords, filled)
      filled += 1

    def toBatch: ColumnBatch =
      require(filled == size, s"rank split filled $filled of $size")
      pairs(keys, keyWords, values, valueWords, size)

/** Long-pair scatter. [[RankSplitLong]] and [[RankSplitLongRuns]] both call [[scatter]]. */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] object RankScatterLong:

  val pairSchema: Vector[LogicalType] = Vector(LogicalType.Int64, LogicalType.Int64)

  def pairs(
      keys: Array[Long],
      keyWords: Array[Long],
      values: Array[Long],
      valueWords: Array[Long],
      rows: Int,
  ): ColumnBatch =
    new ColumnBatch(
      pairSchema,
      Vector(
        Int64Column.of(keys, Validity.fromWords(keyWords, rows), rows),
        Int64Column.of(values, Validity.fromWords(valueWords, rows), rows),
      ),
      rows,
    )

  def scatter(rows: Int, partitions: Int, ready: () => Boolean)(
      write: Sink => Unit,
  ): Vector[ColumnBatch] =
    RankScatterLoop.scatter(
      rows,
      partitions,
      ready,
      ColumnBatches.emptyLongPairs,
      new Sink(_),
      _.toBatch,
    )(
      write,
    )

  /** One output partition. `write` is one row, and it does not read a missing payload. */
  final class Sink(val size: Int):

    private val keys = new Array[Long](size)
    private val values = new Array[Long](size)
    private val keyWords = Validity.allocate(size)
    private val valueWords = Validity.allocate(size)
    private var filled: Int = 0

    def write(keyPresent: Boolean, key: Long, valuePresent: Boolean, value: Long): Unit =
      require(filled < size, s"rank split overflowed a partition of $size rows")
      if (keyPresent) then
        keys(filled) = key
        Validity.setBit(keyWords, filled)
      if (valuePresent) then
        values(filled) = value
        Validity.setBit(valueWords, filled)
      filled += 1

    def toBatch: ColumnBatch =
      require(filled == size, s"rank split filled $filled of $size")
      pairs(keys, keyWords, values, valueWords, size)

/**
 * String-pair scatter. [[StringRankSplit]] and [[StringRankSplitRuns]] both call [[scatter]]. Each
 * output partition has its own dictionary. A null key is not interned.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] object StringRankScatter:

  val pairSchema: Vector[LogicalType] = Vector(LogicalType.Utf8Dict, LogicalType.Int32)

  def pairs(
      dictionary: Array[String],
      codes: Array[Int],
      keyWords: Array[Long],
      values: Array[Int],
      valueWords: Array[Long],
      rows: Int,
  ): ColumnBatch =
    new ColumnBatch(
      pairSchema,
      Vector(
        DictUtf8Column.of(dictionary, codes, Validity.fromWords(keyWords, rows), rows),
        Int32Column.of(values, Validity.fromWords(valueWords, rows), rows),
      ),
      rows,
    )

  def scatter(rows: Int, partitions: Int, ready: () => Boolean)(
      write: Sink => Unit,
  ): Vector[ColumnBatch] =
    RankScatterLoop.scatter(
      rows,
      partitions,
      ready,
      ColumnBatches.emptyStringPairs,
      new Sink(_),
      _.toBatch,
    )(
      write,
    )

  /** One output partition. `write` is one row, and it does not read a missing payload. */
  final class Sink(val size: Int):

    private val codes = new Array[Int](size)
    private val values = new Array[Int](size)
    private val words = DictUtf8Column.Words.empty
    private val keyWords = Validity.allocate(size)
    private val valueWords = Validity.allocate(size)
    private var filled: Int = 0

    def write(keyPresent: Boolean, key: String, valuePresent: Boolean, value: Int): Unit =
      require(filled < size, s"rank split overflowed a partition of $size rows")
      if (keyPresent) then
        codes(filled) = words.intern(key)
        Validity.setBit(keyWords, filled)
      if (valuePresent) then
        values(filled) = value
        Validity.setBit(valueWords, filled)
      filled += 1

    def toBatch: ColumnBatch =
      require(filled == size, s"rank split filled $filled of $size")
      pairs(words.toArray, codes, keyWords, values, valueWords, size)
