package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

import scala.collection.immutable.ArraySeq

/** Encode Scala sequences into batches, and read those batches back. */
private[scarlet] object BatchCodec extends BatchCodecParts:

  /**
   * Same sentence as `IntPairArrays.LengthMismatch`. Columnar does not depend on core, so this
   * literal cannot reference that constant. A test locks the two copies together.
   */
  private val LengthMismatch: String = "key and value arrays differ in length"

  /** Copies an `ArraySeq.ofInt`. Any other iterable fills. An owned array is [[copiedInts]]. */
  def ints(values: Iterable[Int]): ColumnBatch = values match
    case array: ArraySeq.ofInt => copiedInts(array.unsafeArray)
    case other => int32Batch(fillInts(other))

  def nullableInts(values: Seq[Option[Int]]): ColumnBatch =
    batch(Int32Column.fromNullable(values))

  /** Copies an `ArraySeq.ofLong`. Any other iterable fills. An owned array is [[copiedLongs]]. */
  def longs(values: Iterable[Long]): ColumnBatch = values match
    case array: ArraySeq.ofLong => copiedLongs(array.unsafeArray)
    case other => fromOwnedLongs(fillLongs(other))

  /** Copies `values`. The column does not retain the array. See [[copiedInts]]. */
  private[scarlet] def copiedLongs(values: Array[Long]): ColumnBatch =
    ColumnMetrics.primitiveEncode()
    fromOwnedLongs(Arrays.copyOf(values, values.length))

  /** Adopts `values`. The caller must not mutate or retain it. [[copiedLongs]] copies first. */
  private def fromOwnedLongs(values: Array[Long]): ColumnBatch =
    int64Batch(values)

  /**
   * Adopts a newly filled buffer. Same as the iterable path in [[longs]]. A boxed source must not
   * increment `primitiveEncode`.
   */
  private[scarlet] def fromFilledLongs(values: Array[Long]): ColumnBatch =
    fromOwnedLongs(values)

  def nullableLongs(values: Seq[Option[Long]]): ColumnBatch =
    batch(Int64Column.fromNullable(values))

  /**
   * Copies `values`. The column does not retain the array. The partition stays readable, so a
   * column must not share it. This is the one encode copy.
   */
  private[scarlet] def copiedInts(values: Array[Int]): ColumnBatch =
    ColumnMetrics.primitiveEncode()
    int32Batch(Arrays.copyOf(values, values.length))

  /**
   * Adopts a newly filled buffer. Same as the iterable path in [[ints]]. A boxed source must not
   * increment `primitiveEncode`.
   */
  private[scarlet] def fromFilledInts(values: Array[Int]): ColumnBatch =
    int32Batch(values)

  /**
   * Copies an `ArraySeq.ofDouble`. Any other iterable fills. An owned array is [[copiedFloat64s]].
   */
  def float64s(values: Iterable[Double]): ColumnBatch = values match
    case array: ArraySeq.ofDouble => copiedFloat64s(array.unsafeArray)
    case other => float64Batch(fillDoubles(other))

  /** Copies `values`. See [[copiedInts]] for why the column does not adopt the array. */
  private[scarlet] def copiedFloat64s(values: Array[Double]): ColumnBatch =
    ColumnMetrics.primitiveEncode()
    float64Batch(Arrays.copyOf(values, values.length))

  /**
   * Adopts a newly filled buffer. Same as the iterable path in [[float64s]]. A boxed source must
   * not increment `primitiveEncode`.
   */
  private[scarlet] def fromFilledFloat64s(values: Array[Double]): ColumnBatch =
    float64Batch(values)

  def nullableFloat64s(values: Seq[Option[Double]]): ColumnBatch =
    batch(Float64Column.fromNullable(values))

  /**
   * Copies an `ArraySeq.ofBoolean`. Any other sequence fills from its iterator. The `Seq`
   * signature stays. See [[copiedBools]]. The column stores bytes and does not retain `values`.
   */
  def bools(values: Seq[Boolean]): ColumnBatch = boolsFromIterable(values)

  /** Same encoding as the [[Seq]] overload, for a non-sequence iterable. */
  def bools(values: Iterable[Boolean]): ColumnBatch = boolsFromIterable(values)

  private def boolsFromIterable(values: Iterable[Boolean]): ColumnBatch = values match
    case array: ArraySeq.ofBoolean => copiedBools(array.unsafeArray)
    case other => boolBatch(fillBoolBytes(other))

  /** Copies `values`. The column does not retain the array. See [[copiedInts]]. */
  private[scarlet] def copiedBools(values: Array[Boolean]): ColumnBatch =
    ColumnMetrics.primitiveEncode()
    boolBatch(boolBytes(values))

  /**
   * Adopts a newly filled buffer. Same as the iterable path in [[bools]]. A boxed source must not
   * increment `primitiveEncode`.
   */
  private[scarlet] def fromFilledBools(values: Array[Boolean]): ColumnBatch =
    boolBatch(boolBytes(values))

  private def boolBatch(bytes: Array[Byte]): ColumnBatch =
    batch(BoolColumn.of(bytes, Validity.allValid(bytes.length), bytes.length))

  /** Writes `0` or `1` into a new byte buffer. The boolean array is not retained. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def boolBytes(values: Array[Boolean]): Array[Byte] =
    val count = values.length
    val bytes = new Array[Byte](count)
    var row = 0
    while (row < count) {
      bytes(row) = if (values(row)) 1.toByte else 0.toByte
      row += 1
    }
    bytes

  def nullableBools(values: Seq[Option[Boolean]]): ColumnBatch =
    batch(BoolColumn.fromNullable(values))

  /** Iterable encode. A null element is an empty slot. An owned array is [[allValidStrings]]. */
  def strings(values: Iterable[String]): ColumnBatch =
    batch(DictUtf8Column.fromIterable(values))

  /**
   * Dictionary-codes an owned array. Every element is present, including `""`. The column does not
   * retain `values`. Nullable input stays on [[strings]].
   */
  private[scarlet] def allValidStrings(values: Array[String]): ColumnBatch =
    batch(DictUtf8Column.allValid(values))

  def nullableStrings(values: Seq[Option[String]]): ColumnBatch =
    batch(DictUtf8Column.fromNullable(values))

  /**
   * UTF-8 key and int value. A null key is an empty slot. `""` is present, including code `0`. A
   * null int is a clear bit. `productElement` does not unbox it. A present column stays all-valid
   * and is not retained.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Var",
    ),
  )
  def stringIntPairs(values: Iterable[(String, Int)]): ColumnBatch =
    val count = values.size
    val codes = new Array[Int](count)
    val ints = new Array[Int](count)
    val words = DictUtf8Column.Words.withExpected(count)
    val rows = PairRow.iterator(values)
    var row = 0
    var absentKeys = Option.empty[Array[Boolean]]
    var absentValues = Option.empty[Array[Boolean]]
    while (row < count) {
      val pair = PairRow.read(rows.next())
      val text = pair._1.asInstanceOf[String]
      if (isAbsent(text)) then
        val flags = absentKeys.getOrElse(new Array[Boolean](count))
        flags(row) = true
        absentKeys = Some(flags)
      else codes(row) = words.intern(text)
      absentValues = writeStringInt(pair, ints, absentValues, count, row)
      row += 1
    }
    stringPairBatch(
      DictUtf8Column.of(words.toArray, codes, componentValidity(absentKeys, count), count),
      Int32Column.of(ints, componentValidity(absentValues, count), count),
    )

  /**
   * The value column of a `(String, Int)` scan. A null int is a clear bit, not zero. A fully
   * present column stays all-valid. The column does not retain the input.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Var",
    ),
  )
  def stringIntValues(values: Iterable[(String, Int)]): ColumnBatch =
    val count = values.size
    val ints = new Array[Int](count)
    val rows = PairRow.iterator(values)
    var row = 0
    var absent = Option.empty[Array[Boolean]]
    while (row < count) {
      absent = writeStringInt(PairRow.read(rows.next()), ints, absent, count, row)
      row += 1
    }
    batch(Int32Column.of(ints, componentValidity(absent, count), count))

  /**
   * Writes a present int. A null cell is absent. Named erasure boundary: `productElement` does not
   * unbox a `(String, Int)` cell, so a null stays absent. A non-null cell is a reference.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def writeStringInt(
      pair: Product,
      into: Array[Int],
      absent: Option[Array[Boolean]],
      width: Int,
      row: Int,
  ): Option[Array[Boolean]] =
    pair.productElement(1) match
      case null =>
        val flags = absent.getOrElse(new Array[Boolean](width))
        flags(row) = true
        Some(flags)
      case value: Int =>
        into(row) = value
        absent
      case other =>
        val found = other.asInstanceOf[AnyRef].getClass.getName
        throw new ColumnarFallback(s"string pair value expected an Int, found $found")

  /**
   * Copies `keys` and `values`. The column does not retain either array. Unequal lengths are
   * rejected. See [[copiedInts]] for why the arrays are copied rather than adopted.
   */
  def intPairs(keys: Array[Int], values: Array[Int]): ColumnBatch =
    require(keys.length == values.length, LengthMismatch)
    copiedIntPairs(keys, values)

  /** Copies both arrays. Unequal lengths use the [[intPairs]] sentence. See [[copiedInts]]. */
  private[scarlet] def copiedIntPairs(keys: Array[Int], values: Array[Int]): ColumnBatch =
    require(keys.length == values.length, LengthMismatch)
    val rows = keys.length
    ColumnMetrics.primitiveEncode()
    pairBatch(
      Int32Column.of(Arrays.copyOf(keys, rows), Validity.allValid(rows), rows),
      Int32Column.of(Arrays.copyOf(values, rows), Validity.allValid(rows), rows),
    )

  /**
   * Wraps both arrays without copying them. An owned pair array is exactly the partition's rows
   * and has no null; the kernels treat a batch as read-only, so the batch shares the collection's
   * arrays. Unequal lengths use the [[intPairs]] sentence.
   */
  private[scarlet] def wrappedIntPairs(keys: Array[Int], values: Array[Int]): ColumnBatch =
    require(keys.length == values.length, LengthMismatch)
    val rows = keys.length
    ColumnMetrics.primitiveEncode()
    pairBatch(
      Int32Column.of(keys, Validity.allValid(rows), rows),
      Int32Column.of(values, Validity.allValid(rows), rows),
    )

  /** Wraps `values` as one `Int32` column without copying it. See [[wrappedIntPairs]]. */
  private[scarlet] def wrappedInts(values: Array[Int]): ColumnBatch =
    ColumnMetrics.primitiveEncode()
    int32Batch(values)

  /**
   * Copies `keys` and `values` into two `Int64` columns. Unequal lengths are rejected with the
   * same sentence as [[intPairs]]. The column does not retain either array.
   */
  private[scarlet] def copiedLongPairs(keys: Array[Long], values: Array[Long]): ColumnBatch =
    require(keys.length == values.length, LengthMismatch)
    val rows = keys.length
    ColumnMetrics.primitiveEncode()
    longPairBatch(
      Int64Column.of(Arrays.copyOf(keys, rows), Validity.allValid(rows), rows),
      Int64Column.of(Arrays.copyOf(values, rows), Validity.allValid(rows), rows),
    )

  /** One fill of each column. `size` then the iterator, so a `Seq` is not copied twice. */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Var"))
  def intPairs(values: Iterable[(Int, Int)]): ColumnBatch =
    val n = values.size
    val leftValues = new Array[Int](n)
    val rightValues = new Array[Int](n)
    val iterator = PairRow.iterator(values)
    var row = 0
    while (row < n) {
      val pair = PairRow.read(iterator.next())
      leftValues(row) = pair._1.asInstanceOf[Int]
      rightValues(row) = pair._2.asInstanceOf[Int]
      row += 1
    }
    pairBatch(
      Int32Column.of(leftValues, Validity.allValid(n), n),
      Int32Column.of(rightValues, Validity.allValid(n), n),
    )

  /**
   * Boxed `(Int, Int)` pairs. A null component stays absent and a non-int cell is rejected. A
   * column with no nulls stays all-valid. [[intPairs]] is the dense all-valid constructor and
   * still unboxes. Owned arrays use [[copiedIntPairs]].
   */
  private[scarlet] def intPairsPreservingAbsence(values: Iterable[(Int, Int)]): ColumnBatch =
    IntPairEncode.pairs(values)

  def decodeInts(batch: ColumnBatch): Seq[Int] = decodeInts(batch, batch.length)

  def decodeInts(batch: ColumnBatch, maxRows: Int): Seq[Int] =
    val column = int32(batch)
    val rows = decodedLength(batch, maxRows)
    ColumnMetrics.decoded(rows)
    ArraySeq.unsafeWrapArray(
      Array.tabulate[Int](rows) { row =>
        require(column.isValid(row), s"null Int32 at row $row")
        column.values(row)
      },
    )

  /**
   * Reads one `Int32` column and keeps a clear bit as a null `Int`. A fully present column still
   * decodes to the stored ints. [[decodeInts]] rejects a clear bit. `keys` and `values` of
   * `mapIntKey` are the callers that keep those nulls.
   *
   * Named erasure boundary. The cells are `java.lang.Integer` references in an `Array[AnyRef]`. A
   * `scala.Int` cell would unbox a null to `0`.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private[scarlet] def decodeIntsPreservingAbsence(
      batch: ColumnBatch,
      maxRows: Int,
  ): Seq[Int] =
    val column = int32(batch)
    val rows = decodedLength(batch, maxRows)
    ColumnMetrics.decoded(rows)
    val boxed = Array.tabulate[AnyRef](rows)(row => intRef(column, row))
    ArraySeq.unsafeWrapArray(boxed).asInstanceOf[Seq[Int]]

  def decodeLongs(batch: ColumnBatch): Seq[Long] = decodeLongs(batch, batch.length)

  /**
   * Reads one `Int64` column and keeps a clear bit as a null `Long`. A fully present column still
   * decodes to the stored longs. [[decodeLongs]] rejects a clear bit. `keys` and `values` of a
   * long pair are the callers that keep those nulls.
   *
   * Named erasure boundary. The cells are `java.lang.Long` references in an `Array[AnyRef]`. A
   * `scala.Long` cell would unbox a null to `0`.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private[scarlet] def decodeLongsPreservingAbsence(
      batch: ColumnBatch,
      maxRows: Int,
  ): Seq[Long] =
    val column = int64(batch)
    val rows = decodedLength(batch, maxRows)
    ColumnMetrics.decoded(rows)
    val boxed = Array.tabulate[AnyRef](rows)(row => longRef(column, row))
    ArraySeq.unsafeWrapArray(boxed).asInstanceOf[Seq[Long]]

  def decodeLongs(batch: ColumnBatch, maxRows: Int): Seq[Long] =
    val column = int64(batch)
    val rows = decodedLength(batch, maxRows)
    ColumnMetrics.decoded(rows)
    ArraySeq.unsafeWrapArray(
      Array.tabulate[Long](rows) { row =>
        require(column.isValid(row), s"null Int64 at row $row")
        column.values(row)
      },
    )

  def decodeFloat64s(batch: ColumnBatch): Seq[Double] = decodeFloat64s(batch, batch.length)

  def decodeFloat64s(batch: ColumnBatch, maxRows: Int): Seq[Double] =
    val column = float64(batch)
    val rows = decodedLength(batch, maxRows)
    ColumnMetrics.decoded(rows)
    ArraySeq.unsafeWrapArray(
      Array.tabulate[Double](rows) { row =>
        require(column.isValid(row), s"null Float64 at row $row")
        column.values(row)
      },
    )

  /**
   * Reads one `Float64` column and keeps a clear bit as a null `Double`. A fully present column
   * still decodes through [[decodeFloat64s]]. `distinct` is the caller that keeps that null.
   *
   * Named erasure boundary. The cells are `java.lang.Double` references in an `Array[AnyRef]`. A
   * `scala.Double` cell would unbox a null to `0.0`.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private[scarlet] def decodeFloat64Elements(batch: ColumnBatch, maxRows: Int): Seq[Double] =
    val column = float64(batch)
    val rows = decodedLength(batch, maxRows)
    if (Validity.livePresent(column.validity, rows)) then decodeFloat64s(batch, maxRows)
    else
      ColumnMetrics.decoded(rows)
      val boxed = Array.tabulate[AnyRef](rows)(row => doubleRef(column, row))
      ArraySeq.unsafeWrapArray(boxed).asInstanceOf[Seq[Double]]

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def doubleRef(column: Float64Column, row: Int): java.lang.Double =
    if (column.isValid(row)) java.lang.Double.valueOf(column.values(row)) else null

  def decodeBools(batch: ColumnBatch): Seq[Boolean] = decodeBools(batch, batch.length)

  def decodeBools(batch: ColumnBatch, maxRows: Int): Seq[Boolean] =
    val column = bool(batch)
    val rows = decodedLength(batch, maxRows)
    ColumnMetrics.decoded(rows)
    ArraySeq.unsafeWrapArray(
      Array.tabulate[Boolean](rows) { row =>
        require(column.isValid(row), s"null Bool at row $row")
        column.values(row) != 0
      },
    )

  /** An empty cell as a `Dataset[String]` element. */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def stringElement(cell: Option[String]): String =
    cell match
      case Some(text) => text
      case None => null

  /** A `Dataset[String]` element that is an empty cell. */
  @SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.Equals"))
  def isAbsent(text: String): Boolean = text eq null

  def decodeStrings(batch: ColumnBatch): Seq[String] = decodeStrings(batch, batch.length)

  def decodeStrings(batch: ColumnBatch, maxRows: Int): Seq[String] =
    val column = utf8(batch)
    val rows = decodedLength(batch, maxRows)
    ColumnMetrics.decoded(rows)
    Seq.tabulate(rows) { row =>
      if (column.isValid(row)) then column.dictionary(column.codes(row))
      else stringElement(None)
    }

  /**
   * Reads a string-int batch. A clear key bit is a null string. Code `0` with the bit set is the
   * dictionary string, often `""`. A clear value bit is a null int, not the stored zero. A prefix
   * checks only the rows it returns.
   */
  def decodeStringPairs(batch: ColumnBatch): Seq[(String, Int)] =
    decodeStringPairs(batch, batch.length)

  def decodeStringPairs(batch: ColumnBatch, maxRows: Int): Seq[(String, Int)] =
    val (keys, values) = stringPair(batch)
    val rows = decodedLength(batch, maxRows)
    ColumnMetrics.decoded(rows)
    Seq.tabulate(rows)(row => erasedStringInt(stringKey(keys, row), intRef(values, row)))

  /**
   * Reads `rows(0 until count)` of a string-int batch. A clear key bit is a null string. A clear
   * value bit is a null int, the same rule as the dense decoder. A clear bit on a row the index
   * does not name is not read. `count` is the live prefix. Slots at `count` and beyond are not
   * decoded.
   */
  def decodeStringPairs(batch: ColumnBatch, rows: Array[Int], count: Int): Seq[(String, Int)] =
    val (keys, values) = stringPair(batch)
    val live = selectionCount(rows, count)
    ColumnMetrics.decoded(live)
    Seq.tabulate(live) { slot =>
      val row = rows(slot)
      erasedStringInt(stringKey(keys, row), intRef(values, row))
    }

  def decodeIntPairs(batch: ColumnBatch): Seq[(Int, Int)] = decodeIntPairs(batch, batch.length)

  /**
   * Reads an int-pair batch. A clear bit is an error: the decoded `Int` would otherwise be the
   * stored zero, or a null that only a sort is allowed to keep. A prefix checks only the rows it
   * returns.
   */
  def decodeIntPairs(batch: ColumnBatch, maxRows: Int): Seq[(Int, Int)] =
    val (left, right) = intPair(batch)
    val rows = decodedLength(batch, maxRows)
    ColumnMetrics.decoded(rows)
    Seq.tabulate(rows) { row =>
      if (!left.isValid(row) || !right.isValid(row)) then
        throw new ColumnarFallback(s"null Int32 pair at row $row")
      (left.values(row), right.values(row))
    }

  /**
   * Reads `rows(0 until count)` of an int-pair batch. A clear bit on a selected row is an error,
   * the same rule as the dense decoder. A clear bit on any other row is not read. `count` is the
   * live prefix. Slots at `count` and beyond are not decoded.
   */
  def decodeIntPairs(batch: ColumnBatch, rows: Array[Int], count: Int): Seq[(Int, Int)] =
    val (left, right) = intPair(batch)
    val live = selectionCount(rows, count)
    ColumnMetrics.decoded(live)
    Seq.tabulate(live) { slot =>
      val row = rows(slot)
      if (!left.isValid(row) || !right.isValid(row)) then
        throw new ColumnarFallback(s"null Int32 pair at row $row")
      (left.values(row), right.values(row))
    }

  /**
   * Reads an int-pair batch and keeps a clear key or value bit as a null `Int`. A fully present
   * batch still decodes to the stored ints. This matches [[decodeLongPairs]]. [[decodeIntPairs]]
   * rejects a clear bit. A sort of int pairs is the caller that keeps those nulls.
   */
  private[scarlet] def decodeIntPairsPreservingAbsence(
      batch: ColumnBatch,
      maxRows: Int,
  ): Seq[(Int, Int)] =
    val (left, right) = intPair(batch)
    val rows = decodedLength(batch, maxRows)
    ColumnMetrics.decoded(rows)
    Seq.tabulate(rows)(row => erasedIntPair(intRef(left, row), intRef(right, row)))

  /**
   * Boxed `(Long, Long)` pairs. A null component stays absent. `productElement` does not unbox, so
   * a null is not stored as `0`. This does not call [[ColumnMetrics.primitiveEncode]].
   */
  private[scarlet] def longPairs(values: Iterable[(Long, Long)]): ColumnBatch =
    fillLongPairs(values)

  /**
   * One `Int64` column from boxed long pairs. `ordinal` 0 reads the key and 1 the value. The other
   * component is not read. The argument is a `Product` so the read is `productElement`, not a
   * `Tuple2` cast. A null stays absent. This does not call [[ColumnMetrics.primitiveEncode]] and
   * does not use [[longs]], which would unbox a null.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private[scarlet] def longPairSide(values: Iterable[Product], ordinal: Int): ColumnBatch =
    val count = values.size
    val filled = new Array[Long](count)
    val rows = PairRow.iterator(values)
    var row = 0
    var absent = Option.empty[Array[Boolean]]
    while (row < count) {
      val pair = PairRow.read(rows.next())
      absent = writeLongComponent(pair, ordinal, filled, absent, count, row)
      row += 1
    }
    batch(Int64Column.of(filled, componentValidity(absent, count), count))

  def decodeLongPairs(batch: ColumnBatch): Seq[(Long, Long)] =
    decodeLongPairs(batch, batch.length)

  /**
   * Reads a long-pair batch. A clear bit is a null `Long`, including a null value left by
   * `reduceByKey`. This does not call [[decodeIntPairs]]. A clear key bit is also a null, so a
   * source that classified from a later present pair can round-trip.
   */
  def decodeLongPairs(batch: ColumnBatch, maxRows: Int): Seq[(Long, Long)] =
    val (left, right) = longPair(batch)
    val rows = decodedLength(batch, maxRows)
    ColumnMetrics.decoded(rows)
    Seq.tabulate(rows)(row => erasedLongPair(longRef(left, row), longRef(right, row)))

  /**
   * Reads `rows(0 until count)` of a long-pair batch. A clear bit is a null `Long`, the same rule
   * as [[decodeLongPairs]]. [[decodeIntPairs]] rejects a clear bit and is not this decoder. A
   * clear bit on a row the index does not name is not read. `count` is the live prefix. Slots at
   * `count` and beyond are not decoded.
   */
  def decodeLongPairs(batch: ColumnBatch, rows: Array[Int], count: Int): Seq[(Long, Long)] =
    val (left, right) = longPair(batch)
    val live = selectionCount(rows, count)
    ColumnMetrics.decoded(live)
    Seq.tabulate(live) { slot =>
      val row = rows(slot)
      erasedLongPair(longRef(left, row), longRef(right, row))
    }

  /** `(Long, Int)` counts. Both columns are live. A null key was dropped before publish. */
  def decodeLongCounts(batch: ColumnBatch): Seq[(Long, Int)] =
    decodeLongCounts(batch, batch.length)

  def decodeLongCounts(batch: ColumnBatch, maxRows: Int): Seq[(Long, Int)] =
    val (keys, counts) = longCount(batch)
    require(
      keys.length == batch.length && counts.length == batch.length,
      "count columns disagree on length",
    )
    val rows = decodedLength(batch, maxRows)
    if (rows == batch.length) then
      requireLive(keys)
      requireLive(counts)
    else
      requireLivePrefix(keys, rows)
      requireLivePrefix(counts, rows)
    ColumnMetrics.decoded(rows)
    Seq.tabulate(rows)(row => (keys.values(row), counts.values(row)))

  /**
   * `(Int, Int, Long)` count-sums. A null key was dropped before publish. The count narrows to
   * `Int` with the two's-complement wrap the count-sum contract documents; the sum is a `Long`.
   */
  def decodeCountSums(batch: ColumnBatch, maxRows: Int): Seq[(Int, Int, Long)] =
    val live = math.min(math.max(maxRows, 0), batch.length)
    if (live == 0) then Seq.empty
    else
      val keys = ColumnHash.int32At(batch, 0)
      val counts = ColumnHash.int64At(batch, 1)
      val sums = ColumnHash.int64At(batch, 2)
      ColumnMetrics.decoded(live)
      Seq.tabulate(live) { row =>
        (keys.values(row), counts.values(row).toInt, sums.values(row))
      }

  /**
   * `(Long, Int, Long)` count-sums. A null key was dropped before publish. The count narrows to
   * `Int` with the two's-complement wrap the count-sum contract documents; the sum is a `Long`.
   */
  def decodeLongCountSums(batch: ColumnBatch, maxRows: Int): Seq[(Long, Int, Long)] =
    val live = math.min(math.max(maxRows, 0), batch.length)
    if (live == 0) then Seq.empty
    else
      val keys = ColumnHash.int64At(batch, 0)
      val counts = ColumnHash.int64At(batch, 1)
      val sums = ColumnHash.int64At(batch, 2)
      ColumnMetrics.decoded(live)
      Seq.tabulate(live) { row =>
        (keys.values(row), counts.values(row).toInt, sums.values(row))
      }

  /**
   * `(String, Int, Long)` count-sums. A null key was dropped before publish. The count narrows to
   * `Int` with the two's-complement wrap the count-sum contract documents; the sum is a `Long`.
   */
  def decodeStringCountSums(batch: ColumnBatch, maxRows: Int): Seq[(String, Int, Long)] =
    val live = math.min(math.max(maxRows, 0), batch.length)
    if (live == 0) then Seq.empty
    else
      val keys = ColumnKernel.asUtf8(ColumnKernel.columnAt(batch, 0), 0)
      val counts = ColumnHash.int64At(batch, 1)
      val sums = ColumnHash.int64At(batch, 2)
      ColumnMetrics.decoded(live)
      Seq.tabulate(live) { row =>
        (keys.dictionary(keys.codes(row)), counts.values(row).toInt, sums.values(row))
      }

  /**
   * A null join int is an error, not stored zero. A prefix checks only returned rows. Spare
   * capacity past `length` is ignored.
   */
  def decodeIntTriples(batch: ColumnBatch): Seq[(Int, (Int, Int))] =
    decodeIntTriples(batch, batch.length)

  def decodeIntTriples(batch: ColumnBatch, maxRows: Int): Seq[(Int, (Int, Int))] =
    batch.columns match
      case Seq(keys: Int32Column, build: Int32Column, probe: Int32Column) =>
        require(
          keys.length == batch.length && build.length == batch.length && probe.length == batch.length,
          "join columns disagree on length",
        )
        val rows = decodedLength(batch, maxRows)
        if (rows == batch.length) then
          requireLive(keys)
          requireLive(build)
          requireLive(probe)
        else
          requireLivePrefix(keys, rows)
          requireLivePrefix(build, rows)
          requireLivePrefix(probe, rows)
        ColumnMetrics.decoded(rows)
        Seq.tabulate(rows) { row =>
          (keys.values(row), (build.values(row), probe.values(row)))
        }
      case _ =>
        throw new IllegalArgumentException(
          s"join output is not three Int32 columns: ${batch.schema}",
        )

  /**
   * Reads `rows(0 until count)`. A clear bit on a selected row is an error, same as the dense
   * decoder. Any other clear bit is not read. Slots at `count` and beyond are not decoded.
   */
  def decodeIntTriples(
      batch: ColumnBatch,
      rows: Array[Int],
      count: Int,
  ): Seq[(Int, (Int, Int))] =
    batch.columns match
      case Seq(keys: Int32Column, build: Int32Column, probe: Int32Column) =>
        require(
          keys.length == batch.length && build.length == batch.length &&
            probe.length == batch.length,
          "join columns disagree on length",
        )
        val live = selectionCount(rows, count)
        ColumnMetrics.decoded(live)
        Seq.tabulate(live) { slot =>
          val row = rows(slot)
          if (!keys.isValid(row) || !build.isValid(row) || !probe.isValid(row)) then
            throw new IllegalArgumentException(s"null join value at row $row")
          (keys.values(row), (build.values(row), probe.values(row)))
        }
      case _ =>
        throw new IllegalArgumentException(
          s"join output is not three Int32 columns: ${batch.schema}",
        )

  /**
   * Keeps a clear bit as a null `Int`. [[decodeIntTriples]] rejects one. A triple map keeps those
   * nulls. A whole-row filter drops them before decode. A present cell stays the stored int.
   */
  private[scarlet] def decodeIntTriplesPreservingAbsence(
      batch: ColumnBatch,
  ): Seq[(Int, (Int, Int))] =
    decodeIntTriplesPreservingAbsence(batch, batch.length)

  private[scarlet] def decodeIntTriplesPreservingAbsence(
      batch: ColumnBatch,
      maxRows: Int,
  ): Seq[(Int, (Int, Int))] =
    batch.columns match
      case Seq(keys: Int32Column, left: Int32Column, right: Int32Column) =>
        require(
          keys.length == batch.length && left.length == batch.length && right.length == batch.length,
          "join columns disagree on length",
        )
        val rows = decodedLength(batch, maxRows)
        ColumnMetrics.decoded(rows)
        Seq.tabulate(rows) { row =>
          erasedIntTriple(intRef(keys, row), intRef(left, row), intRef(right, row))
        }
      case _ =>
        throw new IllegalArgumentException(
          s"join output is not three Int32 columns: ${batch.schema}",
        )

  /**
   * Long-key join rows are `(key, left, right)`. A null stays an error: the decoded `Long` would
   * otherwise be the stored zero. A full decode checks live bits by word; a prefix decode checks
   * only the rows it returns. Spare capacity past `length` is ignored. This does not call
   * [[decodeIntTriples]].
   */
  def decodeLongTriples(batch: ColumnBatch): Seq[(Long, (Long, Long))] =
    decodeLongTriples(batch, batch.length)

  def decodeLongTriples(batch: ColumnBatch, maxRows: Int): Seq[(Long, (Long, Long))] =
    batch.columns match
      case Seq(keys: Int64Column, left: Int64Column, right: Int64Column) =>
        require(
          keys.length == batch.length && left.length == batch.length && right.length == batch.length,
          "join columns disagree on length",
        )
        val rows = decodedLength(batch, maxRows)
        if (rows == batch.length) then
          requireLive(keys)
          requireLive(left)
          requireLive(right)
        else
          requireLivePrefix(keys, rows)
          requireLivePrefix(left, rows)
          requireLivePrefix(right, rows)
        ColumnMetrics.decoded(rows)
        Seq.tabulate(rows) { row =>
          (keys.values(row), (left.values(row), right.values(row)))
        }
      case _ =>
        throw new IllegalArgumentException(
          s"join output is not three Int64 columns: ${batch.schema}",
        )

  /**
   * Reads a long-triple batch and keeps a clear bit as a null `Long`. A fully present batch still
   * decodes to the stored longs. [[decodeLongTriples]] rejects a clear bit. A clear validity bit
   * is a null value, not an absence bit.
   */
  private[scarlet] def decodeLongTriplesPreservingAbsence(
      batch: ColumnBatch,
  ): Seq[(Long, (Long, Long))] =
    decodeLongTriplesPreservingAbsence(batch, batch.length)

  private[scarlet] def decodeLongTriplesPreservingAbsence(
      batch: ColumnBatch,
      maxRows: Int,
  ): Seq[(Long, (Long, Long))] =
    batch.columns match
      case Seq(keys: Int64Column, left: Int64Column, right: Int64Column) =>
        require(
          keys.length == batch.length && left.length == batch.length && right.length == batch.length,
          "join columns disagree on length",
        )
        val rows = decodedLength(batch, maxRows)
        ColumnMetrics.decoded(rows)
        Seq.tabulate(rows) { row =>
          erasedLongTriple(longRef(keys, row), longRef(left, row), longRef(right, row))
        }
      case _ =>
        throw new IllegalArgumentException(
          s"join output is not three Int64 columns: ${batch.schema}",
        )

  /**
   * String-key join rows are `(key, left, right)`. A clear bit is an error. A clear value would
   * decode as zero. [[decodeStringJoinKeepingNulls]] keeps that bit as a null int. A clear key bit
   * is still an error. A fully present batch decodes to the same strings and ints.
   */
  def decodeStringJoin(batch: ColumnBatch): Seq[(String, (Int, Int))] =
    decodeStringJoin(batch, batch.length)

  private[scarlet] def decodeStringJoinKeepingNulls(
      batch: ColumnBatch,
      maxRows: Int,
  ): Seq[(String, (Int, Int))] =
    decodeStringJoin(batch, maxRows, preserveValues = true)

  def decodeStringJoin(
      batch: ColumnBatch,
      maxRows: Int,
      preserveValues: Boolean = false,
  ): Seq[(String, (Int, Int))] =
    batch.columns match
      case Seq(keys: DictUtf8Column, left: Int32Column, right: Int32Column) =>
        require(
          keys.length == batch.length && left.length == batch.length && right.length == batch.length,
          "join columns disagree on length",
        )
        val rows = decodedLength(batch, maxRows)
        if (rows == batch.length) then requireLive(keys)
        else requireLivePrefix(keys, rows)
        if (!preserveValues) then
          if (rows == batch.length) then
            requireLive(left)
            requireLive(right)
          else
            requireLivePrefix(left, rows)
            requireLivePrefix(right, rows)
        ColumnMetrics.decoded(rows)
        Seq.tabulate(rows) { row =>
          erasedStringJoin(
            keys.dictionary(keys.codes(row)),
            intRef(left, row),
            intRef(right, row),
          )
        }
      case _ =>
        throw new IllegalArgumentException(
          s"join output is not Utf8Dict and two Int32 columns: ${batch.schema}",
        )

  /**
   * Outer-join rows are `(key, left, right)`. `absent` names the value column wrapped in `Option`.
   * [[AbsentSide.Left]] returns `(key, (Option[Int], Int))`. [[AbsentSide.Right]] returns
   * `(key, (Int, Option[Int]))`. [[AbsentSide.Both]] returns `(key, (Option[Int], Option[Int]))`.
   * An absence bit on an optional column is `None`. A clear bit on the key, or on a column that is
   * not optional, stays null. A clear bit on an optional column is `Some(null)`. [[optionalInt]]
   * is the only `Option` construction. `maxRows` limits the prefix the same way as
   * [[decodeIntTriples]].
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  def decodeOuter(batch: ColumnBatch, absent: AbsentSide): Seq[Any] =
    decodeOuter(batch, absent, batch.length)

  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  def decodeOuter(batch: ColumnBatch, absent: AbsentSide, maxRows: Int): Seq[Any] =
    batch.columns match
      case Seq(keys: Int32Column, left: Int32Column, right: Int32Column) =>
        require(
          keys.length == batch.length && left.length == batch.length && right.length == batch.length,
          "outer join columns disagree on length",
        )
        val rows = decodedLength(batch, maxRows)
        ColumnMetrics.decoded(rows)
        absent match
          case AbsentSide.Both =>
            Seq.tabulate(rows) { row =>
              (presentInt(keys, row), (optionalInt(left, row), optionalInt(right, row)))
            }
          case AbsentSide.Left =>
            Seq.tabulate(rows) { row =>
              (presentInt(keys, row), (optionalInt(left, row), presentInt(right, row)))
            }
          case AbsentSide.Right =>
            Seq.tabulate(rows) { row =>
              (presentInt(keys, row), (presentInt(left, row), optionalInt(right, row)))
            }
      case _ =>
        throw new IllegalArgumentException(
          s"outer join output is not three Int32 columns: ${batch.schema}",
        )

  /**
   * Absence is `None` even at payload `0`. A set bit is `Some` of the stored int. A clear bit with
   * no absence mark is `Some(null)`. The `Some` payload stays `java.lang.Integer`. A `scala.Int`
   * payload unboxes that null to `0`. This is the only `Option` site.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def optionalInt(column: Int32Column, row: Int): Option[java.lang.Integer] =
    if (column.isAbsent(row)) then None
    else if (column.isValid(row)) then Some(java.lang.Integer.valueOf(column.values(row)))
    else Some(null: java.lang.Integer)

  /** A clear bit stays null. A set bit is the stored `Int`. */
  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.Null"))
  private def presentInt(column: Int32Column, row: Int): Any =
    if (column.isValid(row)) then column.values(row) else null
