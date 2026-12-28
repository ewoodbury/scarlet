package com.ewoodbury.scarlet.execution

import scala.collection.immutable.ArraySeq

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.Partition

/**
 * Encodes source partitions into column batches.
 *
 * Named erasure boundary, shared with [[Executor]]. Classification already selected the element
 * type from the first cell (or a declared descriptor). An owned array holder is copied. Any other
 * partition is checked cell by cell: a later value that does not match throws [[ColumnarFallback]]
 * so [[Executor.act]] can use the row path. A classify-time scan of every `Unknown` source would
 * refuse earlier, but it would not cover a declared descriptor, an intermediate boxed partition,
 * or the pair encoders, and it would have to repeat the null and string-pair walking
 * [[ScanLowering]] already does.
 */
private[execution] object SourceEncode:

  /** Copies an owned array holder when present, otherwise runs the checked boxed encoder. */
  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.AsInstanceOf"))
  private def encodeOwned(
      partitions: Seq[Partition[?]],
      owned: Any => Option[ColumnBatch],
      checked: Iterable[Any] => ColumnBatch,
  ): Vector[ColumnBatch] =
    partitions.map { partition =>
      owned(partition.data).getOrElse(checked(partition.data.asInstanceOf[Iterable[Any]]))
    }.toVector

  private[execution] def encodeFloats(partitions: Seq[Partition[?]]): Vector[ColumnBatch] =
    import com.ewoodbury.scarlet.core.internal.DoubleArrays
    encodeOwned(
      partitions,
      {
        case holder: DoubleArrays => Some(BatchCodec.copiedFloat64s(holder.values)); case _ => None
      },
      checkedDoubles,
    )

  private[execution] def encodeLongs(partitions: Seq[Partition[?]]): Vector[ColumnBatch] =
    import com.ewoodbury.scarlet.core.internal.LongArrays
    encodeOwned(
      partitions,
      { case holder: LongArrays => Some(BatchCodec.copiedLongs(holder.values)); case _ => None },
      checkedLongs,
    )

  /**
   * Long scan under `distinct`. An owned array has no null. A boxed cell keeps a null as a clear
   * bit, so `0L` stays a value. Other operators still use [[encodeLongs]], which unboxes.
   */
  private[execution] def encodeNullableLongs(partitions: Seq[Partition[?]]): Vector[ColumnBatch] =
    import com.ewoodbury.scarlet.core.internal.LongArrays
    encodeOwned(
      partitions,
      { case holder: LongArrays => Some(BatchCodec.copiedLongs(holder.values)); case _ => None },
      nullableLongs,
    )

  /**
   * Double scan under `distinct`. An owned array has no null. A boxed cell keeps a null as a clear
   * bit. `-0.0` stays `-0.0` in the column; the kernel canonicalises it. Other operators still use
   * [[encodeFloats]], which unboxes.
   */
  private[execution] def encodeNullableDoubles(
      partitions: Seq[Partition[?]],
  ): Vector[ColumnBatch] =
    import com.ewoodbury.scarlet.core.internal.DoubleArrays
    encodeOwned(
      partitions,
      {
        case holder: DoubleArrays => Some(BatchCodec.copiedFloat64s(holder.values)); case _ => None
      },
      nullableDoubles,
    )

  /**
   * Builds one nullable column in a single pass: the primitive buffer and a presence array, no
   * `Option` per cell. A fully present buffer takes the dense builder; a null row takes the
   * validity-packed column. A later cell of the wrong kind rejects with [[ColumnarFallback]].
   */
  @SuppressWarnings(
    Array("org.wartremover.warts.Any", "org.wartremover.warts.Null", "org.wartremover.warts.Var"),
  )
  private def nullableLongs(values: Iterable[Any]): ColumnBatch =
    val cells = values.toArray
    val buffer = new Array[Long](cells.length)
    val present = new Array[Boolean](cells.length)
    var allPresent = true
    var row = 0
    while (row < cells.length) {
      cells(row) match
        case null => allPresent = false
        case value: Long =>
          buffer(row) = value
          present(row) = true
        case other => rejectCell("long", "a Long", other)
      row += 1
    }
    if (allPresent) then BatchCodec.fromFilledLongs(buffer)
    else
      val column = Int64Column.of(buffer, Validity.packed(present), buffer.length)
      new ColumnBatch(Vector(LogicalType.Int64), Vector(column), buffer.length)

  @SuppressWarnings(
    Array("org.wartremover.warts.Any", "org.wartremover.warts.Null", "org.wartremover.warts.Var"),
  )
  private def nullableDoubles(values: Iterable[Any]): ColumnBatch =
    val cells = values.toArray
    val buffer = new Array[Double](cells.length)
    val present = new Array[Boolean](cells.length)
    var allPresent = true
    var row = 0
    while (row < cells.length) {
      cells(row) match
        case null => allPresent = false
        case value: Double =>
          buffer(row) = value
          present(row) = true
        case other => rejectCell("double", "a Double", other)
      row += 1
    }
    if (allPresent) then BatchCodec.fromFilledFloat64s(buffer)
    else
      val column = Float64Column.of(buffer, Validity.packed(present), buffer.length)
      new ColumnBatch(Vector(LogicalType.Float64), Vector(column), buffer.length)

  @SuppressWarnings(
    Array("org.wartremover.warts.Any", "org.wartremover.warts.Null", "org.wartremover.warts.Var"),
  )
  private def nullableFloat32s(values: Iterable[Any]): ColumnBatch =
    val cells = values.toArray
    val buffer = new Array[Float](cells.length)
    val present = new Array[Boolean](cells.length)
    var allPresent = true
    var row = 0
    while (row < cells.length) {
      cells(row) match
        case null => allPresent = false
        case value: Float =>
          buffer(row) = value
          present(row) = true
        case other => rejectCell("float", "a Float", other)
      row += 1
    }
    if (allPresent) then Float32Codec.fromFilled(buffer)
    else
      val column = Float32Column.of(buffer, Validity.packed(present), buffer.length)
      new ColumnBatch(Vector(LogicalType.Float32), Vector(column), buffer.length)

  private[execution] def encodeFloat32s(partitions: Seq[Partition[?]]): Vector[ColumnBatch] =
    import com.ewoodbury.scarlet.core.internal.FloatArrays
    encodeOwned(
      partitions,
      { case holder: FloatArrays => Some(Float32Codec.copied(holder.values)); case _ => None },
      checkedFloats,
    )

  /**
   * Float scan under `distinct`. An owned array has no null. A boxed cell keeps a null as a clear
   * bit. `-0.0f` stays `-0.0f` in the column; the kernel canonicalises it. Other operators still
   * use [[encodeFloat32s]], which unboxes.
   */
  private[execution] def encodeNullableFloat32s(
      partitions: Seq[Partition[?]],
  ): Vector[ColumnBatch] =
    import com.ewoodbury.scarlet.core.internal.FloatArrays
    encodeOwned(
      partitions,
      { case holder: FloatArrays => Some(Float32Codec.copied(holder.values)); case _ => None },
      nullableFloat32s,
    )

  private[execution] def encodeBools(partitions: Seq[Partition[?]]): Vector[ColumnBatch] =
    import com.ewoodbury.scarlet.core.internal.BoolArrays
    encodeOwned(
      partitions,
      { case holder: BoolArrays => Some(BatchCodec.copiedBools(holder.values)); case _ => None },
      checkedBools,
    )

  private[execution] def encodeInts(partitions: Seq[Partition[?]]): Vector[ColumnBatch] =
    import com.ewoodbury.scarlet.core.internal.IntArrays
    encodeOwned(
      partitions,
      { case holder: IntArrays => Some(BatchCodec.copiedInts(holder.values)); case _ => None },
      checkedInts,
    )

  /**
   * Encode the ordinals [[ColumnUse]] demanded. `{0}` wraps keys and `{1}` wraps values, each as
   * one `Int32` column at index 0. Any other set, including `{0, 1}`, keeps both columns. A boxed
   * partition keeps a null component absent and does not call `primitiveEncode`. An owned array
   * has no nulls and is wrapped without copying, one `primitiveEncode` note per partition. A
   * singleton demand does not read the other component.
   */
  private[execution] def encodePairs(
      partitions: Seq[Partition[?]],
      ordinals: Set[Int],
  ): Vector[ColumnBatch] =
    if (ordinals.size == 1 && ordinals.contains(0)) then encodeOneSide(partitions, key = true)
    else if (ordinals.size == 1 && ordinals.contains(1)) then
      encodeOneSide(partitions, key = false)
    else encodePairPartitions(partitions, rows => BatchCodec.intPairsPreservingAbsence(rows))

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def encodeOneSide(partitions: Seq[Partition[?]], key: Boolean): Vector[ColumnBatch] =
    import com.ewoodbury.scarlet.core.internal.IntPairArrays

    partitions.map { partition =>
      partition.data match
        case pairs: IntPairArrays =>
          val column = if (key) then pairs.keys else pairs.values
          BatchCodec.wrappedInts(column)
        case other =>
          // Named erasure boundary. Classification already selected `(Int, Int)` elements.
          // The encoder requires a `Tuple2`. `productElement` keeps a null component absent
          // and does not read the other component.
          val ordinal = if (key) then 0 else 1
          IntPairEncode.side(other.asInstanceOf[Iterable[Product]], ordinal)
    }.toVector

  /**
   * Encode the ordinals [[ColumnUse]] demanded. `{0}` copies keys and `{1}` copies values, each as
   * one `Int64` column at index 0. Any other set, including `{0, 1}`, keeps both columns. A boxed
   * one-side encode keeps a null and does not read the other component. Sort and join demand both
   * columns, so they still copy both. A folded long `reduceByKey` of owned arrays uses
   * [[shareOwnedLongPairs]] and does not call this.
   */
  private[execution] def encodeLongPairs(
      partitions: Seq[Partition[?]],
      ordinals: Set[Int],
  ): Vector[ColumnBatch] =
    if (ordinals.size == 1 && ordinals.contains(0)) then encodeLongSide(partitions, key = true)
    else if (ordinals.size == 1 && ordinals.contains(1)) then
      encodeLongSide(partitions, key = false)
    else encodeLongPairPartitions(partitions)

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def encodeLongSide(partitions: Seq[Partition[?]], key: Boolean): Vector[ColumnBatch] =
    import com.ewoodbury.scarlet.core.internal.LongPairArrays

    partitions.map { partition =>
      partition.data match
        case pairs: LongPairArrays =>
          val column = if (key) then pairs.keys else pairs.values
          BatchCodec.copiedLongs(column)
        case other =>
          // Named erasure boundary. Classification already selected long-pair elements.
          // The encoder requires a `Tuple2`. `productElement` does not read the other
          // component.
          val ordinal = if (key) then 0 else 1
          BatchCodec.longPairSide(other.asInstanceOf[Iterable[Product]], ordinal)
    }.toVector

  /**
   * One batch per partition, in partition order. Two or more partitions run on the morsel pool. A
   * single partition, and a pool width of one, stay on the caller. The copy itself does not depend
   * on the pool; scheduling it is what keeps the scan off one thread when the action is wide.
   */
  private def encodeLongPairPartitions(partitions: Seq[Partition[?]]): Vector[ColumnBatch] =
    val parts = partitions.toVector
    val workers = PhysicalPlanner.parallelism
    if (parts.length <= 1 || workers <= 1) then parts.map(encodeOneLongPartition)
    else MorselScheduler.map(parts, workers)((_, partition) => encodeOneLongPartition(partition))

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def encodeOneLongPartition(partition: Partition[?]): ColumnBatch =
    import com.ewoodbury.scarlet.core.internal.LongPairArrays

    partition.data match
      case pairs: LongPairArrays => BatchCodec.copiedLongPairs(pairs.keys, pairs.values)
      case other =>
        // Named erasure boundary. Classification already selected `(Long, Long)` elements.
        BatchCodec.longPairs(other.asInstanceOf[Iterable[(Long, Long)]])

  /**
   * One batch per owned long-pair partition, in partition order, sharing the partition arrays.
   *
   * `None` when any partition is boxed. Those rows can hold a null, and the encoder is what
   * records it. An owned array has no nulls. The batch borrows the arrays for the fold and is not
   * a published result: the reduce writes new output arrays and does not mutate these. Two
   * half-million-row copies are larger than a G1 region, and scheduling them on the pool made the
   * four-thread scan slower than the copy.
   */
  private[execution] def shareOwnedLongPairs(
      partitions: Seq[Partition[?]],
  ): Option[Vector[ColumnBatch]] =
    import com.ewoodbury.scarlet.core.internal.LongPairArrays

    def shareOne(pairs: LongPairArrays): ColumnBatch =
      val rows = pairs.keys.length
      new ColumnBatch(
        Vector(LogicalType.Int64, LogicalType.Int64),
        Vector(
          Int64Column.of(pairs.keys, Validity.allValid(rows), rows),
          Int64Column.of(pairs.values, Validity.allValid(rows), rows),
        ),
        rows,
      )

    val shared = partitions.foldLeft(Option(List.empty[ColumnBatch])) { (acc, partition) =>
      (acc, partition.data) match
        case (Some(built), pairs: LongPairArrays) => Some(shareOne(pairs) :: built)
        case _ => None
    }
    shared.map(built => built.reverse.toVector)

  /**
   * Pair encode for grouped sum. Both columns are kept, including when a caller demanded one
   * ordinal. [[BatchCodec.intPairsPreservingAbsence]] keeps a null component absent. An owned pair
   * array has no nulls and is wrapped without copying: the kernels read a batch and never write
   * its arrays, so the batch shares the collection's arrays. The normal boxed scan uses that same
   * encoder.
   */
  private[execution] def encodeGroupedPairs(partitions: Seq[Partition[?]]): Vector[ColumnBatch] =
    encodePairPartitions(partitions, rows => BatchCodec.intPairsPreservingAbsence(rows))

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def encodePairPartitions(
      partitions: Seq[Partition[?]],
      encodeBoxed: Iterable[(Int, Int)] => ColumnBatch,
  ): Vector[ColumnBatch] =
    import com.ewoodbury.scarlet.core.internal.IntPairArrays

    partitions.map { partition =>
      partition.data match
        case pairs: IntPairArrays => BatchCodec.wrappedIntPairs(pairs.keys, pairs.values)
        case other =>
          // Named erasure boundary. Classification already selected `(Int, Int)` elements.
          encodeBoxed(other.asInstanceOf[Iterable[(Int, Int)]])
    }.toVector

  /**
   * An owned [[com.ewoodbury.scarlet.core.internal.StringArrays]] has no nulls. It is
   * dictionary-coded with [[BatchCodec.allValidStrings]]. Any other partition stays on
   * [[BatchCodec.strings]], which still packs a presence bitmap.
   */
  private[execution] def encodeStrings(partitions: Seq[Partition[?]]): Vector[ColumnBatch] =
    import com.ewoodbury.scarlet.core.internal.StringArrays
    encodeOwned(
      partitions,
      {
        case holder: StringArrays => Some(BatchCodec.allValidStrings(holder.values));
        case _ => None
      },
      data => BatchCodec.strings(checkedStrings(data)),
    )

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def foundName(found: Any): String =
    found match
      case null => "null"
      case other => other.asInstanceOf[AnyRef].getClass.getName

  private def rejectCell(kind: String, expected: String, found: Any): Nothing =
    throw new ColumnarFallback(s"columnar $kind expected $expected, found ${foundName(found)}")

  /** Takes the `ArraySeq` fast path when offered, otherwise fills one checked array by index. */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Var",
    ),
  )
  private def checked[V: scala.reflect.ClassTag](
      values: Iterable[Any],
      kind: String,
      expected: String,
      fast: PartialFunction[Iterable[Any], ColumnBatch],
      build: Array[V] => ColumnBatch,
  ): ColumnBatch =
    fast.lift(values) match
      case Some(batch) => batch
      case None =>
        val count = values.size
        val filled = new Array[V](count)
        val rows = values.iterator
        var row = 0
        while (row < count) {
          filled(row) = rows.next() match
            case value: V => value
            case other => rejectCell(kind, expected, other)
          row += 1
        }
        build(filled)

  private def checkedInts(values: Iterable[Any]): ColumnBatch =
    checked(
      values,
      "int",
      "an Int",
      { case array: ArraySeq.ofInt => BatchCodec.ints(array) },
      BatchCodec.fromFilledInts,
    )

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Var",
    ),
  )
  private def checkedLongs(values: Iterable[Any]): ColumnBatch =
    checked(
      values,
      "long",
      "a Long",
      { case array: ArraySeq.ofLong => BatchCodec.longs(array) },
      BatchCodec.fromFilledLongs,
    )

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Var",
    ),
  )
  private def checkedDoubles(values: Iterable[Any]): ColumnBatch =
    checked(
      values,
      "double",
      "a Double",
      { case array: ArraySeq.ofDouble => BatchCodec.float64s(array) },
      BatchCodec.fromFilledFloat64s,
    )

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Var",
    ),
  )
  private def checkedFloats(values: Iterable[Any]): ColumnBatch =
    checked(
      values,
      "float",
      "a Float",
      { case array: ArraySeq.ofFloat => Float32Codec.fromIterable(array) },
      Float32Codec.fromFilled,
    )

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Var",
    ),
  )
  private def checkedBools(values: Iterable[Any]): ColumnBatch =
    checked(
      values,
      "bool",
      "a Boolean",
      { case array: ArraySeq.ofBoolean => BatchCodec.bools(array) },
      BatchCodec.fromFilledBools,
    )

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Var",
    ),
  )
  private def checkedStrings(values: Iterable[Any]): Iterable[String] =
    val count = values.size
    val filled = new Array[String](count)
    val rows = values.iterator
    var row = 0
    while (row < count) {
      rows.next() match
        case null => filled(row) = null
        case value: String => filled(row) = value
        case other => rejectCell("string", "a String", other)
      row += 1
    }
    ArraySeq.unsafeWrapArray(filled)
