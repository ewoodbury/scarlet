package com.ewoodbury.scarlet.execution

import scala.collection.immutable.ArraySeq

import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.Partition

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

  private[execution] def encodeFloats(partitions: Seq[Partition[?]]): Vector[ColumnBatch] =
    import com.ewoodbury.scarlet.core.DoubleArrays

    partitions.map { partition =>
      partition.data match
        case owned: DoubleArrays => BatchCodec.copiedFloat64s(owned.values)
        case other => checkedDoubles(other)
    }.toVector

  private[execution] def encodeLongs(partitions: Seq[Partition[?]]): Vector[ColumnBatch] =
    import com.ewoodbury.scarlet.core.LongArrays

    partitions.map { partition =>
      partition.data match
        case owned: LongArrays => BatchCodec.copiedLongs(owned.values)
        case other => checkedLongs(other)
    }.toVector

  /**
   * Long scan under `distinct`. An owned array has no null. A boxed cell keeps a null as a clear
   * bit, so `0L` stays a value. Other operators still use [[encodeLongs]], which unboxes.
   */
  private[execution] def encodeNullableLongs(partitions: Seq[Partition[?]]): Vector[ColumnBatch] =
    import com.ewoodbury.scarlet.core.LongArrays

    partitions.map { partition =>
      partition.data match
        case owned: LongArrays => BatchCodec.copiedLongs(owned.values)
        case other => nullableLongs(other)
    }.toVector

  /**
   * Double scan under `distinct`. An owned array has no null. A boxed cell keeps a null as a clear
   * bit. `-0.0` stays `-0.0` in the column; the kernel canonicalises it. Other operators still use
   * [[encodeFloats]], which unboxes.
   */
  private[execution] def encodeNullableDoubles(
      partitions: Seq[Partition[?]],
  ): Vector[ColumnBatch] =
    import com.ewoodbury.scarlet.core.DoubleArrays

    partitions.map { partition =>
      partition.data match
        case owned: DoubleArrays => BatchCodec.copiedFloat64s(owned.values)
        case other => nullableDoubles(other)
    }.toVector

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def nullableLongs(values: Iterable[Any]): ColumnBatch =
    val cells = Vector.newBuilder[Option[Long]]
    values.iterator.foreach { cell =>
      cell match
        case null => cells += None
        case value: Long => cells += Some(value)
        case other =>
          val found = other.asInstanceOf[AnyRef].getClass.getName
          throw new ColumnarFallback(s"columnar long expected a Long, found $found")
    }
    val built = cells.result()
    if (built.forall(_.isDefined)) then BatchCodec.longs(built.flatten)
    else BatchCodec.nullableLongs(built)

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def nullableDoubles(values: Iterable[Any]): ColumnBatch =
    val cells = Vector.newBuilder[Option[Double]]
    values.iterator.foreach { cell =>
      cell match
        case null => cells += None
        case value: Double => cells += Some(value)
        case other =>
          val found = other.asInstanceOf[AnyRef].getClass.getName
          throw new ColumnarFallback(s"columnar double expected a Double, found $found")
    }
    val built = cells.result()
    if (built.forall(_.isDefined)) then BatchCodec.float64s(built.flatten)
    else BatchCodec.nullableFloat64s(built)

  private[execution] def encodeFloat32s(partitions: Seq[Partition[?]]): Vector[ColumnBatch] =
    import com.ewoodbury.scarlet.core.FloatArrays

    partitions.map { partition =>
      partition.data match
        case owned: FloatArrays => Float32Codec.copied(owned.values)
        case other => checkedFloats(other)
    }.toVector

  /**
   * Float scan under `distinct`. An owned array has no null. A boxed cell keeps a null as a clear
   * bit. `-0.0f` stays `-0.0f` in the column; the kernel canonicalises it. Other operators still
   * use [[encodeFloat32s]], which unboxes.
   */
  private[execution] def encodeNullableFloat32s(
      partitions: Seq[Partition[?]],
  ): Vector[ColumnBatch] =
    import com.ewoodbury.scarlet.core.FloatArrays

    partitions.map { partition =>
      partition.data match
        case owned: FloatArrays => Float32Codec.copied(owned.values)
        case other => nullableFloat32s(other)
    }.toVector

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def nullableFloat32s(values: Iterable[Any]): ColumnBatch =
    val cells = Vector.newBuilder[Option[Float]]
    values.iterator.foreach { cell =>
      cell match
        case null => cells += None
        case value: Float => cells += Some(value)
        case other =>
          val found = other.asInstanceOf[AnyRef].getClass.getName
          throw new ColumnarFallback(s"columnar float expected a Float, found $found")
    }
    val built = cells.result()
    if (built.forall(_.isDefined)) then Float32Codec.fromIterable(built.flatten)
    else Float32Codec.fromNullable(built)

  private[execution] def encodeBools(partitions: Seq[Partition[?]]): Vector[ColumnBatch] =
    import com.ewoodbury.scarlet.core.BoolArrays

    partitions.map { partition =>
      partition.data match
        case owned: BoolArrays => BatchCodec.copiedBools(owned.values)
        case other => checkedBools(other)
    }.toVector

  private[execution] def encodeInts(partitions: Seq[Partition[?]]): Vector[ColumnBatch] =
    import com.ewoodbury.scarlet.core.IntArrays

    partitions.map { partition =>
      partition.data match
        case owned: IntArrays => BatchCodec.copiedInts(owned.values)
        case other => checkedInts(other)
    }.toVector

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
    import com.ewoodbury.scarlet.core.IntPairArrays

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
    import com.ewoodbury.scarlet.core.LongPairArrays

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
    import com.ewoodbury.scarlet.core.LongPairArrays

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
    import com.ewoodbury.scarlet.core.LongPairArrays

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
    import com.ewoodbury.scarlet.core.IntPairArrays

    partitions.map { partition =>
      partition.data match
        case pairs: IntPairArrays => BatchCodec.wrappedIntPairs(pairs.keys, pairs.values)
        case other =>
          // Named erasure boundary. Classification already selected `(Int, Int)` elements.
          encodeBoxed(other.asInstanceOf[Iterable[(Int, Int)]])
    }.toVector

  /**
   * An owned [[com.ewoodbury.scarlet.core.StringArrays]] has no nulls. It is dictionary-coded with
   * [[BatchCodec.allValidStrings]]. Any other partition stays on [[BatchCodec.strings]], which
   * still packs a presence bitmap.
   */
  private[execution] def encodeStrings(partitions: Seq[Partition[?]]): Vector[ColumnBatch] =
    import com.ewoodbury.scarlet.core.StringArrays

    partitions.map { partition =>
      partition.data match
        case owned: StringArrays => BatchCodec.allValidStrings(owned.values)
        case other => BatchCodec.strings(checkedStrings(other))
    }.toVector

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

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Var",
    ),
  )
  private def checkedInts(values: Iterable[Any]): ColumnBatch =
    values match
      case array: ArraySeq.ofInt => BatchCodec.ints(array)
      case _ =>
        val count = values.size
        val filled = new Array[Int](count)
        val rows = values.iterator
        var row = 0
        while (row < count) {
          rows.next() match
            case value: Int => filled(row) = value
            case other => rejectCell("int", "an Int", other)
          row += 1
        }
        BatchCodec.fromFilledInts(filled)

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Var",
    ),
  )
  private def checkedLongs(values: Iterable[Any]): ColumnBatch =
    values match
      case array: ArraySeq.ofLong => BatchCodec.longs(array)
      case _ =>
        val count = values.size
        val filled = new Array[Long](count)
        val rows = values.iterator
        var row = 0
        while (row < count) {
          rows.next() match
            case value: Long => filled(row) = value
            case other => rejectCell("long", "a Long", other)
          row += 1
        }
        BatchCodec.fromFilledLongs(filled)

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Var",
    ),
  )
  private def checkedDoubles(values: Iterable[Any]): ColumnBatch =
    values match
      case array: ArraySeq.ofDouble => BatchCodec.float64s(array)
      case _ =>
        val count = values.size
        val filled = new Array[Double](count)
        val rows = values.iterator
        var row = 0
        while (row < count) {
          rows.next() match
            case value: Double => filled(row) = value
            case other => rejectCell("double", "a Double", other)
          row += 1
        }
        BatchCodec.fromFilledFloat64s(filled)

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Var",
    ),
  )
  private def checkedFloats(values: Iterable[Any]): ColumnBatch =
    values match
      case array: ArraySeq.ofFloat => Float32Codec.fromIterable(array)
      case _ =>
        val count = values.size
        val filled = new Array[Float](count)
        val rows = values.iterator
        var row = 0
        while (row < count) {
          rows.next() match
            case value: Float => filled(row) = value
            case other => rejectCell("float", "a Float", other)
          row += 1
        }
        Float32Codec.fromFilled(filled)

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Var",
    ),
  )
  private def checkedBools(values: Iterable[Any]): ColumnBatch =
    values match
      case array: ArraySeq.ofBoolean => BatchCodec.bools(array)
      case _ =>
        val count = values.size
        val filled = new Array[Boolean](count)
        val rows = values.iterator
        var row = 0
        while (row < count) {
          rows.next() match
            case value: Boolean => filled(row) = value
            case other => rejectCell("bool", "a Boolean", other)
          row += 1
        }
        BatchCodec.fromFilledBools(filled)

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
