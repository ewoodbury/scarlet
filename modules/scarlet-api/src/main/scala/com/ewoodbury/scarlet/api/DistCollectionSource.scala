package com.ewoodbury.scarlet.api

import com.ewoodbury.scarlet.core.*

/**
 * Source constructors for [[DistCollection]]. Public names stay on the [[DistCollection]]
 * companion.
 */
private[api] object DistCollectionSource:

  def fromIterable[A](data: Iterable[A], numPartitions: Int): DistCollection[A] =
    require(numPartitions > 0, "Number of partitions must be positive.")
    val elements = data.toVector
    splitSource(elements.length, numPartitions, Plan.SourceDescriptor.Unknown)((start, end) =>
      elements.slice(start, end),
    )

  /** Implements [[DistCollection.ofInts]]. */
  def ofInts(values: Array[Int], numPartitions: Int): DistCollection[Int] =
    import com.ewoodbury.scarlet.core.IntArrays

    splitSource(values.length, numPartitions, Plan.SourceDescriptor.Ints) { (start, end) =>
      IntArrays.fromOwned(values.slice(start, end))
    }

  /** Implements [[DistCollection.ofLongs]]. */
  def ofLongs(values: Array[Long], numPartitions: Int): DistCollection[Long] =
    import com.ewoodbury.scarlet.core.LongArrays

    splitSource(values.length, numPartitions, Plan.SourceDescriptor.Longs) { (start, end) =>
      LongArrays.fromOwned(values.slice(start, end))
    }

  /** Implements [[DistCollection.ofBools]]. */
  def ofBools(values: Array[Boolean], numPartitions: Int): DistCollection[Boolean] =
    import com.ewoodbury.scarlet.core.BoolArrays

    splitSource(values.length, numPartitions, Plan.SourceDescriptor.Bools) { (start, end) =>
      BoolArrays.fromOwned(values.slice(start, end))
    }

  /** Implements [[DistCollection.ofStrings]]. */
  def ofStrings(values: Array[String], numPartitions: Int): DistCollection[String] =
    import com.ewoodbury.scarlet.core.StringArrays

    splitSource(values.length, numPartitions, Plan.SourceDescriptor.Strings) { (start, end) =>
      StringArrays.fromOwned(values.slice(start, end))
    }

  /** Implements [[DistCollection.ofDoubles]]. */
  def ofDoubles(values: Array[Double], numPartitions: Int): DistCollection[Double] =
    import com.ewoodbury.scarlet.core.DoubleArrays

    splitSource(values.length, numPartitions, Plan.SourceDescriptor.Doubles) { (start, end) =>
      DoubleArrays.fromOwned(values.slice(start, end))
    }

  /** Implements [[DistCollection.ofFloats]]. */
  def ofFloats(values: Array[Float], numPartitions: Int): DistCollection[Float] =
    import com.ewoodbury.scarlet.core.FloatArrays

    splitSource(values.length, numPartitions, Plan.SourceDescriptor.Float32s) { (start, end) =>
      FloatArrays.fromOwned(values.slice(start, end))
    }

  /** Implements [[DistCollection.ofIntPairs]]. */
  def ofIntPairs(
      keys: Array[Int],
      values: Array[Int],
      numPartitions: Int,
  ): DistCollection[(Int, Int)] =
    import com.ewoodbury.scarlet.core.IntPairArrays

    IntPairArrays.requireSameLength(keys, values)
    splitSource(keys.length, numPartitions, Plan.SourceDescriptor.Pairs) { (start, end) =>
      IntPairArrays.fromOwned(keys.slice(start, end), values.slice(start, end))
    }

  /** Implements [[DistCollection.ofColumns]]. */
  def ofColumns(inputs: Vector[WideInput], numPartitions: Int): DistCollection[WideRow] =
    import com.ewoodbury.scarlet.core.WideColumns

    val table = WideColumns(inputs)
    splitSource(table.length, numPartitions, Plan.SourceDescriptor.Columns) { (start, end) =>
      table.slice(start, end)
    }

  /** Implements [[DistCollection.ofLongPairs]]. */
  def ofLongPairs(
      keys: Array[Long],
      values: Array[Long],
      numPartitions: Int,
  ): DistCollection[(Long, Long)] =
    import com.ewoodbury.scarlet.core.LongPairArrays

    LongPairArrays.requireSameLength(keys, values)
    splitSource(keys.length, numPartitions, Plan.SourceDescriptor.LongPairs) { (start, end) =>
      LongPairArrays.fromOwned(keys.slice(start, end), values.slice(start, end))
    }

  /**
   * Splits `length` into exactly `numPartitions` contiguous ranges, preserving order. The first
   * `length % numPartitions` ranges receive one extra index. `numPartitions` must be positive.
   */
  private def splitSource[A](
      length: Int,
      numPartitions: Int,
      descriptor: Plan.SourceDescriptor,
  )(
      slice: (Int, Int) => Iterable[A],
  ): DistCollection[A] =
    require(numPartitions > 0, "Number of partitions must be positive.")
    val baseSize = length / numPartitions
    val remainder = length % numPartitions
    val boundaries =
      Seq.tabulate(numPartitions + 1)(index => index * baseSize + math.min(index, remainder))
    val partitions = boundaries.zip(boundaries.drop(1)).map { case (start, end) =>
      Partition(slice(start, end))
    }
    DistCollection(Plan.Source(partitions, descriptor))
end DistCollectionSource
