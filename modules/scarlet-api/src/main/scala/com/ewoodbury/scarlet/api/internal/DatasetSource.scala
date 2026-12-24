package com.ewoodbury.scarlet.api.internal

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{Partition, Plan, WideInput}

/**
 * Source constructors for [[Dataset]]. Partition counts stay here, off the public companion.
 */
private[api] object DatasetSource:

  def fromIterable[A](data: Iterable[A], numPartitions: Int): Dataset[A] =
    require(numPartitions > 0, "Number of partitions must be positive.")
    val elements = data.toVector
    splitSource(elements.length, numPartitions, Plan.SourceDescriptor.Unknown)((start, end) =>
      elements.slice(start, end),
    )

  /** Implements [[Dataset.ofInts]]. */
  def ofInts(values: Array[Int], numPartitions: Int): Dataset[Int] =
    import com.ewoodbury.scarlet.core.internal.IntArrays

    splitSource(values.length, numPartitions, Plan.SourceDescriptor.Ints) { (start, end) =>
      IntArrays.fromOwned(values.slice(start, end))
    }

  /** Implements [[Dataset.ofLongs]]. */
  def ofLongs(values: Array[Long], numPartitions: Int): Dataset[Long] =
    import com.ewoodbury.scarlet.core.internal.LongArrays

    splitSource(values.length, numPartitions, Plan.SourceDescriptor.Longs) { (start, end) =>
      LongArrays.fromOwned(values.slice(start, end))
    }

  /** Implements [[Dataset.ofBools]]. */
  def ofBools(values: Array[Boolean], numPartitions: Int): Dataset[Boolean] =
    import com.ewoodbury.scarlet.core.internal.BoolArrays

    splitSource(values.length, numPartitions, Plan.SourceDescriptor.Bools) { (start, end) =>
      BoolArrays.fromOwned(values.slice(start, end))
    }

  /** Implements [[Dataset.ofStrings]]. */
  def ofStrings(values: Array[String], numPartitions: Int): Dataset[String] =
    import com.ewoodbury.scarlet.core.internal.StringArrays

    splitSource(values.length, numPartitions, Plan.SourceDescriptor.Strings) { (start, end) =>
      StringArrays.fromOwned(values.slice(start, end))
    }

  /** Implements [[Dataset.ofDoubles]]. */
  def ofDoubles(values: Array[Double], numPartitions: Int): Dataset[Double] =
    import com.ewoodbury.scarlet.core.internal.DoubleArrays

    splitSource(values.length, numPartitions, Plan.SourceDescriptor.Doubles) { (start, end) =>
      DoubleArrays.fromOwned(values.slice(start, end))
    }

  /** Implements [[Dataset.ofFloats]]. */
  def ofFloats(values: Array[Float], numPartitions: Int): Dataset[Float] =
    import com.ewoodbury.scarlet.core.internal.FloatArrays

    splitSource(values.length, numPartitions, Plan.SourceDescriptor.Float32s) { (start, end) =>
      FloatArrays.fromOwned(values.slice(start, end))
    }

  /** Implements [[Dataset.ofIntPairs]]. */
  def ofIntPairs(
      keys: Array[Int],
      values: Array[Int],
      numPartitions: Int,
  ): Dataset[(Int, Int)] =
    import com.ewoodbury.scarlet.core.internal.IntPairArrays

    IntPairArrays.requireSameLength(keys, values)
    splitSource(keys.length, numPartitions, Plan.SourceDescriptor.Pairs) { (start, end) =>
      IntPairArrays.fromOwned(keys.slice(start, end), values.slice(start, end))
    }

  /** Implements [[Dataset.ofColumns]]. */
  def ofColumns(inputs: Vector[WideInput], numPartitions: Int): Dataset[Row] =
    import com.ewoodbury.scarlet.core.internal.WideColumns

    val table = WideColumns(inputs)
    splitSource(table.length, numPartitions, Plan.SourceDescriptor.Columns) { (start, end) =>
      table.slice(start, end)
    }

  /** Implements [[Dataset.ofLongPairs]]. */
  def ofLongPairs(
      keys: Array[Long],
      values: Array[Long],
      numPartitions: Int,
  ): Dataset[(Long, Long)] =
    import com.ewoodbury.scarlet.core.internal.LongPairArrays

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
  ): Dataset[A] =
    require(numPartitions > 0, "Number of partitions must be positive.")
    val baseSize = length / numPartitions
    val remainder = length % numPartitions
    val boundaries =
      Seq.tabulate(numPartitions + 1)(index => index * baseSize + math.min(index, remainder))
    val partitions = boundaries.zip(boundaries.drop(1)).map { case (start, end) =>
      Partition(slice(start, end))
    }
    DatasetHandles.make(Plan.Source(partitions, descriptor))
end DatasetSource
