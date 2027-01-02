package com.ewoodbury.scarlet.core.internal

import java.util.Arrays

import com.ewoodbury.scarlet.core.{Cell, ColumnKind, MemoryLimitCheck}

/**
 * All the values of one quantile source column for every group, in one primitive array, then
 * scattered by group into one sorted primitive array. The working set is counted against the query
 * memory limit as it grows and before the scatter, so a tiny limit fails with the public memory
 * error instead of growing without bound.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.While",
    "org.wartremover.warts.SeqApply",
  ),
)
private[scarlet] final class QuantileStore(val column: Int, val kind: ColumnKind):

  private val doubles: Boolean = kind match
    case ColumnKind.Float32 | ColumnKind.Float64 => true
    case _ => false

  private var capacity = 0
  private var size = 0
  private var longs = new Array[Long](0)
  private var doublesValues = new Array[Double](0)
  private var groupIds = new Array[Int](0)
  private var starts = new Array[Int](0)
  private var sortedLongs = new Array[Long](0)
  private var sortedDoubles = new Array[Double](0)
  private var finished = false

  private def rawBytes: Long =
    longs.length.toLong * 8L + doublesValues.length.toLong * 8L +
      groupIds.length.toLong * 4L

  def add(groupId: Int, cell: Cell): Unit =
    cell match
      case Cell.Null => ()
      case _ =>
        ensure()
        if doubles then
          doublesValues(size) = cell match
            case Cell.Float64(value) => value
            case Cell.Float32(value) => value.toDouble
            case other =>
              throw new IllegalArgumentException(s"quantile of $other is not supported")
        else
          longs(size) = cell match
            case Cell.Int32(value) => value.toLong
            case Cell.Int64(value) => value
            case Cell.Decimal(_, _, value) => value
            case Cell.Date(days) => days.toLong
            case Cell.Timestamp(micros) => micros
            case Cell.Time(micros) => micros
            case other =>
              throw new IllegalArgumentException(s"quantile of $other is not supported")
        groupIds(size) = groupId
        size += 1

  private def ensure(): Unit =
    if size == capacity then
      val next = if capacity == 0 then 16 else capacity * 2
      if doubles then doublesValues = Arrays.copyOf(doublesValues, next)
      else longs = Arrays.copyOf(longs, next)
      groupIds = Arrays.copyOf(groupIds, next)
      capacity = next
      MemoryLimitCheck.check(rawBytes)

  def finish(groupCount: Int): Unit =
    finished = true
    if size > 0 && groupCount > 0 then
      val counts = new Array[Int](groupCount)
      var at = 0
      while at < size do
        counts(groupIds(at)) += 1
        at += 1
      starts = new Array[Int](groupCount + 1)
      var total = 0
      var group = 0
      while group < groupCount do
        starts(group) = total
        total += counts(group)
        group += 1
      starts(groupCount) = total
      val positions = Arrays.copyOf(starts, groupCount)
      val sortedBytes = size.toLong * (if doubles then 8L else 8L)
      val metaBytes = (starts.length.toLong + positions.length.toLong + counts.length.toLong) * 4L
      MemoryLimitCheck.check(rawBytes + sortedBytes + metaBytes)
      if doubles then sortedDoubles = new Array[Double](size)
      else sortedLongs = new Array[Long](size)
      at = 0
      while at < size do
        val g = groupIds(at)
        val slot = positions(g)
        if doubles then sortedDoubles(slot) = doublesValues(at)
        else sortedLongs(slot) = longs(at)
        positions(g) = slot + 1
        at += 1
      group = 0
      while group < groupCount do
        val from = starts(group)
        val to = starts(group + 1)
        if to - from > 1 then
          if doubles then Arrays.sort(sortedDoubles, from, to)
          else Arrays.sort(sortedLongs, from, to)
        group += 1

  def value(groupId: Int, measure: Measure.Quantile): Cell =
    if !finished || groupId < 0 || groupId + 1 >= starts.length then Cell.Null
    else
      val from = starts(groupId)
      val to = starts(groupId + 1)
      val n = to - from
      if n == 0 then Cell.Null
      else if measure.discrete then
        val rank = math.max(0, math.min(n - 1, math.ceil(measure.probability * n).toInt - 1))
        val index = if measure.descending then to - 1 - rank else from + rank
        discreteCell(index)
      else
        val position = measure.probability * (n - 1).toDouble
        val lowRank = math.floor(position).toInt
        val highRank = math.ceil(position).toInt
        val weight = position - lowRank.toDouble
        val low = if measure.descending then to - 1 - lowRank else from + lowRank
        val high = if measure.descending then to - 1 - highRank else from + highRank
        continuousCell(low, high, weight)

  private def longAt(index: Int): Long = sortedLongs(index)

  private def doubleAt(index: Int): Double = sortedDoubles(index)

  private def interpolateLong(left: Long, right: Long, weight: Double): Double =
    left.toDouble + (right - left).toDouble * weight

  private def discreteCell(index: Int): Cell = kind match
    case ColumnKind.Int32 => Cell.Int32(longAt(index).toInt)
    case ColumnKind.Int64 => Cell.Int64(longAt(index))
    case ColumnKind.Float64 => Cell.Float64(doubleAt(index))
    case ColumnKind.Float32 => Cell.Float32(doubleAt(index).toFloat)
    case ColumnKind.Decimal(precision, scale) =>
      Decimal38.cell(precision, scale, longAt(index))
    case ColumnKind.Date => Cell.Date(longAt(index).toInt)
    case ColumnKind.Timestamp => Cell.Timestamp(longAt(index))
    case ColumnKind.Time => Cell.Time(longAt(index))
    case other => throw new IllegalArgumentException(s"quantile of $other is not supported")

  private def continuousCell(low: Int, high: Int, weight: Double): Cell = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 =>
      val left = longAt(low).toDouble
      val right = longAt(high).toDouble
      Cell.Float64(left * (1.0 - weight) + right * weight)
    case ColumnKind.Float64 | ColumnKind.Float32 =>
      val left = doubleAt(low)
      val right = doubleAt(high)
      Cell.Float64(left * (1.0 - weight) + right * weight)
    case ColumnKind.Decimal(precision, scale) =>
      val value = interpolateLong(longAt(low), longAt(high), weight).toLong
      Decimal38.cell(precision, scale, value)
    case ColumnKind.Date =>
      val unit = 86_400_000_000L
      val base = longAt(low) * unit
      val span = (longAt(high) - longAt(low)) * unit
      Cell.Timestamp(base + (span.toDouble * weight).toLong)
    case ColumnKind.Timestamp =>
      Cell.Timestamp(longAt(low) + ((longAt(high) - longAt(low)).toDouble * weight).toLong)
    case ColumnKind.Time =>
      Cell.Time(longAt(low) + ((longAt(high) - longAt(low)).toDouble * weight).toLong)
    case other => throw new IllegalArgumentException(s"quantile of $other is not supported")
