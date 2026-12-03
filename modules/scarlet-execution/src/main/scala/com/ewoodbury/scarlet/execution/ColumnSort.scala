package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.*

/**
 * Range-partitions a sort through the job-scoped shuffle, sorts each range with the existing
 * [[WideOrder]] kernel and [[WideRunSpill]], then merges to one partition, matching [[WideRun]].
 * The user-visible partition count stays one; this does not change that parity pin. A null key
 * goes to the last range and still orders after every present value.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.Var",
  ),
)
private[execution] object ColumnSort:

  def run(
      parts: Seq[Partition[_]],
      ordinal: Int,
      descending: Boolean,
      second: Option[Int],
      secondDescending: Boolean,
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val fields = schemaOf(parts)
    val batches = batchesOf(parts)
    val width = math.max(query.conf.defaultShufflePartitions, 1)
    val par = math.max(query.conf.threadPoolSize, 1)
    val id = WideColumnExchange.writeBuckets(
      query.shuffle,
      slicesOf(rangeSplit(batches, ordinal, descending, width), fields),
    )
    val buckets = WideColumnExchange.readHashed(query.shuffle, id, width)
    val sorted = query.mapMorsels((0 until width).toVector, par) { (_, index) =>
      val local = batchesOrEmpty(buckets.lift(index), fields)
      val tables = local.map(batch => (fields, batch))
      val batch = WideRunSpill.sort(
        tables,
        fields,
        ordinal,
        descending,
        second,
        secondDescending,
        query,
      ) {
        WideOrder.sort(local, ordinal, descending, second, secondDescending)
      }
      WideColumnExchange.ColumnSlice(fields, batch)
    }
    val merged = merge(sorted.map(_.batch), fields)
    Seq(Partition(Seq(WideColumnExchange.ColumnSlice(fields, merged))))

  private enum Key:
    case Missing
    case Num(value: Long)
    case Dbl(value: Double)
    case Str(value: String)

  private def rangeSplit(
      batches: Seq[ColumnBatch],
      ordinal: Int,
      descending: Boolean,
      width: Int,
  ): Array[Seq[ColumnBatch]] =
    val n = math.max(width, 1)
    val parts = Array.fill(n)(Seq.empty[ColumnBatch])
    if n == 1 then
      parts(0) = batches
      parts
    else
      val cuts = cutPoints(batches, ordinal, n)
      batches.foreach { batch =>
        if batch.length > 0 then
          val owned = Array.fill(n)(new scala.collection.mutable.ArrayBuffer[Int])
          var row = 0
          while row < batch.length do
            val dest = bucket(keyAt(batch, ordinal, row), cuts, n, descending)
            owned(dest) += row
            row += 1
          var part = 0
          while part < n do
            if owned(part).nonEmpty then
              parts(part) = parts(part) :+ WideOrder.select(batch, owned(part).toArray)
            part += 1
      }
      parts

  private def cutPoints(
      batches: Seq[ColumnBatch],
      ordinal: Int,
      width: Int,
  ): Vector[Key] =
    val sample = sampleKeys(batches, ordinal)
    if sample.isEmpty || width <= 1 then Vector.empty[Key]
    else
      val ordered = sample.sortWith((left, right) => comparePresent(left, right) < 0)
      (1 until width).map { i =>
        val at = ((i.toLong * ordered.size.toLong) / width.toLong).toInt
        val index = if at < ordered.size then at else ordered.size - 1
        ordered.lift(index).getOrElse(throw new IllegalStateException("sort sample is empty"))
      }.toVector

  private def sampleKeys(batches: Seq[ColumnBatch], ordinal: Int): Vector[Key] =
    var present = 0
    batches.foreach { batch =>
      var row = 0
      while row < batch.length do
        keyAt(batch, ordinal, row) match
          case Key.Missing => ()
          case _ => present += 1
        row += 1
    }
    val cap = 4096
    val stride = math.max(1, present / cap)
    val sample = Vector.newBuilder[Key]
    var at = 0
    var taken = 0
    batches.foreach { batch =>
      var row = 0
      while row < batch.length && taken < cap do
        keyAt(batch, ordinal, row) match
          case Key.Missing => ()
          case key =>
            if at % stride == 0 then
              sample += key
              taken += 1
            at += 1
        row += 1
    }
    sample.result()

  /**
   * Present keys use ascending cuts. A descending sort reverses those buckets so the largest range
   * is first. Null keys always go to the last bucket, so a merge still puts them last.
   */
  private def bucket(key: Key, cuts: Vector[Key], width: Int, descending: Boolean): Int =
    key match
      case Key.Missing => width - 1
      case present =>
        val asc =
          if cuts.isEmpty then 0
          else
            var lo = 0
            var hi = cuts.size - 1
            var ans = cuts.size
            while lo <= hi do
              val mid = (lo + hi) >>> 1
              cuts.lift(mid) match
                case Some(cut) if comparePresent(present, cut) <= 0 =>
                  ans = mid
                  hi = mid - 1
                case _ =>
                  lo = mid + 1
            if ans < width then ans else width - 1
        if descending then (width - 1) - asc else asc

  private def comparePresent(left: Key, right: Key): Int =
    (left, right) match
      case (Key.Num(a), Key.Num(b)) => java.lang.Long.compare(a, b)
      case (Key.Dbl(a), Key.Dbl(b)) => java.lang.Double.compare(a, b)
      case (Key.Str(a), Key.Str(b)) => TextRule.compare(a, b)
      case (other, found) =>
        throw new IllegalArgumentException(s"sort range cannot compare $other and $found")

  private def keyAt(batch: ColumnBatch, ordinal: Int, row: Int): Key =
    batch.columns.lift(ordinal) match
      case Some(column) if column.isValid(row) =>
        column match
          case ints: Int32Column => Key.Num(ints.values(row).toLong)
          case longs: Int64Column => Key.Num(longs.values(row))
          case doubles: Float64Column => Key.Dbl(doubles.values(row))
          case texts: DictUtf8Column => Key.Str(texts.dictionary(texts.codes(row)))
          case other =>
            throw new IllegalArgumentException(s"sort column $ordinal is ${other.logicalType}")
      case Some(_) => Key.Missing
      case None =>
        throw new IllegalArgumentException(s"sort column $ordinal is outside the row")

  private def merge(batches: Seq[ColumnBatch], fields: Vector[ColumnField]): ColumnBatch =
    val live = batches.filter(_.length > 0)
    if live.isEmpty then emptyBatch(fields)
    else
      val total = live.foldLeft(0)((sum, batch) => sum + batch.length)
      WideOrder.limit(live, total, 0)

  private def schemaOf(parts: Seq[Partition[_]]): Vector[ColumnField] =
    parts.iterator
      .flatMap(WideColumnExchange.slicesOf)
      .map(_.fields)
      .find(_.nonEmpty)
      .getOrElse(throw new IllegalStateException("wide sort child has no schema"))

  private def batchesOf(parts: Seq[Partition[_]]): Seq[ColumnBatch] =
    parts.iterator.flatMap(WideColumnExchange.slicesOf).map(_.batch).toVector

  private def slicesOf(
      buckets: Array[Seq[ColumnBatch]],
      fields: Vector[ColumnField],
  ): Array[Seq[WideColumnExchange.ColumnSlice]] =
    buckets.map { batches =>
      batches.map(batch => WideColumnExchange.ColumnSlice(fields, batch))
    }

  private def batchesOrEmpty(
      bucket: Option[Seq[WideColumnExchange.ColumnSlice]],
      fields: Vector[ColumnField],
  ): Seq[ColumnBatch] =
    val slices = bucket.getOrElse(Seq.empty[WideColumnExchange.ColumnSlice])
    if slices.isEmpty then Seq(emptyBatch(fields))
    else slices.map(_.batch)

  private def emptyBatch(fields: Vector[ColumnField]): ColumnBatch =
    WideBatch.encode(WidePack.toColumns(Vector.empty, fields))
