package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{Measure, Partition}

/**
 * Folds staged column batches with the existing [[WideGroup]] / [[WideGroupList]] kernels and
 * [[ColumnSpill]]. A keyed group splits in memory with the [[HashExchange]] bucket rule and emits
 * one partition per [[com.ewoodbury.scarlet.core.internal.EngineConfig.defaultPartitions]] bucket.
 * A global group stays one partition. Neither path writes through the job-scoped shuffle: on a
 * single node the batches are already local, and a prior hash-exchange would be extra work.
 */
private[execution] object ColumnGroup:

  def classic(
      parts: Seq[Partition[?]],
      key: Int,
      measure: Int,
      key2: Option[Int],
      distinct: Option[Int],
      textMin: Option[Int],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val keys = Vector(key) ++ key2.toVector
    def measuresOf(fields: Vector[ColumnField]) =
      ColumnSpill.classicMeasures(fields, measure, distinct, textMin)
    run(parts, keys, measuresOf, query) { (batches, fields, _) =>
      WideGroup.aggregate(batches, fields, key, measure, key2, distinct, textMin)
    }

  def list(
      parts: Seq[Partition[?]],
      keys: Vector[Int],
      measures: Vector[Measure],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    run(parts, keys, _ => measures, query) { (batches, fields, wanted) =>
      val ungrouped =
        if keys.isEmpty then WideUngrouped.aggregate(batches, fields, wanted) else None
      ungrouped
        .orElse(WideGroup.listed(batches, fields, keys, wanted))
        .getOrElse(WideGroupList.aggregate(batches, fields, keys, wanted))
    }

  /** So few rows are grouped faster by one worker than split among several. */
  private[execution] val FewRows = 8192

  private[execution] def finishPartials(
      partials: Vector[ColumnBatch],
      outFields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val merge = LocalGroup.mergeOf(keys.size, measures)
    val built = LocalGroup.Partials(partials, outFields, merge)
    def merged(bucket: Seq[ColumnBatch]): (Vector[ColumnField], ColumnBatch) = built.finish(bucket)
    if partials.iterator.map(_.length).sum <= FewRows then
      val (doneFields, batch) = merged(partials)
      splitDone(partials, merge.keys, doneFields, batch, query)
    else
      exchanged(partials, outFields, merge.keys, query)(
        reserving(outFields, merge.keys, query)(merged),
      )

  /**
   * The finished groups of `rows`, in the partitions and the order that splitting the rows first
   * would give them. `keys` lead the columns of `groups`.
   */
  private[execution] def splitDone(
      rows: Vector[ColumnBatch],
      keys: Vector[Int],
      fields: Vector[ColumnField],
      groups: ColumnBatch,
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val width = math.max(query.conf.defaultPartitions, 1)
    val lead = Vector.range(0, keys.size)
    def parts(): Vector[Partition[WideColumnExchange.ColumnSlice]] =
      val split = splitByKeys(Vector(groups), fields, lead, width, 1, Some((rows, keys)))
      Vector.tabulate(width) { at =>
        val part = split.lift(at).getOrElse(ColumnSlices.empty(fields))
        Partition(Seq(WideColumnExchange.ColumnSlice(fields, part)))
      }
    val whole = WideColumnExchange.ColumnSlice(fields, groups)
    new SplitGroups(whole, keys.size, width, () => parts())

  private[execution] def exchangeDirect(
      batches: Vector[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      query: QueryContext,
  )(
      fold: (Seq[ColumnBatch], Vector[ColumnField]) => (Vector[ColumnField], ColumnBatch),
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    exchanged(batches, fields, keys, query)(reserving(fields, keys, query)(fold(_, fields)))

  /** `finish` with about what the group table of its rows takes reserved. */
  private def reserving(
      fields: Vector[ColumnField],
      keys: Vector[Int],
      query: QueryContext,
  )(
      finish: Seq[ColumnBatch] => (Vector[ColumnField], ColumnBatch),
  )(rows: Seq[ColumnBatch]): (Vector[ColumnField], ColumnBatch) =
    if ColumnSpill.buildsKeys(keys, fields) then finish(rows)
    else
      val estimate =
        WideGroupSpill.retainedBytes(rows.iterator.map(_.length).sum, fields.size)
      query.memory.withReservation(estimate)(finish(rows))

  /**
   * Splits `batches` on `keys` and finishes each part. The rows stay reserved while they are split
   * and the parts while they are finished. `finish` reserves what it adds.
   */
  private def exchanged(
      batches: Vector[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      query: QueryContext,
  )(
      finish: Seq[ColumnBatch] => (Vector[ColumnField], ColumnBatch),
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val width = math.max(query.conf.defaultPartitions, 1)
    val par = math.max(query.conf.threadPoolSize, 1)
    query.memory.holding(batches.iterator) {
      val split = splitByKeys(batches, fields, keys, width, par)
      query.memory.holding(split.iterator) {
        query.mapMorsels((0 until width).toVector, par) { (_, index) =>
          val bucket = split.lift(index).getOrElse(ColumnSlices.empty(fields))
          val (outFields, batch) = finish(Seq(bucket))
          Partition(Seq(WideColumnExchange.ColumnSlice(outFields, batch)))
        }
      }
    }

  private def run(
      parts: Seq[Partition[?]],
      keys: Vector[Int],
      measures: Vector[ColumnField] => Vector[Measure],
      query: QueryContext,
  )(
      kernel: (Seq[ColumnBatch], Vector[ColumnField], Vector[Measure]) => RowGroupSpill.Groups,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val slices = parts.iterator.flatMap(WideColumnExchange.slicesOf).toVector
    val fields = slices.headOption
      .map(_.fields)
      .filter(_.nonEmpty)
      .getOrElse(
        throw new IllegalStateException("wide group child has no schema"),
      )
    val batches = slices.map(_.batch)
    def fold(rows: Seq[ColumnBatch], fields: Vector[ColumnField]): RowGroupSpill.Groups =
      ColumnSpill.group(rows, fields, keys, measures(fields), query)(kernel(_, fields, _))
    if keys.isEmpty then
      val (outFields, batch) = fold(batches, fields)
      Seq(Partition(Seq(WideColumnExchange.ColumnSlice(outFields, batch))))
    else
      val width = math.max(query.conf.defaultPartitions, 1)
      val rows = batches.iterator.map(_.length.toLong).sum
      if rows > 0L && rows <= FewRows then
        val (outFields, groups) = fold(batches, fields)
        splitDone(batches, keys, outFields, groups, query)
      else if rows > 0L && spills(batches, fields, keys, measures(fields), query) then
        spilled(batches, fields, keys, measures(fields), query)((rows, in) =>
          kernel(rows, in, measures(in)),
        )
      else if rows > 0L && spillsSpread(batches, fields, keys, measures(fields), query) then
        val (outFields, groups) = fold(batches, fields)
        splitDone(batches, keys, outFields, groups, query)
      else if rows > 0L then
        ClusteredGroup.rows(batches, keys, query)(fold(_, fields)).getOrElse {
          LocalGroup.partials(batches, fields, keys, measures(fields), query)(fold) match
            case Some(partials) =>
              val merge = partials.merge
              exchanged(partials.batches, partials.fields, merge.keys, query)(
                reserving(partials.fields, merge.keys, query)(partials.finish),
              )
            case None => exchanged(batches, fields, keys, query)(fold(_, fields))
        }
      else
        val (outFields, empty) = fold(batches, fields)
        Vector.fill(width)(Partition(Seq(WideColumnExchange.ColumnSlice(outFields, empty))))

  /** Whether a spread group has to go through files as whole groups. */
  private def spillsSpread(
      batches: Vector[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
      query: QueryContext,
  ): Boolean =
    query.memory.enabled && keys.distinct.size == keys.size &&
      keys.forall(LocalGroup.groups(fields, _)) &&
      measures.exists {
        case Measure.StdDev(_, _) | Measure.Variance(_, _) => true
        case _ => false
      } &&
      query.memory.shouldSpill(
        WideGroupSpill.retainedBytes(
          math.min(batches.iterator.map(_.length.toLong).sum, Int.MaxValue.toLong).toInt,
          fields.size,
        ),
      )

  /** Whether a group of `batches` has to go through files, and can as partial groups. */
  private def spills(
      batches: Vector[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
      query: QueryContext,
  ): Boolean =
    // The split and the tables that finish it take about as much again as the rows.
    query.memory.enabled && keys.distinct.size == keys.size &&
      keys.forall(LocalGroup.groups(fields, _)) &&
      measures.forall(LocalGroup.mergeable(fields, _)) &&
      !query.memory.fitsSpillable(3L * HeldBytes.of(batches.iterator))

  /**
   * Folds a few rows at a time on every worker. Only the groups that this gives have to fit, and
   * they go to files when they do not.
   */
  private def spilled(
      batches: Vector[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
      query: QueryContext,
  )(
      fold: (Seq[ColumnBatch], Vector[ColumnField]) => (Vector[ColumnField], ColumnBatch),
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val groups = SpilledGroup.over(fields, keys, measures, fold, query)
    try
      query.memory.holding(batches.iterator) {
        val par = math.max(query.conf.threadPoolSize, 1)
        val runs = LocalGroup.split(batches, batches.iterator.map(_.length).sum, par)
        val held = HeldBytes.arrays(batches.iterator)
        val _ = query.mapMorsels(runs, par) { (_, run) =>
          val worker = groups.open(held)
          try
            run.iterator
              .flatMap(ColumnBatches.slice(_, SpilledGroup.FoldRows))
              .foreach(worker.add(_, 0))
            worker.finish()
          finally worker.close()
        }
      }
      groups.result()._2
    finally groups.close()

  /** Finished groups in the usual number of partitions. */
  private[execution] def spread(
      groups: Vector[ColumnBatch],
      fields: Vector[ColumnField],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val width = math.max(query.conf.defaultPartitions, 1)
    Vector.tabulate(width) { at =>
      val own = groups.zipWithIndex.collect { case (batch, i) if i % width == at => batch }
      val slices = if own.isEmpty then Vector(ColumnSlices.empty(fields)) else own
      Partition(slices.map(WideColumnExchange.ColumnSlice(fields, _)))
    }

  /**
   * Rows split on the first key with its typed kernel. Several keys whose first one is too skewed
   * to fill the buckets split on a hash of all of them instead. `judged` holds the rows and their
   * keys to judge that by, when `batches` are not those rows.
   */
  private def splitByKeys(
      batches: Vector[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      width: Int,
      par: Int,
      judged: Option[(Vector[ColumnBatch], Vector[Int])] = None,
  ): Vector[ColumnBatch] =
    val kinds = keys.flatMap(at => fields.lift(at).map(_.kind))
    val first = keys.headOption.getOrElse(
      throw new IllegalStateException("a keyed group has no key"),
    )
    val hashable = kinds.size == keys.size && kinds.forall(KeyHash.supports)
    def spread: Boolean =
      val (rows, by) = judged.getOrElse((batches, keys))
      LocalGroup.spreads(rows, by.headOption.getOrElse(first), width)
    if keys.size > 1 && hashable && !spread then
      // A GROUP BY split carries null first-key rows to partition 0 so the null group
      // reaches a fold; the groupByKey-family callers keep the dropping default.
      HashExchange.partitionAllKeys(batches, keys, width, par, carryNullKeys = true)
    else splitByKey(batches, fields, first, width, par, carryNullKeys = true)

  /** One slot per bucket, filling a missing split with `empty`. */
  private[execution] def padded(
      split: Vector[ColumnBatch],
      width: Int,
      empty: ColumnBatch,
  ): Vector[ColumnBatch] =
    (0 until width).map(index => split.lift(index).getOrElse(empty)).toVector

  private[execution] def splitByKey(
      batches: Vector[ColumnBatch],
      fields: Vector[ColumnField],
      key: Int,
      width: Int,
      par: Int,
      carryNullKeys: Boolean = false,
  ): Vector[ColumnBatch] =
    // With `carryNullKeys`, null first-key rows land in partition 0 for every key kind, so the
    // null group reaches a fold instead of being dropped by the split.
    fields
      .lift(key)
      .map(_.kind)
      .getOrElse(
        throw new IllegalStateException(s"wide group key $key is outside the row"),
      ) match
      case ColumnKind.Int32 =>
        HashExchange.partitionAll(batches, key, width, par, carryNullKeys = carryNullKeys)
      case ColumnKind.Int64 =>
        HashExchange.partitionAllInt64(batches, key, width, par, carryNullKeys = carryNullKeys)
      case ColumnKind.Utf8 =>
        HashExchange.partitionAllUtf8(batches, key, width, par, carryNullKeys = carryNullKeys)
      case ColumnKind.Decimal(_, _) =>
        HashExchange.partitionAllDecimal(batches, key, width, par, carryNullKeys = carryNullKeys)
      case ColumnKind.Date =>
        HashExchange.partitionAllDate(batches, key, width, par, carryNullKeys = carryNullKeys)
      case ColumnKind.Timestamp =>
        HashExchange.partitionAllTimestamp(batches, key, width, par, carryNullKeys = carryNullKeys)
      case ColumnKind.Time =>
        HashExchange.partitionAllTime(batches, key, width, par, carryNullKeys = carryNullKeys)
      case ColumnKind.Binary =>
        HashExchange.partitionAllBinary(batches, key, width, par, carryNullKeys = carryNullKeys)
      case ColumnKind.Uuid =>
        HashExchange.partitionAllUuid(batches, key, width, par, carryNullKeys = carryNullKeys)
      case ColumnKind.Bool =>
        HashExchange.partitionAllBool(batches, key, width, par, carryNullKeys = carryNullKeys)
      case other =>
        throw new IllegalStateException(s"wide group key $other cannot be hash-partitioned")
