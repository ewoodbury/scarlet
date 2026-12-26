package com.ewoodbury.scarlet.columnar.internal

import scala.reflect.ClassTag

import com.ewoodbury.scarlet.core.internal.{DecimalRules, EngineConfig}
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * Inner join of wide batches on one int, long, decimal, date, timestamp, time, binary, or uuid
 * key. Int, long, and decimal use the hash join kernel. Binary and uuid hash and compare by value.
 * Each side's value column is the row index, so payload columns are copied by that index. A null
 * key is not inserted and is not probed. A null payload is copied.
 *
 * Hash mode joins each shuffle bucket with itself and returns one output batch per bucket,
 * including an empty one. `eval` runs the per-bucket join; the default is sequential. Spill writes
 * an int or long bucket whose build estimate is over budget and reads it back. Other kinds stay in
 * memory. Broadcast hashes the right side once. Output is every left column, then every right
 * column except the key. A left outer join keeps each present left key. A missing partner is
 * invalid, and a stored zero stays present.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object WideJoin:

  /** Runs `fn` for each bucket index. Results stay in `ids` order. */
  type BucketEval = (Vector[Int], Int => ColumnBatch) => Vector[ColumnBatch]

  private val sequential: BucketEval = (ids, fn) => ids.map(fn)

  def hash(
      left: Seq[ColumnBatch],
      right: Seq[ColumnBatch],
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      leftKey: Int,
      rightKey: Int,
      partitions: Int,
      conf: EngineConfig,
      eval: BucketEval = sequential,
  ): (Vector[ColumnField], Vector[ColumnBatch]) =
    val kind = keyKind(leftFields, rightFields, leftKey, rightKey)
    val fields = outputFields(leftFields, rightFields, rightKey)
    if (!conf.spillEnabled) then
      // Single node: hash the build side once and probe each left batch in place, instead of
      // scattering both sides into hash buckets first. The bucket split stays for spill.
      val build = concat(right, rightFields, Vector.empty, -1)
      val index = buildIndex(build, rightKey, kind)
      val batches = probePadded(left, eval, partitions, leftFields, rightFields, rightKey) {
        probe =>
          if (probe.length == 0 || build.length == 0) then
            concat(Seq.empty[ColumnBatch], leftFields, rightFields, rightKey)
          else
            concat(
              Seq(matchWith(probe, index, build, leftKey, rightKey, kind)),
              leftFields,
              rightFields,
              rightKey,
            )
      }
      (fields, batches)
    else
      val batches = spilled(
        left,
        right,
        leftKey,
        rightKey,
        kind,
        partitions,
        conf,
        carryLeftNulls = false,
        leftFields,
        rightFields,
        eval,
      )((leftPart, rightPart) => local(leftPart, rightPart, leftKey, rightKey, kind))
      (fields, batches)

  def broadcast(
      left: Seq[ColumnBatch],
      right: Seq[ColumnBatch],
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      leftKey: Int,
      rightKey: Int,
      eval: BucketEval = sequential,
  ): (Vector[ColumnField], ColumnBatch) =
    val kind = keyKind(leftFields, rightFields, leftKey, rightKey)
    val build = concat(right, rightFields, Vector.empty, -1)
    val index = buildIndex(build, rightKey, kind)
    val matched = probeAll(left, eval) { probe =>
      if (probe.length == 0 || build.length == 0) then
        concat(Seq.empty[ColumnBatch], leftFields, rightFields, rightKey)
      else matchWith(probe, index, build, leftKey, rightKey, kind)
    }
    (
      outputFields(leftFields, rightFields, rightKey),
      concat(matched, leftFields, rightFields, rightKey),
    )

  /**
   * Left outer hash join. Hash and broadcast name the same multiset. A null key is kept,
   * unmatched. A missing partner is invalid, and a stored zero stays present.
   */
  def hashLeft(
      left: Seq[ColumnBatch],
      right: Seq[ColumnBatch],
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      leftKey: Int,
      rightKey: Int,
      partitions: Int,
      conf: EngineConfig,
      eval: BucketEval = sequential,
  ): (Vector[ColumnField], Vector[ColumnBatch]) =
    val kind = keyKind(leftFields, rightFields, leftKey, rightKey)
    val prototype = concat(right, rightFields, Vector.empty, -1)
    val fields = outputFields(leftFields, rightFields, rightKey)
    if (!conf.spillEnabled) then
      // Single node: hash the build side once and probe each left batch in place, instead of
      // scattering both sides into hash buckets first. The bucket split stays for spill.
      val index = buildIndex(prototype, rightKey, kind)
      val batches = probePadded(left, eval, partitions, leftFields, rightFields, rightKey) {
        probe =>
          concat(
            localLeftWith(probe, index, prototype, leftKey, rightKey, kind),
            leftFields,
            rightFields,
            rightKey,
          )
      }
      (fields, batches)
    else
      // All-valid left keys take the plain split, exactly as an inner join; null keys are
      // carried to part 0 only when the probe actually has one.
      val batches = spilled(
        left,
        right,
        leftKey,
        rightKey,
        kind,
        partitions,
        conf,
        carryLeftNulls = !allValid(left, leftKey),
        leftFields,
        rightFields,
        eval,
      )((leftPart, rightPart) =>
        localLeft(leftPart, rightPart, prototype, leftKey, rightKey, kind),
      )
      (fields, batches)

  /** Left outer broadcast join. The build is hashed once and probed from every left batch. */
  def broadcastLeft(
      left: Seq[ColumnBatch],
      right: Seq[ColumnBatch],
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      leftKey: Int,
      rightKey: Int,
      eval: BucketEval = sequential,
  ): (Vector[ColumnField], ColumnBatch) =
    val kind = keyKind(leftFields, rightFields, leftKey, rightKey)
    val prototype = concat(right, rightFields, Vector.empty, -1)
    val index = buildIndex(prototype, rightKey, kind)
    val matched = probeAll(left, eval) { probe =>
      if (probe.length == 0) then concat(Seq.empty[ColumnBatch], leftFields, rightFields, rightKey)
      else
        concat(
          localLeftWith(probe, index, prototype, leftKey, rightKey, kind),
          leftFields,
          rightFields,
          rightKey,
        )
    }
    (
      outputFields(leftFields, rightFields, rightKey),
      concat(matched, leftFields, rightFields, rightKey),
    )

  /** Left columns, then right columns except the key. */
  def outputFields(
      left: Vector[ColumnField],
      right: Vector[ColumnField],
      rightKey: Int,
  ): Vector[ColumnField] =
    left ++ right.zipWithIndex.collect { case (field, ordinal) if ordinal != rightKey => field }

  /** Run `probe` for each left batch, in `eval` order. */
  private def probeAll(
      left: Seq[ColumnBatch],
      eval: BucketEval,
  )(probe: ColumnBatch => ColumnBatch): Vector[ColumnBatch] =
    eval(
      left.indices.toVector,
      probeAt => probe(left.lift(probeAt).getOrElse(throw new IndexOutOfBoundsException(probeAt))),
    )

  /** [[probeAll]] padded to one output batch per partition, empty ones included. */
  private def probePadded(
      left: Seq[ColumnBatch],
      eval: BucketEval,
      partitions: Int,
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      rightKey: Int,
  )(probe: ColumnBatch => ColumnBatch): Vector[ColumnBatch] =
    val probed = probeAll(left, eval)(probe)
    val width = math.max(partitions, 1)
    if (probed.length >= width) then probed
    else
      probed ++ Vector.fill(width - probed.length)(
        concat(Seq.empty[ColumnBatch], leftFields, rightFields, rightKey),
      )

  /** Spill path: split both sides into hash buckets, hold them, and join each bucket pair. */
  private def spilled(
      left: Seq[ColumnBatch],
      right: Seq[ColumnBatch],
      leftKey: Int,
      rightKey: Int,
      kind: ColumnKind,
      partitions: Int,
      conf: EngineConfig,
      carryLeftNulls: Boolean,
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      eval: BucketEval,
  )(joinPart: (Seq[ColumnBatch], Seq[ColumnBatch]) => Seq[ColumnBatch]): Vector[ColumnBatch] =
    val width = math.max(partitions, 1)
    val longKey = hashedLong(kind)
    val leftParts =
      WideExchange.hold(split(left, leftKey, kind, width, carryLeftNulls), longKey, conf)
    val rightParts =
      WideExchange.hold(split(right, rightKey, kind, width, carryNulls = false), longKey, conf)
    eval(
      (0 until width).toVector,
      part =>
        concat(
          joinPart(leftParts(part), rightParts(part)),
          leftFields,
          rightFields,
          rightKey,
        ),
    )

  private def local(
      left: Seq[ColumnBatch],
      right: Seq[ColumnBatch],
      leftKey: Int,
      rightKey: Int,
      kind: ColumnKind,
  ): Seq[ColumnBatch] =
    val probe = concat(left, Vector.empty, Vector.empty, -1)
    val build = concat(right, Vector.empty, Vector.empty, -1)
    if (probe.length == 0 || build.length == 0) then Seq.empty
    else Seq(matchRows(probe, build, leftKey, rightKey, kind))

  private def localLeft(
      left: Seq[ColumnBatch],
      right: Seq[ColumnBatch],
      prototype: ColumnBatch,
      probeKey: Int,
      buildKey: Int,
      kind: ColumnKind,
  ): Seq[ColumnBatch] =
    val probe = concat(left, Vector.empty, Vector.empty, -1)
    if (probe.length == 0) then Seq.empty[ColumnBatch]
    else
      val build = concat(right, Vector.empty, Vector.empty, -1)
      val hits = new Array[Boolean](probe.length)
      val matched =
        if (build.length == 0) then None
        else Some(matchRows(probe, build, probeKey, buildKey, kind, Some(hits)))
      unmatched(probe, prototype, buildKey, hits, matched)

  private def localLeftWith(
      probe: ColumnBatch,
      index: BuildIndex,
      prototype: ColumnBatch,
      probeKey: Int,
      buildKey: Int,
      kind: ColumnKind,
  ): Seq[ColumnBatch] =
    if (probe.length == 0) then Seq.empty[ColumnBatch]
    else
      val hits = new Array[Boolean](probe.length)
      val matched =
        if (prototype.length == 0) then None
        else Some(matchWith(probe, index, prototype, probeKey, buildKey, kind, Some(hits)))
      unmatched(probe, prototype, buildKey, hits, matched)

  /** Matched rows, then the unmatched probe rows kept with invalid right columns. */
  private def unmatched(
      probe: ColumnBatch,
      prototype: ColumnBatch,
      buildKey: Int,
      hits: Array[Boolean],
      matched: Option[ColumnBatch],
  ): Seq[ColumnBatch] =
    val extra = preserve(probe, prototype, buildKey, hits)
    matched.filter(_.length > 0).toVector ++ Option.when(extra.length > 0)(extra)

  /** A build side hashed once and probed from many probe batches. */
  private sealed trait BuildIndex
  private final case class LongIndex(build: LongHashJoin.BuildOnce) extends BuildIndex
  private final case class IntIndex(build: HashJoin.BuildOnce) extends BuildIndex
  private final case class DecimalIndex(build: DecimalHashJoin.BuildOnce) extends BuildIndex
  private case object FallbackIndex extends BuildIndex

  private def buildIndex(build: ColumnBatch, buildKey: Int, kind: ColumnKind): BuildIndex =
    kind match
      case ColumnKind.Int64 | ColumnKind.Timestamp | ColumnKind.Time =>
        LongIndex(LongHashJoin.buildOnce(longHashKey(build, buildKey, kind)))
      case ColumnKind.Int32 | ColumnKind.Date =>
        val side = indexed(build, buildKey, kind)
        IntIndex(HashJoin.buildOnce(ColumnHash.int32At(side, 0), ColumnHash.int32At(side, 1)))
      case ColumnKind.Decimal(_, _) =>
        val side = indexed(build, buildKey, kind)
        DecimalIndex(
          DecimalHashJoin.buildOnce(ColumnHash.decimalAt(side, 0), ColumnHash.int64At(side, 1)),
        )
      case _ => FallbackIndex

  private def matchWith(
      probe: ColumnBatch,
      index: BuildIndex,
      build: ColumnBatch,
      probeKey: Int,
      buildKey: Int,
      kind: ColumnKind,
      hit: Option[Array[Boolean]] = None,
  ): ColumnBatch =
    val (buildAt, probeAt, rows) = index match
      case LongIndex(table) =>
        table.writeIndices(longHashKey(probe, probeKey, kind))
      case IntIndex(table) =>
        val side = indexed(probe, probeKey, kind)
        val joined = table.write(ColumnHash.int32At(side, 0), ColumnHash.int32At(side, 1))
        joinedIndices(
          joined,
          ColumnHash.int32At(joined, 1).values,
          ColumnHash.int32At(joined, 2).values,
        )
      case DecimalIndex(table) =>
        val side = indexed(probe, probeKey, kind)
        val joined = table.write(ColumnHash.decimalAt(side, 0), ColumnHash.int64At(side, 1))
        joinedIndices(
          joined,
          narrowIndices(ColumnHash.int64At(joined, 1).values),
          narrowIndices(ColumnHash.int64At(joined, 2).values),
        )
      case FallbackIndex =>
        kind match
          case ColumnKind.Binary => WideJoinMatches.binaryMatches(probe, build, probeKey, buildKey)
          case ColumnKind.Uuid => WideJoinMatches.uuidMatches(probe, build, probeKey, buildKey)
          case other =>
            throw new IllegalArgumentException(
              "wide join key must be int, long, decimal, date, timestamp, time, binary, " +
                s"or uuid, found $other",
            )
    gather(probe, build, buildAt, probeAt, rows, buildKey, hit)

  /** Copy the `(build row, probe row)` index columns out of a written join, as int arrays. */
  private def joinedIndices(
      joined: ColumnBatch,
      buildValues: Array[Int],
      probeValues: Array[Int],
  ): (Array[Int], Array[Int], Int) =
    val matched = joined.length
    val buildRows = new Array[Int](matched)
    val probeRows = new Array[Int](matched)
    var row = 0
    while (row < matched) {
      buildRows(row) = buildValues(row)
      probeRows(row) = probeValues(row)
      row += 1
    }
    (buildRows, probeRows, matched)

  /** Decimal join indices are stored as longs; narrow them to the int row arrays. */
  private def narrowIndices(values: Array[Long]): Array[Int] =
    val rows = new Array[Int](values.length)
    var row = 0
    while (row < values.length) {
      rows(row) = values(row).toInt
      row += 1
    }
    rows

  private def matchRows(
      probe: ColumnBatch,
      build: ColumnBatch,
      probeKey: Int,
      buildKey: Int,
      kind: ColumnKind,
      hit: Option[Array[Boolean]] = None,
  ): ColumnBatch =
    matchWith(probe, buildIndex(build, buildKey, kind), build, probeKey, buildKey, kind, hit)

  private def gather(
      probe: ColumnBatch,
      build: ColumnBatch,
      buildAt: Array[Int],
      probeAt: Array[Int],
      rows: Int,
      buildKey: Int,
      hit: Option[Array[Boolean]],
  ): ColumnBatch =
    hit.foreach { flags =>
      var mark = 0
      while (mark < rows) {
        flags(probeAt(mark)) = true
        mark += 1
      }
    }
    val probeColumns =
      if identity(probeAt, rows, probe.length) then probe.columns
      else gatherColumns(probe.columns, probeAt, rows)
    val buildKept = build.columns.zipWithIndex.collect {
      case (column, ordinal) if ordinal != buildKey => column
    }
    val buildColumns =
      if identity(buildAt, rows, build.length) then buildKept
      else gatherColumns(buildKept, buildAt, rows)
    val out = probeColumns ++ buildColumns
    new ColumnBatch(out.map(_.logicalType), out, rows)

  /** Gather `columns` at `rows`, substituting an all-absent column where every pick is absent. */
  private def gatherColumns(columns: Seq[Column], rows: Array[Int], count: Int): Vector[Column] =
    val placeholders = new AbsentColumns(count)
    columns.map { column =>
      if placeholders.isAllAbsent(column) then placeholders.column(column, count)
      else ColumnBatches.gather(column, rows, count, count)
    }.toVector

  private def indexed(batch: ColumnBatch, keyOrdinal: Int, kind: ColumnKind): ColumnBatch =
    val rows = batch.length
    kind match
      case ColumnKind.Decimal(_, _) | ColumnKind.Int64 | ColumnKind.Timestamp | ColumnKind.Time =>
        val key = kind match
          case ColumnKind.Decimal(_, _) => ColumnHash.decimalAt(batch, keyOrdinal)
          case _ => longHashKey(batch, keyOrdinal, kind)
        val ids = new Array[Long](rows)
        var row = 0
        while (row < rows) {
          ids(row) = row.toLong
          row += 1
        }
        val index = Int64Column.of(ids, Validity.allValid(rows), rows)
        new ColumnBatch(Vector(key.logicalType, LogicalType.Int64), Vector(key, index), rows)
      case _ =>
        val ids = new Array[Int](rows)
        var row = 0
        while (row < rows) {
          ids(row) = row
          row += 1
        }
        val key = intHashKey(batch, keyOrdinal, kind)
        val index = Int32Column.of(ids, Validity.allValid(rows), rows)
        new ColumnBatch(Vector(key.logicalType, LogicalType.Int32), Vector(key, index), rows)

  /** True when every row of the key column in every batch is valid (one word scan per batch). */
  private def allValid(batches: Seq[ColumnBatch], keyOrdinal: Int): Boolean =
    batches.forall { batch =>
      val key = ColumnKernel.columnAt(batch, keyOrdinal)
      Validity.livePresent(key.validity, batch.length)
    }

  private def split(
      batches: Seq[ColumnBatch],
      keyOrdinal: Int,
      kind: ColumnKind,
      width: Int,
      carryNulls: Boolean,
  ): Array[Seq[ColumnBatch]] =
    val live = batches.filter(_.length > 0).toVector
    if live.isEmpty then Array.fill(width)(Seq.empty)
    else if needsLegacySplit(live, kind) then
      splitLegacy(live, keyOrdinal, kind, width, carryNulls)
    else splitScatter(live, keyOrdinal, kind, width, carryNulls)

  private def needsLegacySplit(batches: Vector[ColumnBatch], kind: ColumnKind): Boolean =
    kind match
      case ColumnKind.Binary | ColumnKind.Uuid => true
      case _ =>
        batches.exists(batch =>
          batch.columns.exists {
            case _: BinaryColumn | _: UuidColumn => true
            case _ => false
          },
        )

  /** Row lists per part. `counts` is zero on entry and holds each part's row count on return. */
  private def partitionRows(
      batch: ColumnBatch,
      keyOrdinal: Int,
      kind: ColumnKind,
      width: Int,
      mask: Int,
      counts: Array[Int],
      carryNulls: Boolean,
  ): Array[Array[Int]] =
    val rows = batch.length
    val of = new Array[Int](rows)
    val _ = kind match
      case ColumnKind.Int64 | ColumnKind.Timestamp | ColumnKind.Time =>
        val key = longHashKey(batch, keyOrdinal, kind)
        fillBuckets(rows, key.validity.words, width, mask, of, counts, true, carryNulls) { row =>
          val value = key.values(row)
          (value ^ (value >>> 32)).toInt
        }
      case ColumnKind.Decimal(_, _) =>
        val key = ColumnHash.decimalAt(batch, keyOrdinal)
        fillBuckets(rows, key.validity.words, width, mask, of, counts, false, carryNulls)(row =>
          DecimalRules.hash(key.values(row), key.scale),
        )
      case ColumnKind.Binary =>
        val key = WideJoinMatches.binaryAt(batch, keyOrdinal)
        fillBuckets(rows, key.validity.words, width, mask, of, counts, false, carryNulls)(row =>
          BinaryKey.hashBinary(key.bytes, key.offsets(row), key.offsets(row + 1)),
        )
      case ColumnKind.Uuid =>
        val key = WideJoinMatches.uuidAt(batch, keyOrdinal)
        fillBuckets(rows, key.validity.words, width, mask, of, counts, false, carryNulls)(row =>
          BinaryKey.hashUuid(key.msbs(row), key.lssbs(row)),
        )
      case _ =>
        val key = intHashKey(batch, keyOrdinal, kind)
        fillBuckets(rows, key.validity.words, width, mask, of, counts, true, carryNulls)(row =>
          key.values(row),
        )
    val owned = Array.tabulate(width)(part => new Array[Int](counts(part)))
    val filled = new Array[Int](width)
    var row = 0
    // A dense fill sets every part; a sparse fill leaves dropped rows at -1.
    while row < rows do
      val part = of(row)
      if part >= 0 then
        owned(part)(filled(part)) = row
        filled(part) += 1
      row += 1
    owned

  /** Per-batch owned row lists and per-batch part counts, for every input batch. */
  private def partitionAll(
      batches: Vector[ColumnBatch],
      keyOrdinal: Int,
      kind: ColumnKind,
      width: Int,
      carryNulls: Boolean,
  ): (Array[Array[Array[Int]]], Array[Array[Int]]) =
    val mask = bucketMask(width)
    val batchArray = batches.toArray
    val ownedByBatch = new Array[Array[Array[Int]]](batchArray.length)
    val countsByBatch = new Array[Array[Int]](batchArray.length)
    var batchIndex = 0
    while batchIndex < batchArray.length do
      val counts = new Array[Int](width)
      ownedByBatch(batchIndex) =
        partitionRows(batchArray(batchIndex), keyOrdinal, kind, width, mask, counts, carryNulls)
      countsByBatch(batchIndex) = counts
      batchIndex += 1
    (ownedByBatch, countsByBatch)

  private def splitLegacy(
      batches: Vector[ColumnBatch],
      keyOrdinal: Int,
      kind: ColumnKind,
      width: Int,
      carryNulls: Boolean,
  ): Array[Seq[ColumnBatch]] =
    val parts = Array.fill(width)(Seq.empty[ColumnBatch])
    val batchArray = batches.toArray
    val (ownedByBatch, countsByBatch) = partitionAll(batches, keyOrdinal, kind, width, carryNulls)
    var batchIndex = 0
    while batchIndex < batchArray.length do
      val counts = countsByBatch(batchIndex)
      val owned = ownedByBatch(batchIndex)
      var part = 0
      while part < width do
        if counts(part) > 0 then
          parts(part) = parts(part) :+ gatherRows(batchArray(batchIndex), owned(part))
        part += 1
      batchIndex += 1
    parts

  /**
   * One scatter per column into one batch per part. A null key is dropped. Every row is copied
   * once, instead of once per input batch and again by the per-part concatenation.
   */
  private def splitScatter(
      batches: Vector[ColumnBatch],
      keyOrdinal: Int,
      kind: ColumnKind,
      width: Int,
      carryNulls: Boolean,
  ): Array[Seq[ColumnBatch]] =
    val batchArray = batches.toArray
    val head = batchArray.headOption.getOrElse {
      throw new IllegalArgumentException("split needs a batch")
    }
    val schema = head.schema
    val (ownedByBatch, countsByBatch) =
      partitionAll(batches, keyOrdinal, kind, width, carryNulls)
    val totals = new Array[Int](width)
    var batchIndex = 0
    while batchIndex < countsByBatch.length do
      val counts = countsByBatch(batchIndex)
      var part = 0
      while part < width do
        totals(part) += counts(part)
        part += 1
      batchIndex += 1
    val maxTotal = totals.foldLeft(0)((high, total) => if total > high then total else high)
    val absent = new AbsentColumns(maxTotal)
    val columns = Array.tabulate(schema.size)(ordinal =>
      WideJoinScatter.scatterColumn(ordinal, batches, ownedByBatch, totals, absent).toArray,
    )
    val parts = new Array[Seq[ColumnBatch]](width)
    var part = 0
    while part < width do
      if totals(part) == 0 then parts(part) = Seq.empty
      else
        val selected = columns.map(columnParts => columnParts(part)).toVector
        parts(part) = Seq(new ColumnBatch(schema, selected, totals(part)))
      part += 1
    parts
  private def bucketMask(width: Int): Int =
    if (width & (width - 1)) == 0 then width - 1 else -1

  private inline def bucketOf(hash: Int, width: Int, mask: Int): Int =
    if mask >= 0 then hash & mask else Math.floorMod(hash, width)

  private inline def fillBuckets(
      rows: Int,
      words: Array[Long],
      width: Int,
      mask: Int,
      of: Array[Int],
      counts: Array[Int],
      dense: Boolean,
      carryNulls: Boolean,
  )(inline hashAt: Int => Int): Boolean =
    if dense && Validity.livePresent(words, rows) then
      var row = 0
      if width == 2 then
        var ones = 0
        while row < rows do
          val part = hashAt(row) & 1
          of(row) = part
          ones += part
          row += 1
        counts(0) = rows - ones
        counts(1) = ones
      else
        while row < rows do
          val part = bucketOf(hashAt(row), width, mask)
          of(row) = part
          counts(part) += 1
          row += 1
      true
    else
      var row = 0
      while row < rows do
        if Validity.isSet(words, row) then
          val part = bucketOf(hashAt(row), width, mask)
          of(row) = part
          counts(part) += 1
        else if carryNulls then
          of(row) = 0
          counts(0) += 1
        else of(row) = -1
        row += 1
      false

  /**
   * Probe rows with no build hit, null keys included: a left join keeps every unmatched left row,
   * and a null key never matches. Right non-key columns are invalid.
   */
  private def preserve(
      probe: ColumnBatch,
      prototype: ColumnBatch,
      buildKey: Int,
      hit: Array[Boolean],
  ): ColumnBatch =
    val keep = new Array[Int](probe.length)
    var count = 0
    var row = 0
    while (row < probe.length) {
      if !hit(row) then
        keep(count) = row
        count += 1
      row += 1
    }
    val chosen = java.util.Arrays.copyOf(keep, count)
    val length = chosen.length
    if (length == 0) then new ColumnBatch(Vector.empty, Vector.empty, 0)
    else
      val placeholders = new AbsentColumns(length)
      val out = gatherColumns(probe.columns, chosen, length) ++
        prototype.columns.zipWithIndex.collect {
          case (column, ordinal) if ordinal != buildKey =>
            placeholders.column(column, length)
        }
      new ColumnBatch(out.map(_.logicalType), out, length)

  private def gatherRows(batch: ColumnBatch, rows: Array[Int]): ColumnBatch =
    if identity(rows, rows.length, batch.length) then batch
    else
      val columns = gatherColumns(batch.columns, rows, rows.length)
      new ColumnBatch(columns.map(_.logicalType), columns, rows.length)

  private def identity(rows: Array[Int], count: Int, sourceLength: Int): Boolean =
    if count != sourceLength then false
    else
      var slot = 0
      var same = true
      while slot < count && same do
        if rows(slot) != slot then same = false
        slot += 1
      same

  private def concat(
      batches: Seq[ColumnBatch],
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      rightKey: Int,
  ): ColumnBatch =
    val live = batches.filter(_.length > 0)
    live match
      case Seq() => empty(leftFields, rightFields, rightKey)
      case Seq(single) => single
      case _ =>
        val total = live.map(_.length.toLong).sum
        require(total <= Int.MaxValue.toLong, s"wide join has $total rows")
        ColumnBatches.concat(live.toVector)

  private def empty(
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      rightKey: Int,
  ): ColumnBatch =
    val fields = outputFields(leftFields, rightFields, rightKey)
    val columns = fields.map(field => emptyColumn(field.kind))
    new ColumnBatch(columns.map(_.logicalType), columns, 0)

  private def emptyColumn(kind: ColumnKind): Column = kind match
    case ColumnKind.Int32 => Int32Column.of(Array.emptyIntArray, Validity.allValid(0), 0)
    case ColumnKind.Int64 => Int64Column.of(Array.emptyLongArray, Validity.allValid(0), 0)
    case ColumnKind.Float64 => Float64Column.of(Array.emptyDoubleArray, Validity.allValid(0), 0)
    case ColumnKind.Float32 => Float32Column.of(Array.emptyFloatArray, Validity.allValid(0), 0)
    case ColumnKind.Bool => BoolColumn.of(Array.emptyByteArray, Validity.allValid(0), 0)
    case ColumnKind.Utf8 =>
      DictUtf8Column.of(Array.empty[String], Array.emptyIntArray, Validity.allValid(0), 0)
    case ColumnKind.Decimal(precision, scale) =>
      DecimalColumn.of(precision, scale, Array.emptyLongArray, Validity.allValid(0), 0)
    case ColumnKind.Date =>
      DateColumn.of(Array.emptyIntArray, Validity.allValid(0), 0)
    case ColumnKind.Timestamp =>
      TimestampColumn.of(Array.emptyLongArray, Validity.allValid(0), 0)
    case ColumnKind.Time =>
      TimeColumn.of(Array.emptyLongArray, Validity.allValid(0), 0)
    case ColumnKind.Binary =>
      BinaryColumn.of(Array(0), Array.emptyByteArray, Validity.allValid(0), 0)
    case ColumnKind.Uuid =>
      UuidColumn.of(Array.emptyLongArray, Array.emptyLongArray, Validity.allValid(0), 0)

  private def keyKind(
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      leftKey: Int,
      rightKey: Int,
  ): ColumnKind =
    require(leftKey >= 0 && leftKey < leftFields.size, s"left key $leftKey is outside the row")
    require(
      rightKey >= 0 && rightKey < rightFields.size,
      s"right key $rightKey is outside the row",
    )
    val kind = WideGroup.fieldKind(leftFields, leftKey)
    val other = WideGroup.fieldKind(rightFields, rightKey)
    (kind, other) match
      case (ColumnKind.Int32, ColumnKind.Int32) => kind
      case (ColumnKind.Int64, ColumnKind.Int64) => kind
      case (ColumnKind.Decimal(_, _), ColumnKind.Decimal(_, _)) => kind
      case (ColumnKind.Date, ColumnKind.Date) => kind
      case (ColumnKind.Timestamp, ColumnKind.Timestamp) => kind
      case (ColumnKind.Time, ColumnKind.Time) => kind
      case (ColumnKind.Binary, ColumnKind.Binary) => kind
      case (ColumnKind.Uuid, ColumnKind.Uuid) => kind
      case _ =>
        throw new IllegalArgumentException(
          "wide join key must be int, long, decimal, date, timestamp, time, binary, " +
            s"or uuid, found $kind and $other",
        )

  /**
   * Timestamp and Time hash as a long. Date hashes as an int. All spill with the exchange.
   */
  private def hashedLong(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int64 | ColumnKind.Timestamp | ColumnKind.Time => true
    case _ => false

  /** Day counts share the int hash. The view is read-only and is not the output column. */
  private def intHashKey(batch: ColumnBatch, ordinal: Int, kind: ColumnKind): Int32Column =
    kind match
      case ColumnKind.Date =>
        ColumnKernel.columnAt(batch, ordinal) match
          case dates: DateColumn => Int32Column.of(dates.values, dates.validity, dates.length)
          case other =>
            throw new IllegalArgumentException(
              s"column $ordinal is ${other.logicalType}, expected Date",
            )
      case _ => ColumnHash.int32At(batch, ordinal)

  /** Microseconds share the long hash. The view is read-only and is not the output column. */
  private def longHashKey(batch: ColumnBatch, ordinal: Int, kind: ColumnKind): Int64Column =
    kind match
      case ColumnKind.Timestamp =>
        ColumnKernel.columnAt(batch, ordinal) match
          case stamps: TimestampColumn =>
            Int64Column.of(stamps.values, stamps.validity, stamps.length)
          case other =>
            throw new IllegalArgumentException(
              s"column $ordinal is ${other.logicalType}, expected Timestamp",
            )
      case ColumnKind.Time =>
        ColumnKernel.columnAt(batch, ordinal) match
          case times: TimeColumn => Int64Column.of(times.values, times.validity, times.length)
          case other =>
            throw new IllegalArgumentException(
              s"column $ordinal is ${other.logicalType}, expected Time",
            )
      case _ => ColumnHash.int64At(batch, ordinal)
