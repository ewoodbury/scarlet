package com.ewoodbury.scarlet.columnar.internal

import scala.reflect.ClassTag

import com.ewoodbury.scarlet.core.internal.{DecimalRules, EngineConfig}
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * Inner join of wide batches on one int, long, decimal, date, timestamp, time, binary, or uuid
 * key. Int, long, and decimal use the hash join kernel. Binary and uuid hash and compare by value.
 * Each side's value column is the row index, so payload columns are copied by that index. A null
 * key is not inserted and is not probed. A null payload is copied. Hash mode joins each shuffle
 * bucket with itself and returns one output batch per bucket, including an empty one. `eval` runs
 * the per-bucket join; the default is sequential. Spill writes an int or long bucket whose build
 * estimate is over budget and reads it back. Other kinds stay in memory. Broadcast hashes the
 * right side once. Output is every left column, then every right column except the key. A left
 * outer join keeps each present left key; a missing partner is invalid, and a stored zero stays
 * present.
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
      hashSingleNode(
        left,
        leftFields,
        rightFields,
        rightKey,
        partitions,
        eval,
        probe =>
          if (probe.length == 0 || build.length == 0) then Seq.empty[ColumnBatch]
          else Seq(matchWith(probe, index, build, leftKey, rightKey, kind)),
      )
    else
      val longKey = hashedLong(kind)
      val width = math.max(partitions, 1)
      val leftParts =
        WideExchange.hold(split(left, leftKey, kind, width, carryNulls = false), longKey, conf)
      val rightParts =
        WideExchange.hold(split(right, rightKey, kind, width, carryNulls = false), longKey, conf)
      val batches = eval(
        (0 until width).toVector,
        part =>
          concat(
            local(leftParts(part), rightParts(part), leftKey, rightKey, kind),
            leftFields,
            rightFields,
            rightKey,
          ),
      )
      (fields, batches)

  /** Probe each left batch against one built index, then pad to one batch per partition. */
  private def hashSingleNode(
      left: Seq[ColumnBatch],
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      rightKey: Int,
      partitions: Int,
      eval: BucketEval,
      probe: ColumnBatch => Seq[ColumnBatch],
  ): (Vector[ColumnField], Vector[ColumnBatch]) =
    val probed = eval(
      left.indices.toVector,
      probeAt =>
        val batch = left.lift(probeAt).getOrElse(throw new IndexOutOfBoundsException(probeAt))
        concat(probe(batch), leftFields, rightFields, rightKey),
    )
    // Keep the hash-mode contract: one output batch per partition, empty ones included.
    val width = math.max(partitions, 1)
    val batches =
      if (probed.length >= width) then probed
      else
        probed ++ Vector.fill(width - probed.length)(
          concat(Seq.empty[ColumnBatch], leftFields, rightFields, rightKey),
        )
    (outputFields(leftFields, rightFields, rightKey), batches)

  def broadcast(
      left: Seq[ColumnBatch],
      right: Seq[ColumnBatch],
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      leftKey: Int,
      rightKey: Int,
      eval: BucketEval = sequential,
  ): (Vector[ColumnField], ColumnBatch) =
    broadcastBatches(left, right, leftFields, rightFields, leftKey, rightKey, eval) match
      case (fields, matched) => (fields, concat(matched, leftFields, rightFields, rightKey))

  def broadcastBatches(
      left: Seq[ColumnBatch],
      right: Seq[ColumnBatch],
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      leftKey: Int,
      rightKey: Int,
      eval: BucketEval = sequential,
  ): (Vector[ColumnField], Vector[ColumnBatch]) =
    broadcastCore(left, right, leftFields, rightFields, leftKey, rightKey, eval, outer = false)

  private def broadcastCore(
      left: Seq[ColumnBatch],
      right: Seq[ColumnBatch],
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      leftKey: Int,
      rightKey: Int,
      eval: BucketEval,
      outer: Boolean,
  ): (Vector[ColumnField], Vector[ColumnBatch]) =
    val kind = keyKind(leftFields, rightFields, leftKey, rightKey)
    val build = concat(right, rightFields, Vector.empty, -1)
    val index = buildIndex(build, rightKey, kind)
    val matched = eval(
      left.indices.toVector,
      probeAt =>
        val probe = left.lift(probeAt).getOrElse(throw new IndexOutOfBoundsException(probeAt))
        if (probe.length == 0 || (!outer && build.length == 0)) then
          concat(Seq.empty[ColumnBatch], leftFields, rightFields, rightKey)
        else if (outer) then
          concat(
            localLeftWith(probe, index, build, leftKey, rightKey, kind),
            leftFields,
            rightFields,
            rightKey,
          )
        else matchWith(probe, index, build, leftKey, rightKey, kind),
    )
    (
      outputFields(leftFields, rightFields, rightKey),
      if (matched.isEmpty) then Vector(empty(leftFields, rightFields, rightKey)) else matched,
    )

  /** Left outer hash join. A null key is kept, unmatched. A missing partner is invalid. */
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
      hashSingleNode(
        left,
        leftFields,
        rightFields,
        rightKey,
        partitions,
        eval,
        probe => localLeftWith(probe, index, prototype, leftKey, rightKey, kind),
      )
    else
      val longKey = hashedLong(kind)
      val width = math.max(partitions, 1)
      // All-valid left keys take the plain split, exactly as an inner join; null keys are
      // carried to part 0 only when the probe actually has one.
      val leftParts =
        WideExchange.hold(
          split(left, leftKey, kind, width, carryNulls = !allValid(left, leftKey)),
          longKey,
          conf,
        )
      val rightParts =
        WideExchange.hold(split(right, rightKey, kind, width, carryNulls = false), longKey, conf)
      val batches = eval(
        (0 until width).toVector,
        part =>
          concat(
            localLeft(leftParts(part), rightParts(part), prototype, leftKey, rightKey, kind),
            leftFields,
            rightFields,
            rightKey,
          ),
      )
      (fields, batches)

  def broadcastLeft(
      left: Seq[ColumnBatch],
      right: Seq[ColumnBatch],
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      leftKey: Int,
      rightKey: Int,
      eval: BucketEval = sequential,
  ): (Vector[ColumnField], ColumnBatch) =
    broadcastLeftBatches(left, right, leftFields, rightFields, leftKey, rightKey, eval) match
      case (fields, matched) => (fields, concat(matched, leftFields, rightFields, rightKey))

  def broadcastLeftBatches(
      left: Seq[ColumnBatch],
      right: Seq[ColumnBatch],
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      leftKey: Int,
      rightKey: Int,
      eval: BucketEval = sequential,
  ): (Vector[ColumnField], Vector[ColumnBatch]) =
    broadcastCore(left, right, leftFields, rightFields, leftKey, rightKey, eval, outer = true)

  /** Left columns, then right columns except the key. */
  def outputFields(
      left: Vector[ColumnField],
      right: Vector[ColumnField],
      rightKey: Int,
  ): Vector[ColumnField] =
    left ++ right.zipWithIndex.collect { case (field, ordinal) if ordinal != rightKey => field }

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
      if (build.length == 0) then
        Seq(preserve(probe, prototype, buildKey, new Array[Boolean](probe.length)))
      else leftProbe(probe, buildIndex(build, buildKey, kind), build, probeKey, buildKey, kind)

  private def localLeftWith(
      probe: ColumnBatch,
      index: BuildIndex,
      prototype: ColumnBatch,
      probeKey: Int,
      buildKey: Int,
      kind: ColumnKind,
  ): Seq[ColumnBatch] =
    leftProbe(probe, index, prototype, probeKey, buildKey, kind)

  /** One probe batch against one built index: matched rows first, then unmatched rows. */
  private def leftProbe(
      probe: ColumnBatch,
      index: BuildIndex,
      prototype: ColumnBatch,
      probeKey: Int,
      buildKey: Int,
      kind: ColumnKind,
  ): Seq[ColumnBatch] =
    if (probe.length == 0) then Seq.empty[ColumnBatch]
    else if (prototype.length == 0) then
      Seq(preserve(probe, prototype, buildKey, new Array[Boolean](probe.length)))
    else
      val (buildAt, probeAt, rows) =
        probeIndices(probe, index, prototype, probeKey, buildKey, kind)
      Seq(leftJoin(probe, prototype, buildAt, probeAt, rows, buildKey))

  /**
   * One output batch per probe batch for a left outer join: matched rows first, then unmatched
   * rows, in probe order within each part. When both parts are non-empty the output columns are
   * gathered once into final arrays instead of building two batches and concatenating them.
   */
  private def leftJoin(
      probe: ColumnBatch,
      build: ColumnBatch,
      buildAt: Array[Int],
      probeAt: Array[Int],
      rows: Int,
      buildKey: Int,
  ): ColumnBatch =
    val hits = new Array[Boolean](probe.length)
    markHits(hits, probeAt, rows)
    if (rows == 0) then preserve(probe, build, buildKey, hits)
    else
      val combined = new Array[Int](rows + probe.length)
      System.arraycopy(probeAt, 0, combined, 0, rows)
      var at = rows
      var row = 0
      while (row < probe.length) {
        if (!hits(row)) then
          combined(at) = row
          at += 1
        row += 1
      }
      if (at == rows) then gather(probe, build, buildAt, probeAt, rows, buildKey, None)
      else
        val length = at
        val places = new AbsentColumns(length)
        val probeColumns = gatherSide(probe.columns, combined, length, false, places)
        // Tail slots read build row 0 and are invalidated below, so the gathered length is
        // already `length`; only the validity bits at/after `rows` need clearing.
        val extended = new Array[Int](length)
        System.arraycopy(buildAt, 0, extended, 0, rows)
        java.util.Arrays.fill(extended, rows, length, 0)
        val buildColumns =
          build.columns.zipWithIndex.collect {
            case (column, ordinal) if ordinal != buildKey =>
              if (places.isAllAbsent(column)) then places.column(column, length)
              else
                val gathered = ColumnBatches.gather(column, extended, length, length)
                clearTail(gathered.validity, rows)
                gathered
          }
        val out = probeColumns ++ buildColumns
        new ColumnBatch(out.map(_.logicalType), out, length)

  /** Clear validity bits at/after `live` in a freshly gathered column, before publication. */
  private def clearTail(validity: Validity, live: Int): Unit =
    var row = live
    while (row < validity.capacity) { Validity.clearBit(validity.words, row); row += 1 }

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
    val (buildAt, probeAt, rows) = probeIndices(probe, index, build, probeKey, buildKey, kind)
    gather(probe, build, buildAt, probeAt, rows, buildKey, hit)

  /** Match indices only, without gathering: the left join gathers once from these. */
  private def probeIndices(
      probe: ColumnBatch,
      index: BuildIndex,
      build: ColumnBatch,
      probeKey: Int,
      buildKey: Int,
      kind: ColumnKind,
  ): (Array[Int], Array[Int], Int) =
    index match
      case LongIndex(table) =>
        table.writeIndices(longHashKey(probe, probeKey, kind))
      case IntIndex(table) =>
        val side = indexed(probe, probeKey, kind)
        joinedIndices(
          table.write(ColumnHash.int32At(side, 0), ColumnHash.int32At(side, 1)),
          decimal = false,
        )
      case DecimalIndex(table) =>
        val side = indexed(probe, probeKey, kind)
        joinedIndices(
          table.write(ColumnHash.decimalAt(side, 0), ColumnHash.int64At(side, 1)),
          decimal = true,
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

  private def joinedIndices(joined: ColumnBatch, decimal: Boolean): (Array[Int], Array[Int], Int) =
    val matched = joined.length
    if (decimal) then
      val buildValues = ColumnHash.int64At(joined, 1).values
      val probeValues = ColumnHash.int64At(joined, 2).values
      (
        Array.tabulate(matched)(row => buildValues(row).toInt),
        Array.tabulate(matched)(row => probeValues(row).toInt),
        matched,
      )
    else
      val buildValues = ColumnHash.int32At(joined, 1).values
      val probeValues = ColumnHash.int32At(joined, 2).values
      (
        Array.tabulate(matched)(row => buildValues(row)),
        Array.tabulate(matched)(row => probeValues(row)),
        matched,
      )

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
    hit.foreach(flags => markHits(flags, probeAt, rows))
    val placeholders = new AbsentColumns(rows)
    val probeColumns =
      gatherSide(probe.columns, probeAt, rows, identity(probeAt, rows, probe.length), placeholders)
    val buildColumns =
      gatherSide(
        build.columns.zipWithIndex.collect {
          case (column, ordinal) if ordinal != buildKey => column
        },
        buildAt,
        rows,
        identity(buildAt, rows, build.length),
        placeholders,
      )
    val out = probeColumns ++ buildColumns
    new ColumnBatch(out.map(_.logicalType), out, rows)

  /** Mark every probe row hit by a match. */
  private def markHits(flags: Array[Boolean], probeAt: Array[Int], rows: Int): Unit =
    var mark = 0
    while (mark < rows) { flags(probeAt(mark)) = true; mark += 1 }

  /** Columns gathered at `at`, unchanged when `at` is the identity order. */
  private def gatherSide(
      columns: IndexedSeq[Column],
      at: Array[Int],
      count: Int,
      isIdentity: Boolean,
      placeholders: AbsentColumns,
  ): IndexedSeq[Column] =
    if isIdentity then columns
    else
      columns.map { column =>
        if placeholders.isAllAbsent(column) then placeholders.column(column, count)
        else ColumnBatches.gather(column, at, count, count)
      }

  private def sourcesOf[A <: Column](
      batches: Vector[ColumnBatch],
      ordinal: Int,
      kind: String,
  )(extract: PartialFunction[Column, A]): Vector[A] =
    val found = batches.map(batch => ColumnKernel.columnAt(batch, ordinal)).collect(extract)
    if found.length != batches.length then
      throw new IllegalArgumentException(s"column $ordinal is not $kind")
    found

  /** Copy `rows` into the output at `atStart`. A hole keeps its slot with the bit clear. */
  private inline def scatterSpan(
      rows: Array[Int],
      count: Int,
      atStart: Int,
      whole: Boolean,
      live: Boolean,
      sourceWords: Array[Long],
  )(inline write: (Int, Int) => Unit, inline mark: Int => Unit): Int =
    if whole || live then
      var index = 0
      var at = atStart
      while index < count do
        write(at, rows(index))
        if !whole then mark(at)
        at += 1
        index += 1
      at
    else
      var index = 0
      var at = atStart
      while index < count do
        val row = rows(index)
        if Validity.isSet(sourceWords, row) then
          write(at, row)
          mark(at)
        at += 1
        index += 1
      at

  private inline def scatterValues[C <: Column, A](
      sources: Vector[C],
      owned: Array[Array[Array[Int]]],
      totals: Array[Int],
      absent: AbsentColumns,
      inline valuesOf: C => Array[A],
      inline validityOf: C => Validity,
      inline mapValue: A => A,
      inline absentValues: AbsentColumns => Array[A],
  )(
      inline build: (Array[A], Validity, Int) => Column,
  )(using ClassTag[C], ClassTag[A]): Vector[Column] =
    if sources.forall(source => !Validity.anySet(validityOf(source).words, source.length)) then
      val values = absentValues(absent)
      val validity = absent.validity
      Vector.tabulate(totals.length) { part =>
        val total = totals(part)
        build(values, validity, total)
      }
    else scatterPresent(sources, owned, totals, valuesOf, validityOf, mapValue)(build)

  /** Per-source fully-present flags and whether every source is fully present. */
  private inline def liveFlags[C <: Column](
      sources: Vector[C],
      inline validityOf: C => Validity,
  )(using ClassTag[C]): (Array[Boolean], Boolean) =
    val array = sources.toArray
    val live = new Array[Boolean](array.length)
    var index = 0
    while (index < array.length) {
      live(index) = Validity.livePresent(validityOf(array(index)), array(index).length)
      index += 1
    }
    (live, live.forall(present => present))

  private inline def scatterPresent[C <: Column, A](
      sources: Vector[C],
      owned: Array[Array[Array[Int]]],
      totals: Array[Int],
      inline valuesOf: C => Array[A],
      inline validityOf: C => Validity,
      inline mapValue: A => A,
  )(
      inline build: (Array[A], Validity, Int) => Column,
  )(using ClassTag[C], ClassTag[A]): Vector[Column] =
    val width = totals.length
    val (live, whole) = liveFlags(sources, validityOf)
    val sourceArray = sources.toArray
    val outputs = totals.map(total => new Array[A](total))
    val bitWords =
      if whole then Array.empty[Array[Long]]
      else totals.map(total => Validity.allocate(total))
    var part = 0
    while part < width do
      val out = outputs(part)
      val words = if whole then Array.emptyLongArray else bitWords(part)
      var at = 0
      var batchIndex = 0
      while batchIndex < sourceArray.length do
        val rows = owned(batchIndex)(part)
        val count = rows.length
        if count > 0 then
          val source = sourceArray(batchIndex)
          val values = valuesOf(source)
          val sourceWords = validityOf(source).words
          at = scatterSpan(rows, count, at, whole, live(batchIndex), sourceWords)(
            (output, row) => out(output) = mapValue(values(row)),
            output => Validity.setBit(words, output),
          )
        batchIndex += 1
      part += 1
    Vector.tabulate(width) { part =>
      build(outputs(part), partValidity(whole, bitWords, part, totals(part)), totals(part))
    }

  /** One scatter case: extract the typed sources, then scatter with identity values. */
  private inline def scatterTyped[C <: Column, A](
      batches: Vector[ColumnBatch],
      ordinal: Int,
      owned: Array[Array[Array[Int]]],
      totals: Array[Int],
      absent: AbsentColumns,
      kind: String,
      inline valuesOf: C => Array[A],
      inline absentOf: AbsentColumns => Array[A],
      inline build: (Array[A], Validity, Int) => Column,
      inline mapValue: A => A = (a: A) => a,
  )(using ClassTag[C], ClassTag[A]): Vector[Column] =
    scatterValues(
      sourcesOf[C](batches, ordinal, kind) { case column: C => column },
      owned,
      totals,
      absent,
      valuesOf,
      _.validity,
      mapValue,
      absentOf,
    )(build)

  private def scatterColumn(
      ordinal: Int,
      batches: Vector[ColumnBatch],
      owned: Array[Array[Array[Int]]],
      totals: Array[Int],
      absent: AbsentColumns,
  ): Vector[Column] =
    ColumnKernel.columnAt(
      batches.headOption.getOrElse(throw new IllegalArgumentException("scatter needs a batch")),
      ordinal,
    ) match
      case _: Int32Column =>
        scatterTyped[Int32Column, Int](
          batches,
          ordinal,
          owned,
          totals,
          absent,
          "Int32",
          _.values,
          a => a.ints,
          (values, validity, length) => Int32Column.of(values, validity, length),
        )
      case _: Int64Column =>
        scatterTyped[Int64Column, Long](
          batches,
          ordinal,
          owned,
          totals,
          absent,
          "Int64",
          _.values,
          a => a.longs,
          (values, validity, length) => Int64Column.of(values, validity, length),
        )
      case _: Float64Column =>
        scatterTyped[Float64Column, Double](
          batches,
          ordinal,
          owned,
          totals,
          absent,
          "Float64",
          _.values,
          a => a.doubles,
          (values, validity, length) => Float64Column.of(values, validity, length),
        )
      case _: Float32Column =>
        scatterTyped[Float32Column, Float](
          batches,
          ordinal,
          owned,
          totals,
          absent,
          "Float32",
          _.values,
          a => a.floats,
          (values, validity, length) => Float32Column.of(values, validity, length),
        )
      case _: BoolColumn =>
        scatterTyped[BoolColumn, Byte](
          batches,
          ordinal,
          owned,
          totals,
          absent,
          "Bool",
          _.values,
          a => a.bytes,
          (values, validity, length) => BoolColumn.of(values, validity, length),
          value => ((value.toInt | -value.toInt) >>> 31).toByte,
        )
      case _: DictUtf8Column =>
        val sources = sourcesOf[DictUtf8Column](batches, ordinal, "Utf8") {
          case column: DictUtf8Column => column
        }
        scatterUtf8(sources, owned, totals, absent)
      case _: DecimalColumn =>
        val sources = sourcesOf[DecimalColumn](batches, ordinal, "Decimal") {
          case column: DecimalColumn => column
        }
        val first = sources.headOption.getOrElse {
          throw new IllegalArgumentException("decimal scatter needs a column")
        }
        require(
          sources.forall(source =>
            source.precision == first.precision && source.scale == first.scale,
          ),
          "cannot scatter decimals with different precision or scale",
        )
        scatterValues[DecimalColumn, Long](
          sources,
          owned,
          totals,
          absent,
          _.values,
          _.validity,
          v => v,
          a => a.longs,
        )((values, validity, length) =>
          DecimalColumn.trusted(first.precision, first.scale, values, validity, length),
        )
      case _: DateColumn =>
        scatterTyped[DateColumn, Int](
          batches,
          ordinal,
          owned,
          totals,
          absent,
          "Date",
          _.values,
          a => a.ints,
          (values, validity, length) => DateColumn.of(values, validity, length),
        )
      case _: TimestampColumn =>
        scatterTyped[TimestampColumn, Long](
          batches,
          ordinal,
          owned,
          totals,
          absent,
          "Timestamp",
          _.values,
          a => a.longs,
          (values, validity, length) => TimestampColumn.of(values, validity, length),
        )
      case _: TimeColumn =>
        scatterTyped[TimeColumn, Long](
          batches,
          ordinal,
          owned,
          totals,
          absent,
          "Time",
          _.values,
          a => a.longs,
          (values, validity, length) => TimeColumn.of(values, validity, length),
        )
      case other =>
        throw new IllegalArgumentException(s"unsupported join column ${other.logicalType}")

  private def scatterUtf8(
      sources: Vector[DictUtf8Column],
      owned: Array[Array[Array[Int]]],
      totals: Array[Int],
      absent: AbsentColumns,
  ): Vector[DictUtf8Column] =
    if sources.forall(source => !Validity.anySet(source.validity.words, source.length)) then
      val empty = Array.empty[String]
      val codes = absent.ints
      val validity = absent.validity
      Vector.tabulate(totals.length) { part =>
        val total = totals(part)
        DictUtf8Column.of(empty, codes, validity, total)
      }
    else scatterPresentUtf8(sources, owned, totals)

  private def scatterPresentUtf8(
      sources: Vector[DictUtf8Column],
      owned: Array[Array[Array[Int]]],
      totals: Array[Int],
  ): Vector[DictUtf8Column] =
    val width = totals.length
    val (live, whole) = liveFlags[DictUtf8Column](sources, _.validity)
    val sourceArray = sources.toArray
    val outputs = totals.map(total => new Array[Int](total))
    val bitWords =
      if whole then Array.empty[Array[Long]]
      else totals.map(total => Validity.allocate(total))
    val head = sourceArray.headOption
      .getOrElse(throw new IllegalArgumentException("utf8 scatter needs a column"))
      .dictionary
    val same = sources.forall(source => ColumnBatches.sameDictionary(source.dictionary, head))
    val dictionaries = new Array[Array[String]](width)
    var part = 0
    while part < width do
      val out = outputs(part)
      val words = if whole then Array.emptyLongArray else bitWords(part)
      val builder = DictUtf8Column.Words.empty
      var at = 0
      var batchIndex = 0
      while batchIndex < sourceArray.length do
        val rows = owned(batchIndex)(part)
        val count = rows.length
        if count > 0 then
          val source = sourceArray(batchIndex)
          val codes = source.codes
          val sourceWords = source.validity.words
          if same then
            at = scatterSpan(rows, count, at, whole, live(batchIndex), sourceWords)(
              (output, row) => out(output) = codes(row),
              output => Validity.setBit(words, output),
            )
          else
            val dictionary = source.dictionary
            val remap = new Array[Int](dictionary.length)
            // Intern only codes this part writes; the source dictionary is the whole batch.
            at = scatterSpan(rows, count, at, whole, live(batchIndex), sourceWords)(
              (output, row) => {
                val old = codes(row)
                var mapped = remap(old)
                if mapped == 0 then
                  mapped = builder.intern(dictionary(old)) + 1
                  remap(old) = mapped
                out(output) = mapped - 1
              },
              output => Validity.setBit(words, output),
            )
        batchIndex += 1
      dictionaries(part) = if same then head else builder.toArray
      part += 1
    Vector.tabulate(width) { part =>
      DictUtf8Column.of(
        dictionaries(part),
        outputs(part),
        partValidity(whole, bitWords, part, totals(part)),
        totals(part),
      )
    }

  private def partValidity(
      whole: Boolean,
      bitWords: Array[Array[Long]],
      part: Int,
      total: Int,
  ): Validity =
    if whole then Validity.prefixValid(total, total) else Validity.fromWords(bitWords(part), total)

  private def indexed(batch: ColumnBatch, keyOrdinal: Int, kind: ColumnKind): ColumnBatch =
    val rows = batch.length
    val (key, index) = kind match
      case ColumnKind.Int64 | ColumnKind.Timestamp | ColumnKind.Time =>
        (
          longHashKey(batch, keyOrdinal, kind),
          Int64Column.of(Array.tabulate(rows)(_.toLong), Validity.allValid(rows), rows),
        )
      case ColumnKind.Decimal(_, _) =>
        (
          ColumnHash.decimalAt(batch, keyOrdinal),
          Int64Column.of(Array.tabulate(rows)(_.toLong), Validity.allValid(rows), rows),
        )
      case _ =>
        (
          intHashKey(batch, keyOrdinal, kind),
          Int32Column.of(Array.tabulate(rows)(row => row), Validity.allValid(rows), rows),
        )
    new ColumnBatch(Vector(key.logicalType, index.logicalType), Vector(key, index), rows)

  /** True when every row of the key column in every batch is valid (one word scan per batch). */
  private def allValid(batches: Seq[ColumnBatch], keyOrdinal: Int): Boolean =
    batches.forall(batch =>
      Validity.livePresent(ColumnKernel.columnAt(batch, keyOrdinal).validity, batch.length),
    )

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
    inline def fill(words: Array[Long], dense: Boolean)(inline hashAt: Int => Int): Boolean =
      fillBuckets(rows, words, width, mask, of, counts, dense, carryNulls)(hashAt)
    val allPresent = kind match
      case ColumnKind.Int64 | ColumnKind.Timestamp | ColumnKind.Time =>
        val key = longHashKey(batch, keyOrdinal, kind)
        fill(key.validity.words, true) { row =>
          val value = key.values(row)
          (value ^ (value >>> 32)).toInt
        }
      case ColumnKind.Decimal(_, _) =>
        val key = ColumnHash.decimalAt(batch, keyOrdinal)
        fill(key.validity.words, false)(row => DecimalRules.hash(key.values(row), key.scale))
      case ColumnKind.Binary =>
        val key = WideJoinMatches.binaryAt(batch, keyOrdinal)
        fill(key.validity.words, false)(row =>
          BinaryKey.hashBinary(key.bytes, key.offsets(row), key.offsets(row + 1)),
        )
      case ColumnKind.Uuid =>
        val key = WideJoinMatches.uuidAt(batch, keyOrdinal)
        fill(key.validity.words, false)(row => BinaryKey.hashUuid(key.msbs(row), key.lssbs(row)))
      case _ =>
        val key = intHashKey(batch, keyOrdinal, kind)
        fill(key.validity.words, true)(row => key.values(row))
    val owned = Array.tabulate(width)(part => new Array[Int](counts(part)))
    val filled = new Array[Int](width)
    of.indices.foreach { row =>
      val part = of(row)
      if allPresent || part >= 0 then
        owned(part)(filled(part)) = row
        filled(part) += 1
    }
    owned

  private def splitLegacy(
      batches: Vector[ColumnBatch],
      keyOrdinal: Int,
      kind: ColumnKind,
      width: Int,
      carryNulls: Boolean,
  ): Array[Seq[ColumnBatch]] =
    val parts = Array.fill(width)(Seq.empty[ColumnBatch])
    val mask = if (width & (width - 1)) == 0 then width - 1 else -1
    batches.foreach { batch =>
      val counts = new Array[Int](width)
      val owned = partitionRows(batch, keyOrdinal, kind, width, mask, counts, carryNulls)
      var part = 0
      while part < width do
        if counts(part) > 0 then parts(part) = parts(part) :+ gatherRows(batch, owned(part))
        part += 1
    }
    parts

  /** One scatter per column into one batch per part. A null key is dropped. */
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
    val mask = if (width & (width - 1)) == 0 then width - 1 else -1
    val totals = new Array[Int](width)
    val ownedByBatch = new Array[Array[Array[Int]]](batchArray.length)
    var batchIndex = 0
    while batchIndex < batchArray.length do
      val batch = batchArray(batchIndex)
      val counts = new Array[Int](width)
      val owned = partitionRows(batch, keyOrdinal, kind, width, mask, counts, carryNulls)
      ownedByBatch(batchIndex) = owned
      counts.zipWithIndex.foreach { case (count, part) => totals(part) += count }
      batchIndex += 1
    val maxTotal = totals.foldLeft(0)((high, total) => if total > high then total else high)
    val absent = new AbsentColumns(maxTotal)
    val columns = Array.tabulate(schema.size)(ordinal =>
      scatterColumn(ordinal, batches, ownedByBatch, totals, absent).toArray,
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
    val chosen = (0 until probe.length).filterNot(row => hit(row)).toArray
    val length = chosen.length
    if (length == 0) then new ColumnBatch(Vector.empty, Vector.empty, 0)
    else
      val placeholders = new AbsentColumns(length)
      val out = gatherSide(probe.columns, chosen, length, false, placeholders) ++
        prototype.columns.zipWithIndex.collect {
          case (column, ordinal) if ordinal != buildKey =>
            placeholders.column(column, length)
        }
      new ColumnBatch(out.map(_.logicalType), out, length)

  private def gatherRows(batch: ColumnBatch, rows: Array[Int]): ColumnBatch =
    if identity(rows, rows.length, batch.length) then batch
    else
      val placeholders = new AbsentColumns(rows.length)
      val columns = gatherSide(batch.columns, rows, rows.length, false, placeholders)
      new ColumnBatch(columns.map(_.logicalType), columns, rows.length)

  private def identity(rows: Array[Int], count: Int, sourceLength: Int): Boolean =
    if count != sourceLength then false
    else
      var slot = 0
      var same = true
      while (slot < count && same) {
        if (rows(slot) != slot) then same = false
        slot += 1
      }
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
    case ColumnKind.Date => DateColumn.of(Array.emptyIntArray, Validity.allValid(0), 0)
    case ColumnKind.Timestamp => TimestampColumn.of(Array.emptyLongArray, Validity.allValid(0), 0)
    case ColumnKind.Time => TimeColumn.of(Array.emptyLongArray, Validity.allValid(0), 0)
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
      case (ColumnKind.Int32, ColumnKind.Int32) | (ColumnKind.Int64, ColumnKind.Int64) |
          (ColumnKind.Date, ColumnKind.Date) | (ColumnKind.Timestamp, ColumnKind.Timestamp) |
          (ColumnKind.Time, ColumnKind.Time) | (ColumnKind.Binary, ColumnKind.Binary) |
          (ColumnKind.Uuid, ColumnKind.Uuid) |
          (ColumnKind.Decimal(_, _), ColumnKind.Decimal(_, _)) =>
        kind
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
          case other => mismatch(ordinal, other, "Date")
      case _ => ColumnHash.int32At(batch, ordinal)

  /** Microseconds share the long hash. The view is read-only and is not the output column. */
  private def longHashKey(batch: ColumnBatch, ordinal: Int, kind: ColumnKind): Int64Column =
    kind match
      case ColumnKind.Timestamp =>
        ColumnKernel.columnAt(batch, ordinal) match
          case stamps: TimestampColumn =>
            Int64Column.of(stamps.values, stamps.validity, stamps.length)
          case other => mismatch(ordinal, other, "Timestamp")
      case ColumnKind.Time =>
        ColumnKernel.columnAt(batch, ordinal) match
          case times: TimeColumn => Int64Column.of(times.values, times.validity, times.length)
          case other => mismatch(ordinal, other, "Time")
      case _ => ColumnHash.int64At(batch, ordinal)

  private def mismatch(ordinal: Int, other: Column, expected: String): Nothing =
    throw new IllegalArgumentException(
      s"column $ordinal is ${other.logicalType}, expected $expected",
    )
