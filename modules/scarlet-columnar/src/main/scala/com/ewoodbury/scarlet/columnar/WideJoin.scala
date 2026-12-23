package com.ewoodbury.scarlet.columnar

import scala.reflect.ClassTag

import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, DecimalRules, EngineConfig}

/**
 * Inner join of wide batches on one int, long, decimal, date, timestamp, time, binary, or uuid
 * key.
 *
 * The int, long, and decimal match is the existing hash join kernel. Binary and uuid keys build
 * their own open-addressed chain table, hashing bytes or both uuid halves and comparing by value.
 * Each side's value column is the row index, so payload columns are copied by that index. A null
 * key is not inserted and is not probed. A null payload is copied.
 *
 * Hash mode joins each shuffle bucket with itself and returns one output batch per bucket,
 * including an empty bucket. `eval` runs the per-bucket join; the default is sequential. When
 * spill is on, a hash bucket whose int or long build estimate is over the spill budget is written
 * with the existing spill store and read back. Float, bool, and float32 columns stay in memory.
 * Spill off writes nothing. Broadcast mode hashes the right side once and probes every left batch.
 * Output is every left column, then every right column except the key. A left outer join keeps
 * each present left key. A missing partner is invalid. A stored zero stays present.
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
    val longKey = hashedLong(kind)
    val width = math.max(partitions, 1)
    val leftParts = WideExchange.hold(split(left, leftKey, kind, width), longKey, conf)
    val rightParts = WideExchange.hold(split(right, rightKey, kind, width), longKey, conf)
    val fields = outputFields(leftFields, rightFields, rightKey)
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

  def broadcast(
      left: Seq[ColumnBatch],
      right: Seq[ColumnBatch],
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      leftKey: Int,
      rightKey: Int,
  ): (Vector[ColumnField], ColumnBatch) =
    val kind = keyKind(leftFields, rightFields, leftKey, rightKey)
    val build = concat(right, rightFields, Vector.empty, -1)
    val matched = left.iterator
      .filter(_.length > 0)
      .flatMap { probe =>
        local(Seq(probe), Seq(build), leftKey, rightKey, kind)
      }
      .toSeq
    (
      outputFields(leftFields, rightFields, rightKey),
      concat(matched, leftFields, rightFields, rightKey),
    )

  /**
   * Left outer hash join. Hash and broadcast name the same multiset. A null key is dropped. A
   * missing partner is invalid, and a stored zero stays present.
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
    val longKey = hashedLong(kind)
    val width = math.max(partitions, 1)
    val prototype = concat(right, rightFields, Vector.empty, -1)
    val leftParts = WideExchange.hold(split(left, leftKey, kind, width), longKey, conf)
    val rightParts = WideExchange.hold(split(right, rightKey, kind, width), longKey, conf)
    val fields = outputFields(leftFields, rightFields, rightKey)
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

  /** Left outer broadcast join. The build is hashed once and probed from every left batch. */
  def broadcastLeft(
      left: Seq[ColumnBatch],
      right: Seq[ColumnBatch],
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      leftKey: Int,
      rightKey: Int,
  ): (Vector[ColumnField], ColumnBatch) =
    val kind = keyKind(leftFields, rightFields, leftKey, rightKey)
    val prototype = concat(right, rightFields, Vector.empty, -1)
    val matched = left.iterator
      .filter(_.length > 0)
      .flatMap { probe =>
        localLeft(Seq(probe), Seq(prototype), prototype, leftKey, rightKey, kind)
      }
      .toSeq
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
      val extra = preserve(probe, prototype, probeKey, buildKey, hits)
      matched.filter(_.length > 0).toVector ++ Option.when(extra.length > 0)(extra)

  private def matchRows(
      probe: ColumnBatch,
      build: ColumnBatch,
      probeKey: Int,
      buildKey: Int,
      kind: ColumnKind,
      hit: Option[Array[Boolean]] = None,
  ): ColumnBatch =
    val (buildAt, probeAt, rows) = kind match
      case ColumnKind.Binary => binaryMatches(probe, build, probeKey, buildKey)
      case ColumnKind.Uuid => uuidMatches(probe, build, probeKey, buildKey)
      case ColumnKind.Int64 | ColumnKind.Timestamp | ColumnKind.Time =>
        LongHashJoin.innerIndices(
          longHashKey(build, buildKey, kind),
          longHashKey(probe, probeKey, kind),
        )
      case _ =>
        val probeSide = HashJoin.JoinSide(indexed(probe, probeKey, kind), 0, 1)
        val buildSide = HashJoin.JoinSide(indexed(build, buildKey, kind), 0, 1)
        val joined = kind match
          case ColumnKind.Int32 | ColumnKind.Date =>
            HashJoin.innerInt32(buildSide, probeSide)
          case ColumnKind.Decimal(_, _) =>
            DecimalHashJoin.inner(buildSide, probeSide)
          case other =>
            throw new IllegalArgumentException(
              "wide join key must be int, long, decimal, date, timestamp, time, binary, " +
                s"or uuid, found $other",
            )
        val matched = joined.length
        val buildRows = new Array[Int](matched)
        val probeRows = new Array[Int](matched)
        if (decimalKind(kind)) then
          val foundBuild = ColumnHash.int64At(joined, 1).values
          val foundProbe = ColumnHash.int64At(joined, 2).values
          var row = 0
          while (row < matched) {
            buildRows(row) = foundBuild(row).toInt
            probeRows(row) = foundProbe(row).toInt
            row += 1
          }
        else
          val foundBuild = ColumnHash.int32At(joined, 1).values
          val foundProbe = ColumnHash.int32At(joined, 2).values
          var row = 0
          while (row < matched) {
            buildRows(row) = foundBuild(row)
            probeRows(row) = foundProbe(row)
            row += 1
          }
        (buildRows, probeRows, matched)
    hit.foreach { flags =>
      var mark = 0
      while (mark < rows) {
        flags(probeAt(mark)) = true
        mark += 1
      }
    }
    val probeColumns =
      if identity(probeAt, rows, probe.length) then probe.columns
      else probe.columns.map(ColumnBatches.gather(_, probeAt, rows, rows))
    val buildColumns =
      if identity(buildAt, rows, build.length) then
        build.columns.zipWithIndex.collect {
          case (column, ordinal) if ordinal != buildKey => column
        }
      else
        build.columns.zipWithIndex.collect {
          case (column, ordinal) if ordinal != buildKey =>
            ColumnBatches.gather(column, buildAt, rows, rows)
        }
    val out = probeColumns ++ buildColumns
    new ColumnBatch(out.map(_.logicalType), out, rows)

  private def sourcesOf[A <: Column](
      batches: Vector[ColumnBatch],
      ordinal: Int,
      kind: String,
  )(extract: PartialFunction[Column, A]): Vector[A] =
    val found = batches.map(batch => ColumnKernel.columnAt(batch, ordinal)).collect(extract)
    if found.length != batches.length then
      throw new IllegalArgumentException(s"column $ordinal is not $kind")
    found

  private inline def scatterValues[C <: Column, A](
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
    val sourceArray = sources.toArray
    val whole = sources.forall(source => Validity.livePresent(validityOf(source), source.length))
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
          if whole then
            var index = 0
            while index < count do
              out(at) = mapValue(values(rows(index)))
              at += 1
              index += 1
          else if Validity.livePresent(sourceWords, source.length) then
            var index = 0
            while index < count do
              out(at) = mapValue(values(rows(index)))
              Validity.setBit(words, at)
              at += 1
              index += 1
          else
            var index = 0
            while index < count do
              val row = rows(index)
              if Validity.isSet(sourceWords, row) then
                out(at) = mapValue(values(row))
                Validity.setBit(words, at)
              at += 1
              index += 1
        batchIndex += 1
      part += 1
    Vector.tabulate(width) { part =>
      val validity =
        if whole then Validity.prefixValid(totals(part), totals(part))
        else Validity.fromWords(bitWords(part), totals(part))
      build(outputs(part), validity, totals(part))
    }

  private def scatterColumn(
      ordinal: Int,
      batches: Vector[ColumnBatch],
      owned: Array[Array[Array[Int]]],
      totals: Array[Int],
  ): Vector[Column] =
    ColumnKernel.columnAt(
      batches.headOption.getOrElse(throw new IllegalArgumentException("scatter needs a batch")),
      ordinal,
    ) match
      case _: Int32Column =>
        val sources = sourcesOf[Int32Column](batches, ordinal, "Int32") {
          case column: Int32Column => column
        }
        scatterValues[Int32Column, Int](sources, owned, totals, _.values, _.validity, v => v)(
          (values, validity, length) => Int32Column.of(values, validity, length),
        )
      case _: Int64Column =>
        val sources = sourcesOf[Int64Column](batches, ordinal, "Int64") {
          case column: Int64Column => column
        }
        scatterValues[Int64Column, Long](sources, owned, totals, _.values, _.validity, v => v)(
          (values, validity, length) => Int64Column.of(values, validity, length),
        )
      case _: Float64Column =>
        val sources = sourcesOf[Float64Column](batches, ordinal, "Float64") {
          case column: Float64Column => column
        }
        scatterValues[Float64Column, Double](sources, owned, totals, _.values, _.validity, v => v)(
          (values, validity, length) => Float64Column.of(values, validity, length),
        )
      case _: Float32Column =>
        val sources = sourcesOf[Float32Column](batches, ordinal, "Float32") {
          case column: Float32Column => column
        }
        scatterValues[Float32Column, Float](sources, owned, totals, _.values, _.validity, v => v)(
          (values, validity, length) => Float32Column.of(values, validity, length),
        )
      case _: BoolColumn =>
        val sources = sourcesOf[BoolColumn](batches, ordinal, "Bool") { case column: BoolColumn =>
          column
        }
        scatterValues[BoolColumn, Byte](
          sources,
          owned,
          totals,
          _.values,
          _.validity,
          value => if value != 0 then 1.toByte else 0.toByte,
        )((values, validity, length) => BoolColumn.of(values, validity, length))
      case _: DictUtf8Column =>
        val sources = sourcesOf[DictUtf8Column](batches, ordinal, "Utf8") {
          case column: DictUtf8Column => column
        }
        scatterUtf8(sources, owned, totals)
      case _: DecimalColumn =>
        val sources = sourcesOf[DecimalColumn](batches, ordinal, "Decimal") {
          case column: DecimalColumn => column
        }
        val first = sources.headOption.getOrElse {
          throw new IllegalArgumentException("decimal scatter needs a column")
        }
        sources.foreach { source =>
          require(
            source.precision == first.precision && source.scale == first.scale,
            "cannot scatter decimals with different precision or scale",
          )
        }
        scatterValues[DecimalColumn, Long](sources, owned, totals, _.values, _.validity, v => v)(
          (values, validity, length) =>
            DecimalColumn.trusted(first.precision, first.scale, values, validity, length),
        )
      case _: DateColumn =>
        val sources = sourcesOf[DateColumn](batches, ordinal, "Date") { case column: DateColumn =>
          column
        }
        scatterValues[DateColumn, Int](sources, owned, totals, _.values, _.validity, v => v)(
          (values, validity, length) => DateColumn.of(values, validity, length),
        )
      case _: TimestampColumn =>
        val sources = sourcesOf[TimestampColumn](batches, ordinal, "Timestamp") {
          case column: TimestampColumn => column
        }
        scatterValues[TimestampColumn, Long](sources, owned, totals, _.values, _.validity, v => v)(
          (values, validity, length) => TimestampColumn.of(values, validity, length),
        )
      case _: TimeColumn =>
        val sources = sourcesOf[TimeColumn](batches, ordinal, "Time") { case column: TimeColumn =>
          column
        }
        scatterValues[TimeColumn, Long](sources, owned, totals, _.values, _.validity, v => v)(
          (values, validity, length) => TimeColumn.of(values, validity, length),
        )
      case other =>
        throw new IllegalArgumentException(s"unsupported join column ${other.logicalType}")

  private def scatterUtf8(
      sources: Vector[DictUtf8Column],
      owned: Array[Array[Array[Int]]],
      totals: Array[Int],
  ): Vector[DictUtf8Column] =
    val width = totals.length
    val sourceArray = sources.toArray
    val whole = sources.forall(source => Validity.livePresent(source.validity, source.length))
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
          val sourceWhole = whole || Validity.livePresent(sourceWords, source.length)
          if same then
            if whole then
              var index = 0
              while index < count do
                out(at) = codes(rows(index))
                at += 1
                index += 1
            else if sourceWhole then
              var index = 0
              while index < count do
                out(at) = codes(rows(index))
                Validity.setBit(words, at)
                at += 1
                index += 1
            else
              var index = 0
              while index < count do
                val row = rows(index)
                if Validity.isSet(sourceWords, row) then
                  out(at) = codes(row)
                  Validity.setBit(words, at)
                at += 1
                index += 1
          else
            val dictionary = source.dictionary
            val remap = new Array[Int](dictionary.length)
            if whole then
              var index = 0
              while index < count do
                val oldCode = codes(rows(index))
                var mapped = remap(oldCode)
                if mapped == 0 then
                  mapped = builder.intern(dictionary(oldCode)) + 1
                  remap(oldCode) = mapped
                out(at) = mapped - 1
                at += 1
                index += 1
            else if sourceWhole then
              var index = 0
              while index < count do
                val oldCode = codes(rows(index))
                var mapped = remap(oldCode)
                if mapped == 0 then
                  mapped = builder.intern(dictionary(oldCode)) + 1
                  remap(oldCode) = mapped
                out(at) = mapped - 1
                Validity.setBit(words, at)
                at += 1
                index += 1
            else
              var index = 0
              while index < count do
                val row = rows(index)
                if Validity.isSet(sourceWords, row) then
                  val oldCode = codes(row)
                  var mapped = remap(oldCode)
                  if mapped == 0 then
                    mapped = builder.intern(dictionary(oldCode)) + 1
                    remap(oldCode) = mapped
                  out(at) = mapped - 1
                  Validity.setBit(words, at)
                at += 1
                index += 1
        batchIndex += 1
      dictionaries(part) = if same then head else builder.toArray
      part += 1
    Vector.tabulate(width) { part =>
      val validity =
        if whole then Validity.prefixValid(totals(part), totals(part))
        else Validity.fromWords(bitWords(part), totals(part))
      DictUtf8Column.of(dictionaries(part), outputs(part), validity, totals(part))
    }

  private def binaryMatches(
      probe: ColumnBatch,
      build: ColumnBatch,
      probeKey: Int,
      buildKey: Int,
  ): (Array[Int], Array[Int], Int) =
    val probeColumn = binaryAt(probe, probeKey)
    val buildColumn = binaryAt(build, buildKey)
    val buildRows = build.length
    val cap = ColumnHash.tableSize(math.max(buildRows, 1))
    val mask = cap - 1
    val head = Array.fill(cap)(-1)
    val next = Array.fill(buildRows)(-1)
    var row = 0
    while row < buildRows do
      if buildColumn.isValid(row) then
        val hash = BinaryKey.hashBinary(
          buildColumn.bytes,
          buildColumn.offsets(row),
          buildColumn.offsets(row + 1),
        )
        var slot = ColumnHash.mix(hash) & mask
        var placed = false
        while !placed do
          val existing = head(slot)
          if existing < 0 then
            head(slot) = row
            placed = true
          else if binaryAt(buildColumn, existing, row) then
            next(row) = existing
            head(slot) = row
            placed = true
          else slot = (slot + 1) & mask
      row += 1
    var outCapacity = math.max(16, probe.length)
    var buildOut = new Array[Int](outCapacity)
    var probeOut = new Array[Int](outCapacity)
    var count = 0
    row = 0
    while row < probe.length do
      if probeColumn.isValid(row) then
        val hash = BinaryKey.hashBinary(
          probeColumn.bytes,
          probeColumn.offsets(row),
          probeColumn.offsets(row + 1),
        )
        var slot = ColumnHash.mix(hash) & mask
        var done = false
        while !done do
          val existing = head(slot)
          if existing < 0 then done = true
          else if binaryAt(buildColumn, existing, probeColumn, row) then
            var buildRow = existing
            while buildRow >= 0 do
              if count == outCapacity then
                outCapacity = ColumnHash.doubled(outCapacity)
                buildOut = java.util.Arrays.copyOf(buildOut, outCapacity)
                probeOut = java.util.Arrays.copyOf(probeOut, outCapacity)
              buildOut(count) = buildRow
              probeOut(count) = row
              count += 1
              buildRow = next(buildRow)
            done = true
          else slot = (slot + 1) & mask
      row += 1
    (
      java.util.Arrays.copyOf(buildOut, count),
      java.util.Arrays.copyOf(probeOut, count),
      count,
    )

  private def uuidMatches(
      probe: ColumnBatch,
      build: ColumnBatch,
      probeKey: Int,
      buildKey: Int,
  ): (Array[Int], Array[Int], Int) =
    val probeColumn = uuidAt(probe, probeKey)
    val buildColumn = uuidAt(build, buildKey)
    val buildRows = build.length
    val cap = ColumnHash.tableSize(math.max(buildRows, 1))
    val mask = cap - 1
    val head = Array.fill(cap)(-1)
    val next = Array.fill(buildRows)(-1)
    var row = 0
    while row < buildRows do
      if buildColumn.isValid(row) then
        val hash = BinaryKey.hashUuid(buildColumn.msbs(row), buildColumn.lssbs(row))
        var slot = ColumnHash.mix(hash) & mask
        var placed = false
        while !placed do
          val existing = head(slot)
          if existing < 0 then
            head(slot) = row
            placed = true
          else if uuidAt(buildColumn, existing, row) then
            next(row) = existing
            head(slot) = row
            placed = true
          else slot = (slot + 1) & mask
      row += 1
    var outCapacity = math.max(16, probe.length)
    var buildOut = new Array[Int](outCapacity)
    var probeOut = new Array[Int](outCapacity)
    var count = 0
    row = 0
    while row < probe.length do
      if probeColumn.isValid(row) then
        val hash = BinaryKey.hashUuid(probeColumn.msbs(row), probeColumn.lssbs(row))
        var slot = ColumnHash.mix(hash) & mask
        var done = false
        while !done do
          val existing = head(slot)
          if existing < 0 then done = true
          else if uuidAt(buildColumn, existing, probeColumn, row) then
            var buildRow = existing
            while buildRow >= 0 do
              if count == outCapacity then
                outCapacity = ColumnHash.doubled(outCapacity)
                buildOut = java.util.Arrays.copyOf(buildOut, outCapacity)
                probeOut = java.util.Arrays.copyOf(probeOut, outCapacity)
              buildOut(count) = buildRow
              probeOut(count) = row
              count += 1
              buildRow = next(buildRow)
            done = true
          else slot = (slot + 1) & mask
      row += 1
    (
      java.util.Arrays.copyOf(buildOut, count),
      java.util.Arrays.copyOf(probeOut, count),
      count,
    )

  private def binaryAt(column: BinaryColumn, left: Int, right: Int): Boolean =
    BinaryKey.compareBinary(
      column.bytes,
      column.offsets(left),
      column.offsets(left + 1),
      column.bytes,
      column.offsets(right),
      column.offsets(right + 1),
    ) == 0

  private def binaryAt(
      left: BinaryColumn,
      leftRow: Int,
      right: BinaryColumn,
      rightRow: Int,
  ): Boolean =
    BinaryKey.compareBinary(
      left.bytes,
      left.offsets(leftRow),
      left.offsets(leftRow + 1),
      right.bytes,
      right.offsets(rightRow),
      right.offsets(rightRow + 1),
    ) == 0

  private def uuidAt(column: UuidColumn, left: Int, right: Int): Boolean =
    column.msbs(left) == column.msbs(right) && column.lssbs(left) == column.lssbs(right)

  private def uuidAt(
      left: UuidColumn,
      leftRow: Int,
      right: UuidColumn,
      rightRow: Int,
  ): Boolean =
    left.msbs(leftRow) == right.msbs(rightRow) && left.lssbs(leftRow) == right.lssbs(rightRow)

  private def binaryAt(batch: ColumnBatch, ordinal: Int): BinaryColumn =
    ColumnKernel.columnAt(batch, ordinal) match
      case column: BinaryColumn => column
      case other =>
        throw new IllegalArgumentException(
          s"column $ordinal is ${other.logicalType}, expected Binary",
        )

  private def uuidAt(batch: ColumnBatch, ordinal: Int): UuidColumn =
    ColumnKernel.columnAt(batch, ordinal) match
      case column: UuidColumn => column
      case other =>
        throw new IllegalArgumentException(
          s"column $ordinal is ${other.logicalType}, expected Uuid",
        )

  private def indexed(batch: ColumnBatch, keyOrdinal: Int, kind: ColumnKind): ColumnBatch =
    val rows = batch.length
    kind match
      case ColumnKind.Int64 | ColumnKind.Timestamp | ColumnKind.Time =>
        val ids = new Array[Long](rows)
        var row = 0
        while (row < rows) {
          ids(row) = row.toLong
          row += 1
        }
        val key = longHashKey(batch, keyOrdinal, kind)
        val index = Int64Column.of(ids, Validity.allValid(rows), rows)
        new ColumnBatch(Vector(LogicalType.Int64, LogicalType.Int64), Vector(key, index), rows)
      case ColumnKind.Decimal(_, _) =>
        val ids = new Array[Long](rows)
        var row = 0
        while (row < rows) {
          ids(row) = row.toLong
          row += 1
        }
        val key = ColumnHash.decimalAt(batch, keyOrdinal)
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
        new ColumnBatch(Vector(LogicalType.Int32, LogicalType.Int32), Vector(key, index), rows)

  private def split(
      batches: Seq[ColumnBatch],
      keyOrdinal: Int,
      kind: ColumnKind,
      width: Int,
  ): Array[Seq[ColumnBatch]] =
    val live = batches.filter(_.length > 0).toVector
    if live.isEmpty then Array.fill(width)(Seq.empty)
    else if needsLegacySplit(live, kind) then splitLegacy(live, keyOrdinal, kind, width)
    else splitScatter(live, keyOrdinal, kind, width)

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

  private def splitLegacy(
      batches: Vector[ColumnBatch],
      keyOrdinal: Int,
      kind: ColumnKind,
      width: Int,
  ): Array[Seq[ColumnBatch]] =
    val parts = Array.fill(width)(Seq.empty[ColumnBatch])
    batches.foreach { batch =>
      val rows = batch.length
      val of = new Array[Int](rows)
      val counts = new Array[Int](width)
      val mask = if (width & (width - 1)) == 0 then width - 1 else -1
      kind match
        case ColumnKind.Int64 | ColumnKind.Timestamp | ColumnKind.Time =>
          val key = longHashKey(batch, keyOrdinal, kind)
          fillLongBuckets(key.values, key.validity.words, rows, width, mask, of, counts)
        case ColumnKind.Decimal(_, _) =>
          val key = ColumnHash.decimalAt(batch, keyOrdinal)
          fillDecimalBuckets(
            key.values,
            key.scale,
            key.validity.words,
            rows,
            width,
            mask,
            of,
            counts,
          )
        case ColumnKind.Binary =>
          val key = binaryAt(batch, keyOrdinal)
          fillBinaryBuckets(key, rows, width, mask, of, counts)
        case ColumnKind.Uuid =>
          val key = uuidAt(batch, keyOrdinal)
          fillUuidBuckets(key, rows, width, mask, of, counts)
        case _ =>
          val key = intHashKey(batch, keyOrdinal, kind)
          fillIntBuckets(key.values, key.validity.words, rows, width, mask, of, counts)
      val owned = Array.tabulate(width)(part => new Array[Int](counts(part)))
      val filled = new Array[Int](width)
      var row = 0
      while (row < rows) do
        val part = of(row)
        if (part >= 0) then
          owned(part)(filled(part)) = row
          filled(part) += 1
        row += 1
      var part = 0
      while (part < width) {
        if (counts(part) > 0) then parts(part) = parts(part) :+ gatherRows(batch, owned(part))
        part += 1
      }
    }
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
      val rows = batch.length
      val of = new Array[Int](rows)
      val counts = new Array[Int](width)
      kind match
        case ColumnKind.Int64 | ColumnKind.Timestamp | ColumnKind.Time =>
          val key = longHashKey(batch, keyOrdinal, kind)
          fillLongBuckets(key.values, key.validity.words, rows, width, mask, of, counts)
        case ColumnKind.Decimal(_, _) =>
          val key = ColumnHash.decimalAt(batch, keyOrdinal)
          fillDecimalBuckets(
            key.values,
            key.scale,
            key.validity.words,
            rows,
            width,
            mask,
            of,
            counts,
          )
        case _ =>
          val key = intHashKey(batch, keyOrdinal, kind)
          fillIntBuckets(key.values, key.validity.words, rows, width, mask, of, counts)
      val owned = Array.tabulate(width)(part => new Array[Int](counts(part)))
      val filled = new Array[Int](width)
      var row = 0
      while row < rows do
        val part = of(row)
        if part >= 0 then
          owned(part)(filled(part)) = row
          filled(part) += 1
        row += 1
      ownedByBatch(batchIndex) = owned
      var part = 0
      while part < width do
        totals(part) += counts(part)
        part += 1
      batchIndex += 1
    val columns = Array.tabulate(schema.size)(ordinal =>
      scatterColumn(ordinal, batches, ownedByBatch, totals).toArray,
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

  private def fillIntBuckets(
      values: Array[Int],
      words: Array[Long],
      rows: Int,
      width: Int,
      mask: Int,
      of: Array[Int],
      counts: Array[Int],
  ): Unit =
    if (Validity.livePresent(words, rows)) then
      var row = 0
      while (row < rows) do
        val part = bucketOf(values(row), width, mask)
        of(row) = part
        counts(part) += 1
        row += 1
    else
      var row = 0
      while (row < rows) do
        if (Validity.isSet(words, row)) then
          val part = bucketOf(values(row), width, mask)
          of(row) = part
          counts(part) += 1
        else of(row) = -1
        row += 1

  private def fillLongBuckets(
      values: Array[Long],
      words: Array[Long],
      rows: Int,
      width: Int,
      mask: Int,
      of: Array[Int],
      counts: Array[Int],
  ): Unit =
    if (Validity.livePresent(words, rows)) then
      var row = 0
      while (row < rows) do
        val value = values(row)
        val part = bucketOf((value ^ (value >>> 32)).toInt, width, mask)
        of(row) = part
        counts(part) += 1
        row += 1
    else
      var row = 0
      while (row < rows) do
        if (Validity.isSet(words, row)) then
          val value = values(row)
          val part = bucketOf((value ^ (value >>> 32)).toInt, width, mask)
          of(row) = part
          counts(part) += 1
        else of(row) = -1
        row += 1

  private def fillDecimalBuckets(
      values: Array[Long],
      scale: Int,
      words: Array[Long],
      rows: Int,
      width: Int,
      mask: Int,
      of: Array[Int],
      counts: Array[Int],
  ): Unit =
    var row = 0
    while (row < rows) do
      if (Validity.isSet(words, row)) then
        val part = bucketOf(DecimalRules.hash(values(row), scale), width, mask)
        of(row) = part
        counts(part) += 1
      else of(row) = -1
      row += 1

  private def fillBinaryBuckets(
      key: BinaryColumn,
      rows: Int,
      width: Int,
      mask: Int,
      of: Array[Int],
      counts: Array[Int],
  ): Unit =
    val words = key.validity.words
    var row = 0
    while (row < rows) do
      if (Validity.isSet(words, row)) then
        val part = bucketOf(
          BinaryKey.hashBinary(key.bytes, key.offsets(row), key.offsets(row + 1)),
          width,
          mask,
        )
        of(row) = part
        counts(part) += 1
      else of(row) = -1
      row += 1

  private def fillUuidBuckets(
      key: UuidColumn,
      rows: Int,
      width: Int,
      mask: Int,
      of: Array[Int],
      counts: Array[Int],
  ): Unit =
    val words = key.validity.words
    var row = 0
    while (row < rows) do
      if (Validity.isSet(words, row)) then
        val part = bucketOf(BinaryKey.hashUuid(key.msbs(row), key.lssbs(row)), width, mask)
        of(row) = part
        counts(part) += 1
      else of(row) = -1
      row += 1

  /** Present probe keys with no build hit. Right non-key columns are invalid. */
  private def preserve(
      probe: ColumnBatch,
      prototype: ColumnBatch,
      probeKey: Int,
      buildKey: Int,
      hit: Array[Boolean],
  ): ColumnBatch =
    val keyColumn = ColumnKernel.columnAt(probe, probeKey)
    val keep = new Array[Int](probe.length)
    var count = 0
    var row = 0
    while (row < probe.length) {
      if (!hit(row) && keyColumn.isValid(row)) then
        keep(count) = row
        count += 1
      row += 1
    }
    val chosen = java.util.Arrays.copyOf(keep, count)
    val length = chosen.length
    if (length == 0) then new ColumnBatch(Vector.empty, Vector.empty, 0)
    else
      val out = probe.columns.map(ColumnBatches.gather(_, chosen, length, length)) ++
        prototype.columns.zipWithIndex.collect {
          case (column, ordinal) if ordinal != buildKey => absent(column, length)
        }
      new ColumnBatch(out.map(_.logicalType), out, length)

  private def absent(column: Column, length: Int): Column =
    val missing = Validity.pack(length, _ => false)
    column match
      case _: Int32Column =>
        Int32Column.of(new Array[Int](length), missing, length)
      case _: Int64Column =>
        Int64Column.of(new Array[Long](length), missing, length)
      case _: Float64Column =>
        Float64Column.of(new Array[Double](length), missing, length)
      case _: Float32Column =>
        Float32Column.of(new Array[Float](length), missing, length)
      case _: BoolColumn =>
        BoolColumn.of(new Array[Byte](length), missing, length)
      case source: DictUtf8Column =>
        DictUtf8Column.of(source.dictionary, new Array[Int](length), missing, length)
      case source: DecimalColumn =>
        DecimalColumn.of(source.precision, source.scale, new Array[Long](length), missing, length)
      case _: DateColumn =>
        DateColumn.of(new Array[Int](length), missing, length)
      case _: TimestampColumn =>
        TimestampColumn.of(new Array[Long](length), missing, length)
      case _: TimeColumn =>
        TimeColumn.of(new Array[Long](length), missing, length)
      case _: BinaryColumn =>
        BinaryColumn.of(Array.fill(length + 1)(0), Array.emptyByteArray, missing, length)
      case _: UuidColumn =>
        UuidColumn.of(new Array[Long](length), new Array[Long](length), missing, length)

  private def gatherRows(batch: ColumnBatch, rows: Array[Int]): ColumnBatch =
    if identity(rows, rows.length, batch.length) then batch
    else
      val columns =
        batch.columns.map(column => ColumnBatches.gather(column, rows, rows.length, rows.length))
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

  private def decimalKind(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Decimal(_, _) => true
    case _ => false
