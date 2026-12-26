package com.ewoodbury.scarlet.columnar.internal

/**
 * A row range of a shared batch. `start` is the first absolute row and `length` is the row count.
 * Nothing is copied. An empty range has length zero.
 */
private[scarlet] final case class Morsel(batch: ColumnBatch, start: Int, length: Int):
  require(start >= 0, s"morsel start must be >= 0, got $start")
  require(length >= 0, s"morsel length must be >= 0, got $length")
  require(
    start.toLong + length.toLong <= batch.length.toLong,
    s"morsel [$start, ${start.toLong + length.toLong}) outside batch length ${batch.length}",
  )

/**
 * Survivors of one batch. `rows` are absolute ids in `batch`, strictly ascending, so they are
 * unique. `count` is the live prefix. `rows.length` is the capacity, and slots at `count` and
 * beyond are undefined. The batch is not copied. Nothing here mutates `batch` or `rows`.
 */
private[scarlet] final case class Selected(batch: ColumnBatch, rows: Array[Int], count: Int):
  require(count >= 0, s"selection count must be >= 0, got $count")
  require(
    count <= rows.length,
    s"selection count $count exceeds capacity ${rows.length}",
  )
  require(
    rows.length <= batch.length,
    s"selection capacity ${rows.length} exceeds batch length ${batch.length}",
  )
  checkPrefix()

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def checkPrefix(): Unit =
    var slot = 0
    var previous = -1
    while (slot < count) {
      val row = rows(slot)
      require(
        row > previous && row < batch.length,
        s"selection row $row at $slot is not an ascending id inside ${batch.length}",
      )
      previous = row
      slot += 1
    }

/**
 * Cuts a batch the same way [[ColumnBatches.slice]] does, without copying columns.
 *
 * `rows == 0` is one zero-length morsel. A batch no longer than `batchSize` is one morsel. A
 * longer batch is `ceil(rows / batchSize)` morsels. The tail is shorter than `batchSize` when the
 * length does not divide evenly.
 */
private[scarlet] object Morsels:

  def of(batch: ColumnBatch, batchSize: Int): Vector[Morsel] =
    ColumnBatches.cuts(batch.length, batchSize).map { case (start, length) =>
      Morsel(batch, start, length)
    }

/**
 * One exchange's answers to "are these two dictionaries equal?", keyed by the identity of the two
 * `Array[String]` references, in the order they were asked about. The exchange's bucket slices
 * share one dictionary instance across parts, so the same ordered pair meets the element-wise
 * check once per part; the table answers the repeats.
 *
 * Primitive arrays only — an open-addressing slot table, the two dictionary references, and the
 * answers — with no `HashMap`, no boxing, and no lambda. `HashExchange.concatParts` creates one
 * per exchange and drops it when the exchange returns, so it never keeps a dictionary alive past
 * that exchange. One exchange concats sequentially, so no synchronization is needed.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[columnar] final class DictionaryMemo:

  private var slots: Array[Int] = new Array[Int](64)
  private var lefts: Array[Array[String]] = new Array[Array[String]](32)
  private var rights: Array[Array[String]] = new Array[Array[String]](32)
  private var answers: Array[Boolean] = new Array[Boolean](32)
  private var size: Int = 0

  /** `1` when the pair was stored as equal, `0` when stored as different, `-1` when unseen. */
  def lookup(left: Array[String], right: Array[String]): Int =
    var slot = hashSlot(left, right)
    var found = -1
    var probing = true
    while (probing) do
      val at = slots(slot)
      if (at == 0) then probing = false
      else if ((lefts(at - 1) eq left) && (rights(at - 1) eq right)) then
        found = if (answers(at - 1)) then 1 else 0
        probing = false
      else slot = (slot + 1) & (slots.length - 1)
    found

  /** Remember the answer for the ordered pair. A stored pair keeps its stored answer. */
  def store(left: Array[String], right: Array[String], equal: Boolean): Unit =
    if (size * 2 >= slots.length) then grow()
    place(left, right, equal)

  private def place(left: Array[String], right: Array[String], equal: Boolean): Unit =
    var slot = hashSlot(left, right)
    var placed = false
    while (!placed) do
      val at = slots(slot)
      if (at == 0) then
        slots(slot) = size + 1
        lefts(size) = left
        rights(size) = right
        answers(size) = equal
        size += 1
        placed = true
      else if ((lefts(at - 1) eq left) && (rights(at - 1) eq right)) then placed = true
      else slot = (slot + 1) & (slots.length - 1)

  private def hashSlot(left: Array[String], right: Array[String]): Int =
    val mixed = System.identityHashCode(left) * 31 + System.identityHashCode(right)
    (mixed ^ (mixed >>> 15)) & (slots.length - 1)

  private def grow(): Unit =
    val oldLefts = lefts
    val oldRights = rights
    val oldAnswers = answers
    val oldSize = size
    lefts = new Array[Array[String]](lefts.length * 2)
    rights = new Array[Array[String]](rights.length * 2)
    answers = new Array[Boolean](answers.length * 2)
    slots = new Array[Int](slots.length * 2)
    size = 0
    var index = 0
    while (index < oldSize) do
      place(oldLefts(index), oldRights(index), oldAnswers(index))
      index += 1

/**
 * Slice a batch into morsels and concatenate batches that share a schema.
 *
 * A slice shorter than or equal to `batchSize` is the input batch itself. Concatenation of one
 * batch, or of only empty batches, returns the head batch. Copied ranges keep values, validity,
 * and an Int32 absence bitmap when the copied rows contain one. [[Morsels.of]] uses the same cuts
 * and does not copy. It also owns the zero-row batch constructor for each schema.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object ColumnBatches:

  def slice(batch: ColumnBatch, batchSize: Int): Vector[ColumnBatch] =
    require(batchSize > 0, s"batch size must be positive, got $batchSize")
    if (batch.length <= batchSize) then Vector(batch)
    else cuts(batch.length, batchSize).map { case (start, length) => copy(batch, start, length) }

  private[scarlet] def sliceAll(
      batches: Vector[ColumnBatch],
      batchSize: Int,
  ): Vector[ColumnBatch] =
    require(batches.nonEmpty, "pipeline needs at least one batch")
    require(batchSize > 0, s"batch size must be positive, got $batchSize")
    batches.flatMap(batch => slice(batch, batchSize))

  private[scarlet] def bucketAt[A](buckets: Vector[A], part: Int): A =
    buckets.lift(part).getOrElse {
      throw new IllegalArgumentException(s"missing partition $part")
    }

  private[columnar] def withLeftovers(
      probed: Vector[ColumnBatch],
      leftovers: Vector[ColumnBatch],
  ): Vector[ColumnBatch] =
    val tail = leftovers.filter(_.length > 0)
    if (tail.isEmpty) then probed
    else
      val extra = tail match
        case Vector(only) => only
        case many => concat(many)
      if (probed.isEmpty) then Vector(extra) else probed :+ extra

  /**
   * Kernel output is `(key, probe value, build value)`. Swap the values to `(key, left, right)`.
   */
  private[scarlet] def swapValueColumns(batch: ColumnBatch): ColumnBatch =
    batch.columns match
      case Seq(key, probeValue, buildValue) =>
        new ColumnBatch(
          Vector(key.logicalType, buildValue.logicalType, probeValue.logicalType),
          Vector(key, buildValue, probeValue),
          batch.length,
        )
      case other =>
        throw new IllegalArgumentException(s"join output has ${other.size} columns")

  private[scarlet] def swapValueColumns(batches: Vector[ColumnBatch]): Vector[ColumnBatch] =
    batches.map(swapValueColumns)

  /**
   * Rebuild each dictionary so it holds only codes this batch uses.
   *
   * A slice and a hash scatter share the parent dictionary. A spilled piece would otherwise be
   * charged for strings that belong to other pieces. Other columns are unchanged.
   */
  private[scarlet] def compactDictionaries(batch: ColumnBatch): ColumnBatch =
    val columns = batch.columns.map {
      case utf8: DictUtf8Column =>
        val codes = new Array[Int](utf8.length)
        val words = Validity.allocate(utf8.length)
        remapUtf8(Vector(utf8), codes, words, utf8.length)
      case other => other
    }
    new ColumnBatch(batch.schema, columns, batch.length)

  /**
   * Publishes each stored `0` as a present int.
   *
   * A triple slot filter rejects a clear bit. The boxed scan keeps a null as `0`, and this is the
   * result that filter had when the scan unboxed. A fully present column is returned as it is.
   * Validity is sized to the value array, which may be longer than the live length; only the live
   * prefix is set. An absence bitmap is kept, so a missing partner is not dropped.
   */
  private[scarlet] def presentStoredZeros(batch: ColumnBatch): ColumnBatch =
    if (batch.columns.forall(column => Validity.livePresent(column.validity, batch.length))) then
      batch
    else new ColumnBatch(batch.schema, batch.columns.map(fillStoredZero), batch.length)

  private def fillStoredZero(column: Column): Column = column match
    case int32: Int32Column =>
      if (Validity.livePresent(int32.validity, int32.length)) then int32
      else
        val validity = Validity.prefixValid(int32.values.length, int32.length)
        int32.absence match
          case Some(bits) => Int32Column.withAbsence(int32.values, validity, bits, int32.length)
          case None => Int32Column.of(int32.values, validity, int32.length)
    case other =>
      if (Validity.livePresent(other.validity, other.length)) then other
      else
        throw new IllegalStateException(
          s"triple slot filter expected an Int32 null, found ${other.logicalType}",
        )

  /**
   * One copied range of `batch`. Callers that walk [[Morsels]] write one range and drop it before
   * the next, so the slices of a long batch are not all live together.
   */
  private[scarlet] def copyRange(batch: ColumnBatch, start: Int, length: Int): ColumnBatch =
    require(start >= 0, s"slice start must be >= 0, got $start")
    require(length >= 0, s"slice length must be >= 0, got $length")
    require(
      start.toLong + length.toLong <= batch.length.toLong,
      s"slice [$start, ${start.toLong + length.toLong}) outside batch length ${batch.length}",
    )
    copy(batch, start, length)

  /**
   * Row ranges of `rows` rows cut into pieces of at most `batchSize`. `rows == 0` is one empty
   * range. The last piece is shorter when the length does not divide evenly.
   */
  private[scarlet] def cuts(rows: Int, batchSize: Int): Vector[(Int, Int)] =
    require(batchSize > 0, s"batch size must be positive, got $batchSize")
    if (rows <= batchSize) then Vector((0, rows))
    else
      val pieces = ((rows.toLong + batchSize - 1) / batchSize).toInt
      Vector.tabulate(pieces) { piece =>
        val start = piece * batchSize
        (start, math.min(batchSize, rows - start))
      }

  /**
   * One column of `batch` as its own batch. The column object is shared, including its values and
   * validity. A published column is not mutated, so this is a view rather than a copy.
   */
  def takeColumn(batch: ColumnBatch, ordinal: Int): ColumnBatch =
    val column = ColumnKernel.columnAt(batch, ordinal)
    new ColumnBatch(Vector(column.logicalType), Vector(column), column.length)

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def concat(parts: Vector[ColumnBatch]): ColumnBatch = concat(parts, null)

  /**
   * [[concat]] with one exchange's [[DictionaryMemo]], so the per-part concats of one exchange
   * answer a repeated dictionary pair from the table instead of re-running the element-wise check.
   * `memo` is null outside an exchange, where every comparison runs element-wise.
   */
  private[columnar] def concat(
      parts: Vector[ColumnBatch],
      memo: DictionaryMemo,
  ): ColumnBatch =
    val head = parts.headOption.getOrElse {
      throw new IllegalArgumentException("concat needs at least one batch")
    }
    if (parts.length == 1 || parts.forall(_.length == 0)) then head
    else
      parts.foreach { part =>
        require(
          part.schema.iterator.sameElements(head.schema.iterator),
          "concat batches disagree on schema",
        )
      }
      val total = parts.iterator.map(_.length).sum
      val columns = head.columns.indices.map { ordinal =>
        append(parts.map(part => ColumnKernel.columnAt(part, ordinal)), total, memo)
      }.toVector
      new ColumnBatch(head.schema, columns, total)

  /** Zero-row `(Int32 key, Int64 measure)`. A fresh batch on every call. */
  private[columnar] def emptyIntLongSum: ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int64),
      Vector(emptyInt32, emptyInt64),
      0,
    )

  /** Zero-row `(Int32, Int32)` pairs. A fresh batch on every call. */
  private[scarlet] def emptyIntPairs: ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32),
      Vector(emptyInt32, emptyInt32),
      0,
    )

  /** Zero-row `(Int64, Int64)` pairs. A fresh batch on every call. */
  private[columnar] def emptyLongPairs: ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Int64, LogicalType.Int64),
      Vector(emptyInt64, emptyInt64),
      0,
    )

  /** Zero-row `(Int64, Int32)` counts. A fresh batch on every call. */
  private[scarlet] def emptyLongCounts: ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Int64, LogicalType.Int32),
      Vector(emptyInt64, emptyInt32),
      0,
    )

  /** Zero-row `(Int32, Int64, Int64)` count-sums. A fresh batch on every call. */
  private[scarlet] def emptyCountSums: ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int64, LogicalType.Int64),
      Vector(emptyInt32, emptyInt64, emptyInt64),
      0,
    )

  /** Zero-row `(Int64, Int64, Int64)` count-sums. A fresh batch on every call. */
  private[scarlet] def emptyLongCountSums: ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Int64, LogicalType.Int64, LogicalType.Int64),
      Vector(emptyInt64, emptyInt64, emptyInt64),
      0,
    )

  /** Zero-row `(Utf8Dict, Int64, Int64)` count-sums. A fresh batch on every call. */
  private[scarlet] def emptyStringCountSums: ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Utf8Dict, LogicalType.Int64, LogicalType.Int64),
      Vector(
        DictUtf8Column.of(Array.empty[String], Array.emptyIntArray, Validity.allValid(0), 0),
        emptyInt64,
        emptyInt64,
      ),
      0,
    )

  /** Zero-row `(Utf8Dict, Int32)` pairs. A fresh batch on every call. */
  private[columnar] def emptyStringPairs: ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Utf8Dict, LogicalType.Int32),
      Vector(emptyUtf8, emptyInt32),
      0,
    )

  /** Zero-row `(Int32 key, Int32, Int32)` join. A fresh batch on every call. */
  private[columnar] def emptyIntJoin: ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32, LogicalType.Int32),
      Vector(emptyInt32, emptyInt32, emptyInt32),
      0,
    )

  /** Zero-row `(Int64 key, Int64, Int64)` join. A fresh batch on every call. */
  private[columnar] def emptyLongJoin: ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Int64, LogicalType.Int64, LogicalType.Int64),
      Vector(emptyInt64, emptyInt64, emptyInt64),
      0,
    )

  /** Zero-row `(Utf8Dict key, Int32, Int32)` join. A fresh batch on every call. */
  private[columnar] def emptyStringJoin: ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Utf8Dict, LogicalType.Int32, LogicalType.Int32),
      Vector(emptyUtf8, emptyInt32, emptyInt32),
      0,
    )

  private def emptyInt32: Int32Column =
    Int32Column.of(Array.emptyIntArray, Validity.allValid(0), 0)

  private def emptyInt64: Int64Column =
    Int64Column.of(Array.emptyLongArray, Validity.allValid(0), 0)

  private def emptyUtf8: DictUtf8Column =
    DictUtf8Column.of(Array.empty[String], Array.emptyIntArray, Validity.allValid(0), 0)

  private def copy(batch: ColumnBatch, start: Int, length: Int): ColumnBatch =
    val columns = batch.columns.map(column => copyColumn(column, start, length))
    new ColumnBatch(batch.schema, columns, length)

  private def copyColumn(column: Column, start: Int, length: Int): Column =
    column match
      case int32: Int32Column =>
        val values = new Array[Int](length)
        System.arraycopy(int32.values, start, values, 0, length)
        val validity = validityRange(int32.validity, start, length)
        int32.absence match
          case Some(bits) =>
            Int32Column.withAbsence(values, validity, validityRange(bits, start, length), length)
          case None => Int32Column.of(values, validity, length)
      case int64: Int64Column =>
        val values = new Array[Long](length)
        System.arraycopy(int64.values, start, values, 0, length)
        val validity = validityRange(int64.validity, start, length)
        int64.absence match
          case Some(bits) =>
            Int64Column.withAbsence(values, validity, validityRange(bits, start, length), length)
          case None => Int64Column.of(values, validity, length)
      case float64: Float64Column =>
        val values = new Array[Double](length)
        System.arraycopy(float64.values, start, values, 0, length)
        Float64Column.of(values, validityRange(float64.validity, start, length), length)
      case float32: Float32Column =>
        val values = new Array[Float](length)
        System.arraycopy(float32.values, start, values, 0, length)
        Float32Column.of(values, validityRange(float32.validity, start, length), length)
      case bool: BoolColumn =>
        val values = new Array[Byte](length)
        System.arraycopy(bool.values, start, values, 0, length)
        BoolColumn.of(values, validityRange(bool.validity, start, length), length)
      case utf8: DictUtf8Column =>
        val codes = new Array[Int](length)
        System.arraycopy(utf8.codes, start, codes, 0, length)
        DictUtf8Column.of(
          utf8.dictionary,
          codes,
          validityRange(utf8.validity, start, length),
          length,
        )
      case decimal: DecimalColumn =>
        DecimalColumn.slice(decimal, start, length)
      case date: DateColumn =>
        val values = new Array[Int](length)
        System.arraycopy(date.values, start, values, 0, length)
        DateColumn.of(values, validityRange(date.validity, start, length), length)
      case stamp: TimestampColumn =>
        val values = new Array[Long](length)
        System.arraycopy(stamp.values, start, values, 0, length)
        TimestampColumn.of(values, validityRange(stamp.validity, start, length), length)
      case time: TimeColumn =>
        val values = new Array[Long](length)
        System.arraycopy(time.values, start, values, 0, length)
        TimeColumn.of(values, validityRange(time.validity, start, length), length)
      case binary: BinaryColumn =>
        BinaryColumn.slice(binary, start, length)
      case uuid: UuidColumn =>
        UuidColumn.slice(uuid, start, length)

  private def append(columns: Vector[Column], total: Int, memo: DictionaryMemo): Column =
    columns.headOption match
      case Some(_: Int32Column) =>
        appendInt32(columns.collect { case column: Int32Column => column }, total)
      case Some(_: Int64Column) =>
        appendInt64(columns.collect { case column: Int64Column => column }, total)
      case Some(_: Float64Column) =>
        appendFloat64(columns.collect { case column: Float64Column => column }, total)
      case Some(_: Float32Column) =>
        appendFloat32(columns.collect { case column: Float32Column => column }, total)
      case Some(_: BoolColumn) =>
        appendBool(columns.collect { case column: BoolColumn => column }, total)
      case Some(_: DictUtf8Column) =>
        appendUtf8(columns.collect { case column: DictUtf8Column => column }, total, memo)
      case Some(first: DecimalColumn) =>
        appendDecimal(columns.collect { case column: DecimalColumn => column }, total, first)
      case Some(_: DateColumn) =>
        appendDate(columns.collect { case column: DateColumn => column }, total)
      case Some(_: TimestampColumn) =>
        appendTimestamp(columns.collect { case column: TimestampColumn => column }, total)
      case Some(_: TimeColumn) =>
        appendTime(columns.collect { case column: TimeColumn => column }, total)
      case Some(_: BinaryColumn) =>
        appendBinary(columns.collect { case column: BinaryColumn => column }, total)
      case Some(_: UuidColumn) =>
        appendUuid(columns.collect { case column: UuidColumn => column }, total)
      case None =>
        throw new IllegalArgumentException("concat needs a column")

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def appendInt32(columns: Vector[Int32Column], total: Int): Int32Column =
    val cols = columns.toArray
    val values = new Array[Int](total)
    val words = Validity.allocate(total)
    var hasAbsence = false
    var index = 0
    while index < cols.length do
      if (cols(index).absence.isDefined) then hasAbsence = true
      index += 1
    val absentWords = if (hasAbsence) then Some(Validity.allocate(total)) else None
    var offset = 0
    index = 0
    while index < cols.length do
      val column = cols(index)
      val length = column.length
      System.arraycopy(column.values, 0, values, offset, length)
      copyBits(column.validity, 0, words, offset, length)
      absentWords.foreach { destination =>
        column.absence.foreach(source => copyBits(source, 0, destination, offset, length))
      }
      offset += length
      index += 1
    require(offset == total, s"copied $offset rows into $total")
    val validity = Validity.fromWords(words, total)
    absentWords match
      case Some(bits) =>
        Int32Column.withAbsence(values, validity, Validity.fromWords(bits, total), total)
      case None => Int32Column.of(values, validity, total)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def appendInt64(columns: Vector[Int64Column], total: Int): Int64Column =
    val cols = columns.toArray
    val values = new Array[Long](total)
    val words = Validity.allocate(total)
    var hasAbsence = false
    var index = 0
    while index < cols.length do
      if (cols(index).absence.isDefined) then hasAbsence = true
      index += 1
    val absentWords = if (hasAbsence) then Some(Validity.allocate(total)) else None
    var offset = 0
    index = 0
    while index < cols.length do
      val column = cols(index)
      val length = column.length
      System.arraycopy(column.values, 0, values, offset, length)
      copyBits(column.validity, 0, words, offset, length)
      absentWords.foreach { destination =>
        column.absence.foreach(source => copyBits(source, 0, destination, offset, length))
      }
      offset += length
      index += 1
    require(offset == total, s"copied $offset rows into $total")
    val validity = Validity.fromWords(words, total)
    absentWords match
      case Some(bits) =>
        Int64Column.withAbsence(values, validity, Validity.fromWords(bits, total), total)
      case None => Int64Column.of(values, validity, total)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def appendDecimal(
      columns: Vector[DecimalColumn],
      total: Int,
      first: DecimalColumn,
  ): DecimalColumn =
    val cols = columns.toArray
    var index = 0
    while index < cols.length do
      val column = cols(index)
      require(
        column.precision == first.precision && column.scale == first.scale,
        "cannot concatenate decimals with different precision or scale",
      )
      index += 1
    val values = new Array[Long](total)
    val words = Validity.allocate(total)
    var offset = 0
    index = 0
    while index < cols.length do
      val column = cols(index)
      val length = column.length
      System.arraycopy(column.values, 0, values, offset, length)
      copyBits(column.validity, 0, words, offset, length)
      offset += length
      index += 1
    require(offset == total, s"copied $offset rows into $total")
    DecimalColumn.trusted(
      first.precision,
      first.scale,
      values,
      Validity.fromWords(words, total),
      total,
    )

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def appendDate(columns: Vector[DateColumn], total: Int): DateColumn =
    val cols = columns.toArray
    val values = new Array[Int](total)
    val words = Validity.allocate(total)
    var offset = 0
    var index = 0
    while index < cols.length do
      val column = cols(index)
      val length = column.length
      System.arraycopy(column.values, 0, values, offset, length)
      copyBits(column.validity, 0, words, offset, length)
      offset += length
      index += 1
    require(offset == total, s"copied $offset rows into $total")
    DateColumn.of(values, Validity.fromWords(words, total), total)

  private def appendTimestamp(columns: Vector[TimestampColumn], total: Int): TimestampColumn =
    appendLongs(columns, (column: TimestampColumn) => column.values, total)(TimestampColumn.of)

  private def appendTime(columns: Vector[TimeColumn], total: Int): TimeColumn =
    appendLongs(columns, (column: TimeColumn) => column.values, total)(TimeColumn.of)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def appendLongs[A <: Column: scala.reflect.ClassTag, B <: Column](
      columns: Vector[A],
      valuesOf: A => Array[Long],
      total: Int,
  )(build: (Array[Long], Validity, Int) => B): B =
    val cols = columns.toArray
    val values = new Array[Long](total)
    val words = Validity.allocate(total)
    var offset = 0
    var index = 0
    while index < cols.length do
      val column = cols(index)
      val length = column.length
      System.arraycopy(valuesOf(column), 0, values, offset, length)
      copyBits(column.validity, 0, words, offset, length)
      offset += length
      index += 1
    require(offset == total, s"copied $offset rows into $total")
    build(values, Validity.fromWords(words, total), total)

  /* The append walks each column's offsets and bytes by index; while loops avoid iterator
   * allocations. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def appendBinary(columns: Vector[BinaryColumn], total: Int): BinaryColumn =
    val cols = columns.toArray
    val byteTotal = columns.iterator.map(column => column.offsets(column.length)).sum
    val offsets = new Array[Int](total + 1)
    val bytes = new Array[Byte](byteTotal)
    val words = Validity.allocate(total)
    var byteOffset = 0
    var offset = 0
    var index = 0
    while index < cols.length do
      val column = cols(index)
      val length = column.length
      var row = 0
      while (row <= length) {
        offsets(offset + row) = column.offsets(row) + byteOffset
        row += 1
      }
      System.arraycopy(column.bytes, 0, bytes, byteOffset, column.offsets(length))
      byteOffset += column.offsets(length)
      copyBits(column.validity, 0, words, offset, length)
      offset += length
      index += 1
    require(offset == total, s"copied $offset rows into $total")
    BinaryColumn.of(offsets, bytes, Validity.fromWords(words, total), total)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def appendUuid(columns: Vector[UuidColumn], total: Int): UuidColumn =
    val cols = columns.toArray
    val msbs = new Array[Long](total)
    val lssbs = new Array[Long](total)
    val words = Validity.allocate(total)
    var offset = 0
    var index = 0
    while index < cols.length do
      val column = cols(index)
      val length = column.length
      System.arraycopy(column.msbs, 0, msbs, offset, length)
      System.arraycopy(column.lssbs, 0, lssbs, offset, length)
      copyBits(column.validity, 0, words, offset, length)
      offset += length
      index += 1
    require(offset == total, s"copied $offset rows into $total")
    UuidColumn.of(msbs, lssbs, Validity.fromWords(words, total), total)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def appendFloat64(columns: Vector[Float64Column], total: Int): Float64Column =
    val cols = columns.toArray
    val values = new Array[Double](total)
    val words = Validity.allocate(total)
    var offset = 0
    var index = 0
    while index < cols.length do
      val column = cols(index)
      val length = column.length
      System.arraycopy(column.values, 0, values, offset, length)
      copyBits(column.validity, 0, words, offset, length)
      offset += length
      index += 1
    require(offset == total, s"copied $offset rows into $total")
    Float64Column.of(values, Validity.fromWords(words, total), total)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def appendFloat32(columns: Vector[Float32Column], total: Int): Float32Column =
    val cols = columns.toArray
    val values = new Array[Float](total)
    val words = Validity.allocate(total)
    var offset = 0
    var index = 0
    while index < cols.length do
      val column = cols(index)
      val length = column.length
      System.arraycopy(column.values, 0, values, offset, length)
      copyBits(column.validity, 0, words, offset, length)
      offset += length
      index += 1
    require(offset == total, s"copied $offset rows into $total")
    Float32Column.of(values, Validity.fromWords(words, total), total)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def appendBool(columns: Vector[BoolColumn], total: Int): BoolColumn =
    val cols = columns.toArray
    val values = new Array[Byte](total)
    val words = Validity.allocate(total)
    var offset = 0
    var index = 0
    while index < cols.length do
      val column = cols(index)
      val length = column.length
      System.arraycopy(column.values, 0, values, offset, length)
      copyBits(column.validity, 0, words, offset, length)
      offset += length
      index += 1
    require(offset == total, s"copied $offset rows into $total")
    BoolColumn.of(values, Validity.fromWords(words, total), total)

  private def appendUtf8(
      columns: Vector[DictUtf8Column],
      total: Int,
      memo: DictionaryMemo,
  ): DictUtf8Column =
    val head = columns.headOption.getOrElse {
      throw new IllegalArgumentException("concat needs a column")
    }
    val codes = new Array[Int](total)
    val words = Validity.allocate(total)
    if (columns.forall(column => sameDictionary(column.dictionary, head.dictionary, memo))) then
      val cols = columns.toArray
      var offset = 0
      var index = 0
      while index < cols.length do
        val column = cols(index)
        val length = column.length
        System.arraycopy(column.codes, 0, codes, offset, length)
        copyBits(column.validity, 0, words, offset, length)
        offset += length
        index += 1
      require(offset == total, s"copied $offset rows into $total")
      DictUtf8Column.of(head.dictionary, codes, Validity.fromWords(words, total), total)
    else remapUtf8(columns, codes, words, total)

  /**
   * The same array, or the same strings in the same order. Reference equality is the slice,
   * filter, and exchange case. The element-wise check is a tight loop over `Objects.equals`, with
   * no iterator and no boxing, where `sameElements` compares boxed elements one `equals` dispatch
   * at a time.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.Var"))
  private[columnar] def sameDictionary(left: Array[String], right: Array[String]): Boolean =
    if (left eq right) then true
    else if (left.length != right.length) then false
    else
      var row = 0
      var same = true
      val live = left.length
      while (row < live && same) do
        same = java.util.Objects.equals(left(row), right(row))
        row += 1
      same

  /**
   * [[sameDictionary]] with one exchange's memo. The element-wise answer for an ordered pair of
   * dictionary instances is stored as soon as it is computed, and the repeats within the exchange
   * — the bucket slices share one dictionary instance across parts — come from the table instead
   * of another full scan. A null memo, outside an exchange, skips the table entirely.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def sameDictionary(
      left: Array[String],
      right: Array[String],
      memo: DictionaryMemo,
  ): Boolean =
    if (left eq right) then true
    else if (memo eq null) then sameDictionary(left, right)
    else
      val cached = memo.lookup(left, right)
      if (cached >= 0) then cached == 1
      else
        val answer = sameDictionary(left, right)
        memo.store(left, right, answer)
        answer

  /**
   * Single-pass dictionary remap: deduplicates shared dictionary instances by reference identity
   * and interns each referenced entry lazily on first encounter, without scanning unused
   * dictionary slots.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def remapUtf8(
      columns: Vector[DictUtf8Column],
      codes: Array[Int],
      dstWords: Array[Long],
      total: Int,
  ): DictUtf8Column =
    val pieces = columns.toArray
    val distinctBound = columns.iterator.map(_.dictionary.length).sum
    val acc = DictUtf8Column.Words.withExpected(distinctBound)
    val seenDicts = new Array[Array[String]](pieces.length)
    val seenRemaps = new Array[Array[Int]](pieces.length)
    var seenCount = 0
    val allValid = columns.forall(column => Validity.livePresent(column.validity, column.length))
    var offset = 0
    var index = 0
    while (index < pieces.length) {
      val column = pieces(index)
      val live = column.length
      if (live > 0) then
        val dictionary = column.dictionary
        var remap: Array[Int] = null
        var k = 0
        while (k < seenCount && (remap eq null)) {
          if (seenDicts(k) eq dictionary) then remap = seenRemaps(k)
          k += 1
        }
        if (remap eq null) then
          remap = new Array[Int](dictionary.length)
          seenDicts(seenCount) = dictionary
          seenRemaps(seenCount) = remap
          seenCount += 1
        val src = column.codes
        if (allValid) then
          var row = 0
          while (row < live) {
            val oldCode = src(row)
            var mapped = remap(oldCode)
            if (mapped == 0) then
              mapped = acc.intern(dictionary(oldCode)) + 1
              remap(oldCode) = mapped
            codes(offset + row) = mapped - 1
            row += 1
          }
        else
          copyBits(column.validity, 0, dstWords, offset, live)
          val srcWords = column.validity.words
          var row = 0
          while (row < live) {
            if (Validity.isSet(srcWords, row)) then
              val oldCode = src(row)
              var mapped = remap(oldCode)
              if (mapped == 0) then
                mapped = acc.intern(dictionary(oldCode)) + 1
                remap(oldCode) = mapped
              codes(offset + row) = mapped - 1
            row += 1
          }
        offset += live
      index += 1
    }
    require(offset == total, s"copied $offset rows into $total")
    val validity =
      if (allValid) then Validity.allValid(total) else Validity.fromWords(dstWords, total)
    DictUtf8Column.of(acc.toArray, codes, validity, total)

  private def validityRange(from: Validity, start: Int, length: Int): Validity =
    val words = Validity.allocate(length)
    copyBits(from, start, words, 0, length)
    Validity.fromWords(words, length)

  private def copyBits(
      from: Validity,
      fromStart: Int,
      into: Array[Long],
      intoStart: Int,
      length: Int,
  ): Unit =
    var src = fromStart
    var dst = intoStart
    var remaining = length
    val dstShift = Validity.bitOffset(dst)
    if (dstShift != 0 && remaining > 0) then
      val head = math.min(64 - dstShift, remaining)
      orBits(into, dst, readBits(from.words, src, head))
      src += head
      dst += head
      remaining -= head
    while (remaining >= 64) {
      orBits(into, dst, readBits(from.words, src, 64))
      src += 64
      dst += 64
      remaining -= 64
    }
    if (remaining > 0) then orBits(into, dst, readBits(from.words, src, remaining))

  /**
   * `width` is 1 to 64. A full word is the source word itself: `1L << 64` is masked to a 1-bit
   * shift, so it is not a 64-bit mask.
   */
  private def readBits(words: Array[Long], bit: Int, width: Int): Long =
    val wordIndex = Validity.wordIndex(bit)
    val shift = Validity.bitOffset(bit)
    if (shift == 0) then
      if (width == 64) then words(wordIndex)
      else words(wordIndex) & Validity.tailMask(width)
    else
      val low = words(wordIndex) >>> shift
      val lowWidth = 64 - shift
      if (width <= lowWidth) then low & Validity.tailMask(width)
      else
        val highWidth = width - lowWidth
        val high = words(wordIndex + 1) & Validity.tailMask(highWidth)
        low | (high << lowWidth)

  /**
   * `chunk` holds `width` low bits, and `bit` starts far enough from the next word to fit them.
   */
  private def orBits(words: Array[Long], bit: Int, chunk: Long): Unit =
    val wordIndex = Validity.wordIndex(bit)
    val shift = Validity.bitOffset(bit)
    words(wordIndex) = words(wordIndex) | (chunk << shift)

  /**
   * Rows `rows(0 until count)` of `column`, in that order, in a column of `capacity` slots. A null
   * slot stays zero and a bool is stored as 0 or 1. An all-present source skips the per-row
   * validity checks.
   */
  private[columnar] def gather(
      column: Column,
      rows: Array[Int],
      count: Int,
      capacity: Int,
  ): Column =
    val whole = Validity.livePresent(column.validity, column.length)
    column match
      case source: Int32Column => gatherInt32(source, rows, count, capacity, whole)
      case source: Int64Column => gatherInt64(source, rows, count, capacity, whole)
      case source: Float64Column => gatherFloat64(source, rows, count, capacity, whole)
      case source: Float32Column => gatherFloat32(source, rows, count, capacity, whole)
      case source: BoolColumn => gatherBool(source, rows, count, capacity, whole)
      case source: DictUtf8Column => gatherUtf8(source, rows, count, capacity, whole)
      case source: DecimalColumn => DecimalColumn.gather(source, rows, count, capacity)
      case source: DateColumn => gatherDate(source, rows, count, capacity, whole)
      case source: TimestampColumn => gatherTimestamp(source, rows, count, capacity, whole)
      case source: TimeColumn => gatherTime(source, rows, count, capacity, whole)
      case source: BinaryColumn => BinaryColumn.gather(source, rows, count, capacity)
      case source: UuidColumn => UuidColumn.gather(source, rows, count, capacity)

  private inline def gatherValidity(
      source: Validity,
      rows: Array[Int],
      count: Int,
      capacity: Int,
      whole: Boolean,
  )(inline present: (Int, Int) => Unit): Validity =
    if whole then
      var slot = 0
      while (slot < count) do
        present(slot, rows(slot))
        slot += 1
      Validity.prefixValid(capacity, count)
    else
      val dst = Validity.allocate(capacity)
      val src = source.words
      var slot = 0
      var word = 0L
      var wordAt = 0
      while (slot < count) do
        val row = rows(slot)
        if (Validity.isSet(src, row)) then
          present(slot, row)
          word |= 1L << (slot & 63)
        if (slot & 63) == 63 then
          dst(wordAt) = word
          word = 0L
          wordAt += 1
        slot += 1
      if (count & 63) != 0 then dst(wordAt) = word
      Validity.fromWords(dst, capacity)

  private def gatherInt32(
      source: Int32Column,
      rows: Array[Int],
      count: Int,
      capacity: Int,
      whole: Boolean,
  ): Int32Column =
    val values = new Array[Int](capacity)
    val src = source.values
    val validity = gatherValidity(source.validity, rows, count, capacity, whole) { (slot, row) =>
      values(slot) = src(row)
    }
    Int32Column.of(values, validity, count)

  private def gatherInt64(
      source: Int64Column,
      rows: Array[Int],
      count: Int,
      capacity: Int,
      whole: Boolean,
  ): Int64Column =
    val values = new Array[Long](capacity)
    val src = source.values
    val validity = gatherValidity(source.validity, rows, count, capacity, whole) { (slot, row) =>
      values(slot) = src(row)
    }
    Int64Column.of(values, validity, count)

  private def gatherFloat64(
      source: Float64Column,
      rows: Array[Int],
      count: Int,
      capacity: Int,
      whole: Boolean,
  ): Float64Column =
    val values = new Array[Double](capacity)
    val src = source.values
    val validity = gatherValidity(source.validity, rows, count, capacity, whole) { (slot, row) =>
      values(slot) = src(row)
    }
    Float64Column.of(values, validity, count)

  private def gatherFloat32(
      source: Float32Column,
      rows: Array[Int],
      count: Int,
      capacity: Int,
      whole: Boolean,
  ): Float32Column =
    val values = new Array[Float](capacity)
    val src = source.values
    val validity = gatherValidity(source.validity, rows, count, capacity, whole) { (slot, row) =>
      values(slot) = src(row)
    }
    Float32Column.of(values, validity, count)

  private def gatherBool(
      source: BoolColumn,
      rows: Array[Int],
      count: Int,
      capacity: Int,
      whole: Boolean,
  ): BoolColumn =
    val values = new Array[Byte](capacity)
    val src = source.values
    if whole then
      // A present byte is stored as 0 or 1. Any other non-zero byte is still 1.
      val bulk = count - (count & 3)
      var slot = 0
      while slot < bulk do
        val a = src(rows(slot)).toInt
        val b = src(rows(slot + 1)).toInt
        val c = src(rows(slot + 2)).toInt
        val d = src(rows(slot + 3)).toInt
        values(slot) = ((a | -a) >>> 31).toByte
        values(slot + 1) = ((b | -b) >>> 31).toByte
        values(slot + 2) = ((c | -c) >>> 31).toByte
        values(slot + 3) = ((d | -d) >>> 31).toByte
        slot += 4
      while slot < count do
        val v = src(rows(slot)).toInt
        values(slot) = ((v | -v) >>> 31).toByte
        slot += 1
      BoolColumn.of(values, Validity.prefixValid(capacity, count), count)
    else
      val validity = gatherValidity(source.validity, rows, count, capacity, whole) { (slot, row) =>
        values(slot) = if src(row) != 0 then 1.toByte else 0.toByte
      }
      BoolColumn.of(values, validity, count)

  private def gatherUtf8(
      source: DictUtf8Column,
      rows: Array[Int],
      count: Int,
      capacity: Int,
      whole: Boolean,
  ): DictUtf8Column =
    val codes = new Array[Int](capacity)
    val src = source.codes
    val validity = gatherValidity(source.validity, rows, count, capacity, whole) { (slot, row) =>
      codes(slot) = src(row)
    }
    DictUtf8Column.of(source.dictionary, codes, validity, count)

  private def gatherDate(
      source: DateColumn,
      rows: Array[Int],
      count: Int,
      capacity: Int,
      whole: Boolean,
  ): DateColumn =
    val values = new Array[Int](capacity)
    val src = source.values
    val validity = gatherValidity(source.validity, rows, count, capacity, whole) { (slot, row) =>
      values(slot) = src(row)
    }
    DateColumn.of(values, validity, count)

  private def gatherTimestamp(
      source: TimestampColumn,
      rows: Array[Int],
      count: Int,
      capacity: Int,
      whole: Boolean,
  ): TimestampColumn =
    val values = new Array[Long](capacity)
    val src = source.values
    val validity = gatherValidity(source.validity, rows, count, capacity, whole) { (slot, row) =>
      values(slot) = src(row)
    }
    TimestampColumn.of(values, validity, count)

  private def gatherTime(
      source: TimeColumn,
      rows: Array[Int],
      count: Int,
      capacity: Int,
      whole: Boolean,
  ): TimeColumn =
    val values = new Array[Long](capacity)
    val src = source.values
    val validity = gatherValidity(source.validity, rows, count, capacity, whole) { (slot, row) =>
      values(slot) = src(row)
    }
    TimeColumn.of(values, validity, count)
