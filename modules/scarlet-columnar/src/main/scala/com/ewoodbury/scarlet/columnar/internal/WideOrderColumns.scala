package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.ColumnKind

/**
 * Column materialization helpers for `WideOrder`: one output column per ordinal, drawn from the
 * sorted batches. Extracted from `WideOrder` so the sort object stays under the file length limit.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object WideOrderColumns:

  /** The batch of each output slot for one multi-batch gather, shared by its columns. */
  private final class Slots(val order: Array[Int], val starts: Array[Int], val at: Array[Int])

  private val slots = new ThreadLocal[Slots]()

  private def slotBatches(starts: Array[Int], order: Array[Int]): Array[Int] =
    val cached = slots.get()
    if cached != null && (cached.order eq order) && (cached.starts eq starts) then cached.at
    else
      val at = new Array[Int](order.length)
      var slot = 0
      while slot < order.length do
        at(slot) = WideOrder.batchOf(starts, order(slot))
        slot += 1
      slots.set(new Slots(order, starts, at))
      at

  /** One output column. A null slot stays zero. A present bool is stored as 0 or 1. */
  private[scarlet] def taken(
      batches: IndexedSeq[ColumnBatch],
      starts: Array[Int],
      ordinal: Int,
      order: Array[Int],
  ): Column =
    val count = order.length
    val result = columnAt(atBatch(batches, 0), ordinal) match
      case _: Int32Column =>
        val (values, validity) = gatherInts(batches, starts, ordinal, order)
        Int32Column.of(values, validity, count)
      case _: Int64Column =>
        val (values, validity) = gatherLongs(batches, starts, ordinal, order)
        Int64Column.of(values, validity, count)
      case _: Float64Column =>
        val (values, validity) = gatherDoubles(batches, starts, ordinal, order)
        Float64Column.of(values, validity, count)
      case _: Float32Column =>
        val (values, validity) = gatherFloats(batches, starts, ordinal, order)
        Float32Column.of(values, validity, count)
      case _: BoolColumn =>
        val (values, validity) = gatherBools(batches, starts, ordinal, order)
        BoolColumn.of(values, validity, count)
      case _: DateColumn =>
        val (values, validity) = gatherInts(batches, starts, ordinal, order)
        DateColumn.of(values, validity, count)
      case _: TimestampColumn =>
        val (values, validity) = gatherLongs(batches, starts, ordinal, order)
        TimestampColumn.of(values, validity, count)
      case _: TimeColumn =>
        val (values, validity) = gatherLongs(batches, starts, ordinal, order)
        TimeColumn.of(values, validity, count)
      case first: DecimalColumn =>
        val wide = Decimal128.anyWide(batches.map(columnAt(_, ordinal)))
        val (lows, highs) =
          (new Array[Long](count), if wide then new Array[Long](count) else Array.emptyLongArray)
        val validity = gatherDecimals(batches, starts, ordinal, order, lows, highs, wide)
        if wide then Decimal128.column(first.precision, first.scale, highs, lows, validity, count)
        else DecimalColumn.trusted(first.precision, first.scale, lows, validity, count)
      case _: DictUtf8Column =>
        val codes = new Array[Int](count)
        val words = DictUtf8Column.Words.empty
        val validity = each(batches, starts, ordinal, order) { (slot, column, local, valid) =>
          if valid then
            column match
              case source: DictUtf8Column =>
                val code = source.codes(local)
                codes(slot) = words.intern(
                  source.texts,
                  code,
                  DictUtf8Column.hashAt(source.hashesFor(count), source.texts, code),
                )
              case _ => disagree()
        }
        words.column(codes, validity, count)
      case _: UuidColumn =>
        val msbs = new Array[Long](count)
        val lsbs = new Array[Long](count)
        val validity = gatherUuids(batches, starts, ordinal, order, msbs, lsbs)
        UuidColumn.of(msbs, lsbs, validity, count)
      case _: BinaryColumn =>
        val offsets = new Array[Int](count + 1)
        var bytes = 0
        val validity = each(batches, starts, ordinal, order) { (slot, column, local, valid) =>
          column match
            case source: BinaryColumn =>
              val size =
                if valid then source.offsets(local + 1) - source.offsets(local) else 0
              bytes += size
              offsets(slot + 1) = bytes
            case _ => disagree()
        }
        val copied = new Array[Byte](bytes)
        var write = 0
        val again = each(batches, starts, ordinal, order) { (slot, column, local, valid) =>
          if valid then
            column match
              case source: BinaryColumn =>
                val size = offsets(slot + 1) - offsets(slot)
                System.arraycopy(source.bytes, source.offsets(local), copied, write, size)
                write += size
              case _ => disagree()
        }
        if again.capacity != count then disagree()
        BinaryColumn.of(offsets, copied, validity, count)
      case first: NestedColumn => takenNested(batches, starts, ordinal, order, first.kind)
    if ordinal == atBatch(batches, 0).columns.size - 1 then slots.remove()
    result

  // Primitive gathers run their own loops: a shared callback per row was megamorphic on the JVM
  // and dominated multi-batch gathers, while these loops read the per-batch arrays directly.
  private def intValues(column: Column): Array[Int] = column match
    case ints: Int32Column => ints.values
    case dates: DateColumn => dates.values
    case _ => disagree()

  private def longValues(column: Column): Array[Long] = column match
    case longs: Int64Column => longs.values
    case stamps: TimestampColumn => stamps.values
    case times: TimeColumn => times.values
    case _ => disagree()

  private def gatherInts(
      batches: IndexedSeq[ColumnBatch],
      starts: Array[Int],
      ordinal: Int,
      order: Array[Int],
  ): (Array[Int], Validity) =
    val count = order.length
    val values = new Array[Int](count)
    val words = Validity.allocate(count)
    val at = slotBatches(starts, order)
    val sources = new Array[Array[Int]](batches.length)
    val valid = new Array[Validity](batches.length)
    var batch = 0
    while batch < batches.length do
      val column = columnAt(atBatch(batches, batch), ordinal)
      sources(batch) = intValues(column)
      valid(batch) = column.validity
      batch += 1
    var slot = 0
    var word = 0L
    var wordAt = 0
    while slot < count do
      val global = order(slot)
      val batch = at(slot)
      val local = global - starts(batch)
      if Validity.isSet(valid(batch).words, local) then
        values(slot) = sources(batch)(local)
        word |= 1L << (slot & 63)
      if (slot & 63) == 63 then
        words(wordAt) = word
        word = 0L
        wordAt += 1
      slot += 1
    if (count & 63) != 0 then words(wordAt) = word
    (values, Validity.fromWords(words, count))

  private def gatherLongs(
      batches: IndexedSeq[ColumnBatch],
      starts: Array[Int],
      ordinal: Int,
      order: Array[Int],
  ): (Array[Long], Validity) =
    val count = order.length
    val values = new Array[Long](count)
    val words = Validity.allocate(count)
    val at = slotBatches(starts, order)
    val sources = new Array[Array[Long]](batches.length)
    val valid = new Array[Validity](batches.length)
    var batch = 0
    while batch < batches.length do
      val column = columnAt(atBatch(batches, batch), ordinal)
      sources(batch) = longValues(column)
      valid(batch) = column.validity
      batch += 1
    var slot = 0
    var word = 0L
    var wordAt = 0
    while slot < count do
      val global = order(slot)
      val batch = at(slot)
      val local = global - starts(batch)
      if Validity.isSet(valid(batch).words, local) then
        values(slot) = sources(batch)(local)
        word |= 1L << (slot & 63)
      if (slot & 63) == 63 then
        words(wordAt) = word
        word = 0L
        wordAt += 1
      slot += 1
    if (count & 63) != 0 then words(wordAt) = word
    (values, Validity.fromWords(words, count))

  private def gatherDoubles(
      batches: IndexedSeq[ColumnBatch],
      starts: Array[Int],
      ordinal: Int,
      order: Array[Int],
  ): (Array[Double], Validity) =
    val count = order.length
    val values = new Array[Double](count)
    val words = Validity.allocate(count)
    val at = slotBatches(starts, order)
    val sources = new Array[Array[Double]](batches.length)
    val valid = new Array[Validity](batches.length)
    var batch = 0
    while batch < batches.length do
      val column = columnAt(atBatch(batches, batch), ordinal) match
        case reals: Float64Column => reals
        case _ => disagree()
      sources(batch) = column.values
      valid(batch) = column.validity
      batch += 1
    var slot = 0
    var word = 0L
    var wordAt = 0
    while slot < count do
      val global = order(slot)
      val batch = at(slot)
      val local = global - starts(batch)
      if Validity.isSet(valid(batch).words, local) then
        values(slot) = sources(batch)(local)
        word |= 1L << (slot & 63)
      if (slot & 63) == 63 then
        words(wordAt) = word
        word = 0L
        wordAt += 1
      slot += 1
    if (count & 63) != 0 then words(wordAt) = word
    (values, Validity.fromWords(words, count))

  private def gatherFloats(
      batches: IndexedSeq[ColumnBatch],
      starts: Array[Int],
      ordinal: Int,
      order: Array[Int],
  ): (Array[Float], Validity) =
    val count = order.length
    val values = new Array[Float](count)
    val words = Validity.allocate(count)
    val at = slotBatches(starts, order)
    val sources = new Array[Array[Float]](batches.length)
    val valid = new Array[Validity](batches.length)
    var batch = 0
    while batch < batches.length do
      val column = columnAt(atBatch(batches, batch), ordinal) match
        case reals: Float32Column => reals
        case _ => disagree()
      sources(batch) = column.values
      valid(batch) = column.validity
      batch += 1
    var slot = 0
    var word = 0L
    var wordAt = 0
    while slot < count do
      val global = order(slot)
      val batch = at(slot)
      val local = global - starts(batch)
      if Validity.isSet(valid(batch).words, local) then
        values(slot) = sources(batch)(local)
        word |= 1L << (slot & 63)
      if (slot & 63) == 63 then
        words(wordAt) = word
        word = 0L
        wordAt += 1
      slot += 1
    if (count & 63) != 0 then words(wordAt) = word
    (values, Validity.fromWords(words, count))

  private def gatherBools(
      batches: IndexedSeq[ColumnBatch],
      starts: Array[Int],
      ordinal: Int,
      order: Array[Int],
  ): (Array[Byte], Validity) =
    val count = order.length
    val values = new Array[Byte](count)
    val words = Validity.allocate(count)
    val at = slotBatches(starts, order)
    val sources = new Array[Array[Byte]](batches.length)
    val valid = new Array[Validity](batches.length)
    var batch = 0
    while batch < batches.length do
      val column = columnAt(atBatch(batches, batch), ordinal) match
        case bools: BoolColumn => bools
        case _ => disagree()
      sources(batch) = column.values
      valid(batch) = column.validity
      batch += 1
    var slot = 0
    var word = 0L
    var wordAt = 0
    while slot < count do
      val global = order(slot)
      val batch = at(slot)
      val local = global - starts(batch)
      if Validity.isSet(valid(batch).words, local) then
        values(slot) = if sources(batch)(local) != 0 then 1.toByte else 0.toByte
        word |= 1L << (slot & 63)
      if (slot & 63) == 63 then
        words(wordAt) = word
        word = 0L
        wordAt += 1
      slot += 1
    if (count & 63) != 0 then words(wordAt) = word
    (values, Validity.fromWords(words, count))

  private def gatherDecimals(
      batches: IndexedSeq[ColumnBatch],
      starts: Array[Int],
      ordinal: Int,
      order: Array[Int],
      lows: Array[Long],
      highs: Array[Long],
      wide: Boolean,
  ): Validity =
    val count = order.length
    val words = Validity.allocate(count)
    val at = slotBatches(starts, order)
    val lowSources = new Array[Array[Long]](batches.length)
    val highSources = new Array[Array[Long]](batches.length)
    val hasHigh = new Array[Boolean](batches.length)
    val valid = new Array[Validity](batches.length)
    var batch = 0
    while batch < batches.length do
      val column = columnAt(atBatch(batches, batch), ordinal) match
        case decimals: DecimalColumn => decimals
        case _ => disagree()
      lowSources(batch) = column.lows
      if wide && column.isWide then
        highSources(batch) = column.highs
        hasHigh(batch) = true
      valid(batch) = column.validity
      batch += 1
    var slot = 0
    var word = 0L
    var wordAt = 0
    while slot < count do
      val global = order(slot)
      val batch = at(slot)
      val local = global - starts(batch)
      if Validity.isSet(valid(batch).words, local) then
        val low = lowSources(batch)(local)
        lows(slot) = low
        if wide then highs(slot) = if hasHigh(batch) then highSources(batch)(local) else low >> 63
        word |= 1L << (slot & 63)
      if (slot & 63) == 63 then
        words(wordAt) = word
        word = 0L
        wordAt += 1
      slot += 1
    if (count & 63) != 0 then words(wordAt) = word
    Validity.fromWords(words, count)

  private def gatherUuids(
      batches: IndexedSeq[ColumnBatch],
      starts: Array[Int],
      ordinal: Int,
      order: Array[Int],
      msbs: Array[Long],
      lsbs: Array[Long],
  ): Validity =
    val count = order.length
    val words = Validity.allocate(count)
    val at = slotBatches(starts, order)
    val highSources = new Array[Array[Long]](batches.length)
    val lowSources = new Array[Array[Long]](batches.length)
    val valid = new Array[Validity](batches.length)
    var batch = 0
    while batch < batches.length do
      val column = columnAt(atBatch(batches, batch), ordinal) match
        case uuids: UuidColumn => uuids
        case _ => disagree()
      highSources(batch) = column.msbs
      lowSources(batch) = column.lssbs
      valid(batch) = column.validity
      batch += 1
    var slot = 0
    var word = 0L
    var wordAt = 0
    while slot < count do
      val global = order(slot)
      val batch = at(slot)
      val local = global - starts(batch)
      if Validity.isSet(valid(batch).words, local) then
        msbs(slot) = highSources(batch)(local)
        lsbs(slot) = lowSources(batch)(local)
        word |= 1L << (slot & 63)
      if (slot & 63) == 63 then
        words(wordAt) = word
        word = 0L
        wordAt += 1
      slot += 1
    if (count & 63) != 0 then words(wordAt) = word
    Validity.fromWords(words, count)

  /** Takes the wanted rows of each batch first, so rows that a limit drops are not copied. */
  private def takenNested(
      batches: IndexedSeq[ColumnBatch],
      starts: Array[Int],
      ordinal: Int,
      order: Array[Int],
      kind: ColumnKind.Nested,
  ): NestedColumn =
    val batchOf = order.map(WideOrder.batchOf(starts, _))
    val wanted = Array.fill(batches.size)(0)
    batchOf.foreach(batch => wanted(batch) += 1)
    val from = wanted.scanLeft(0)(_ + _)
    val locals = wanted.map(new Array[Int](_))
    val filled = new Array[Int](batches.size)
    val places = new Array[Int](order.length)
    var slot = 0
    while slot < order.length do
      val batch = batchOf(slot)
      locals(batch)(filled(batch)) = order(slot) - starts(batch)
      places(slot) = from(batch) + filled(batch)
      filled(batch) += 1
      slot += 1
    val parts = Vector.range(0, batches.size).filter(wanted(_) > 0).map { batch =>
      columnAt(atBatch(batches, batch), ordinal) match
        case source: NestedColumn if source.kind == kind =>
          NestedColumn.gather(source, locals(batch), wanted(batch), wanted(batch))
        case _ => disagree()
    }
    val joined = NestedColumn.concat(kind, parts, order.length)
    NestedColumn.gather(joined, places, order.length, order.length)

  /**
   * Walks `order`. `use` sees the output slot, the source column, the local row, and whether that
   * row is present. The returned bitmap has one bit per output row.
   */
  private[scarlet] inline def each(
      batches: IndexedSeq[ColumnBatch],
      starts: Array[Int],
      ordinal: Int,
      order: Array[Int],
  )(use: (Int, Column, Int, Boolean) => Unit): Validity =
    val count = order.length
    val words = Validity.allocate(count)
    val columns = new Array[Column](batches.length)
    var source = 0
    while source < batches.length do
      columns(source) = columnAt(atBatch(batches, source), ordinal)
      source += 1
    val batchOfSlot = slotBatches(starts, order)
    var slot = 0
    var word = 0L
    var wordAt = 0
    while slot < count do
      val global = order(slot)
      val batch = batchOfSlot(slot)
      val local = global - starts(batch)
      val column = columns(batch)
      val valid = column.isValid(local)
      use(slot, column, local, valid)
      if valid then word |= 1L << (slot & 63)
      if (slot & 63) == 63 then
        words(wordAt) = word
        word = 0L
        wordAt += 1
      slot += 1
    if (count & 63) != 0 then words(wordAt) = word
    Validity.fromWords(words, count)

  private[scarlet] def disagree(): Nothing =
    throw new IllegalArgumentException("sort batches disagree on schema")

  private[scarlet] def sameWidth(batches: IndexedSeq[ColumnBatch]): Unit =
    val width = atBatch(batches, 0).columns.size
    var index = 1
    while index < batches.size do
      if atBatch(batches, index).columns.size != width then
        throw new IllegalArgumentException("sort batches have different widths")
      index += 1

  private[scarlet] def atBatch(batches: IndexedSeq[ColumnBatch], index: Int): ColumnBatch =
    batches.lift(index).getOrElse {
      throw new IllegalArgumentException(s"batch $index outside ${batches.size}")
    }

  private[scarlet] def columnAt(batch: ColumnBatch, ordinal: Int): Column =
    batch.columns.lift(ordinal).getOrElse {
      throw new IllegalArgumentException(s"column $ordinal outside width ${batch.columns.size}")
    }
