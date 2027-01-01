package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.ColumnKind

/**
 * Column materialization helpers for `WideOrder`: one output column per ordinal, drawn from the
 * sorted batches. Extracted from `WideOrder` so the sort object stays under the file length limit.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object WideOrderColumns:

  /** One output column. A null slot stays zero. A present bool is stored as 0 or 1. */
  private[scarlet] def taken(
      batches: IndexedSeq[ColumnBatch],
      starts: Array[Int],
      ordinal: Int,
      order: Array[Int],
  ): Column =
    val count = order.length
    columnAt(atBatch(batches, 0), ordinal) match
      case _: Int32Column =>
        val values = new Array[Int](count)
        val validity = each(batches, starts, ordinal, order) { (slot, column, local, valid) =>
          if valid then
            column match
              case source: Int32Column => values(slot) = source.values(local)
              case _ => disagree()
        }
        Int32Column.of(values, validity, count)
      case _: Int64Column =>
        val values = new Array[Long](count)
        val validity = each(batches, starts, ordinal, order) { (slot, column, local, valid) =>
          if valid then
            column match
              case source: Int64Column => values(slot) = source.values(local)
              case _ => disagree()
        }
        Int64Column.of(values, validity, count)
      case _: Float64Column =>
        val values = new Array[Double](count)
        val validity = each(batches, starts, ordinal, order) { (slot, column, local, valid) =>
          if valid then
            column match
              case source: Float64Column => values(slot) = source.values(local)
              case _ => disagree()
        }
        Float64Column.of(values, validity, count)
      case _: Float32Column =>
        val values = new Array[Float](count)
        val validity = each(batches, starts, ordinal, order) { (slot, column, local, valid) =>
          if valid then
            column match
              case source: Float32Column => values(slot) = source.values(local)
              case _ => disagree()
        }
        Float32Column.of(values, validity, count)
      case _: BoolColumn =>
        val values = new Array[Byte](count)
        val validity = each(batches, starts, ordinal, order) { (slot, column, local, valid) =>
          if valid then
            column match
              case source: BoolColumn =>
                val bit = source.values(local).toInt
                values(slot) = if bit != 0 then 1.toByte else 0.toByte
              case _ => disagree()
        }
        BoolColumn.of(values, validity, count)
      case _: DateColumn =>
        val values = new Array[Int](count)
        val validity = each(batches, starts, ordinal, order) { (slot, column, local, valid) =>
          if valid then
            column match
              case source: DateColumn => values(slot) = source.values(local)
              case _ => disagree()
        }
        DateColumn.of(values, validity, count)
      case _: TimestampColumn =>
        val values = new Array[Long](count)
        val validity = each(batches, starts, ordinal, order) { (slot, column, local, valid) =>
          if valid then
            column match
              case source: TimestampColumn => values(slot) = source.values(local)
              case _ => disagree()
        }
        TimestampColumn.of(values, validity, count)
      case _: TimeColumn =>
        val values = new Array[Long](count)
        val validity = each(batches, starts, ordinal, order) { (slot, column, local, valid) =>
          if valid then
            column match
              case source: TimeColumn => values(slot) = source.values(local)
              case _ => disagree()
        }
        TimeColumn.of(values, validity, count)
      case first: DecimalColumn =>
        val wide = Decimal128.anyWide(batches.map(columnAt(_, ordinal)))
        val (lows, highs) =
          (new Array[Long](count), if wide then new Array[Long](count) else Array.emptyLongArray)
        val validity = each(batches, starts, ordinal, order) { (slot, column, local, valid) =>
          if valid then
            column match
              case source: DecimalColumn =>
                lows(slot) = source.lows(local)
                if wide then highs(slot) = source.highAt(local)
              case _ => disagree()
        }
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
        val validity = each(batches, starts, ordinal, order) { (slot, column, local, valid) =>
          if valid then
            column match
              case source: UuidColumn =>
                msbs(slot) = source.msbs(local)
                lsbs(slot) = source.lssbs(local)
              case _ => disagree()
        }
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
  private[scarlet] def each(
      batches: IndexedSeq[ColumnBatch],
      starts: Array[Int],
      ordinal: Int,
      order: Array[Int],
  )(use: (Int, Column, Int, Boolean) => Unit): Validity =
    val count = order.length
    val words = Validity.allocate(count)
    var slot = 0
    var word = 0L
    var wordAt = 0
    while slot < count do
      val global = order(slot)
      val batch = WideOrder.batchOf(starts, global)
      val local = global - starts(batch)
      val column = columnAt(atBatch(batches, batch), ordinal)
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
