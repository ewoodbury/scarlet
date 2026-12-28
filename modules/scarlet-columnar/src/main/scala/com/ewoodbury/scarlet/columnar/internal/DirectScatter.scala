package com.ewoodbury.scarlet.columnar.internal

import scala.reflect.ClassTag

@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.SeqApply",
    "org.wartremover.warts.Null",
  ),
)
private[scarlet] object DirectScatter:

  /**
   * Two-pass direct scatter. Pass one computes each batch's `dest` in parallel; pass two fills
   * right-sized per-part buffers column by column in input order, so no per-batch slice and no
   * `ColumnBatches.concat` copy exists. `dest` arrays stay live for pass two, then drop. Pass two
   * fills one partition at a time in parallel: prefix offsets per (batch, partition) give each
   * partition a disjoint output range, so partitions never share a cursor.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def directPublish(
      batches: Vector[ColumnBatch],
      parts: Int,
      parallelism: Int,
  )(destOf: ColumnBatch => (Array[Int], Array[Int])): Vector[ColumnBatch] =
    run(batches, parts, parallelism, (_, slot) => slot, (_, batch) => destOf(batch))

  /**
   * [[directPublish]] over a [[Selected]]'s live slots: `dest` is indexed by slot and the source
   * row for a slot is `rows(slot)`. Only the selected rows are scattered.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def directPublishSelected(
      selected: Vector[Selected],
      parts: Int,
      parallelism: Int,
  )(destOf: Selected => (Array[Int], Array[Int])): Vector[ColumnBatch] =
    run(
      selected.map(_.batch),
      parts,
      parallelism,
      (batch, slot) => selected(batch).rows(slot),
      (batch, _) => destOf(selected(batch)),
    )

  /**
   * `destSelected` assignment for an `Int32` key: `floorMod` per selected row, null keys dropped.
   * Mirrors `HashExchange.partitionSelected`.
   */
  def destSelectedInt32(
      selected: Selected,
      keyOrdinal: Int,
      parts: Int,
  ): (Array[Int], Array[Int]) =
    val keys = ColumnHash.int32At(selected.batch, keyOrdinal)
    destSelected(selected, keys.validity.words, parts)(row =>
      Math.floorMod(keys.values(row), parts),
    )

  /**
   * `destSelected` assignment for a dictionary `Utf8` key: dictionary-hash `floorMod` per selected
   * row, null keys dropped. Mirrors `HashExchange.partitionSelectedUtf8`.
   */
  def destSelectedUtf8(selected: Selected, keyOrdinal: Int, parts: Int): (Array[Int], Array[Int]) =
    val keys = ColumnKernel.asUtf8(ColumnKernel.columnAt(selected.batch, keyOrdinal), keyOrdinal)
    val hashes = StringHash.hashDictionary(keys.dictionary)
    val codes = keys.codes
    destSelected(selected, keys.validity.words, parts)(row =>
      Math.floorMod(hashes(codes(row)), parts),
    )

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def destSelected(
      selected: Selected,
      keyWords: Array[Long],
      parts: Int,
  )(partOf: Int => Int): (Array[Int], Array[Int]) =
    val dest = new Array[Int](selected.count)
    val counts = new Array[Int](parts)
    var slot = 0
    while (slot < selected.count) {
      val row = selected.rows(slot)
      if (Validity.isSet(keyWords, row)) then
        val part = partOf(row)
        dest(slot) = part
        counts(part) += 1
      else dest(slot) = -1
      slot += 1
    }
    (dest, counts)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def run(
      batches: Vector[ColumnBatch],
      parts: Int,
      parallelism: Int,
      rowAt: (Int, Int) => Int,
      destOf: (Int, ColumnBatch) => (Array[Int], Array[Int]),
  ): Vector[ColumnBatch] =
    require(parallelism > 0, s"parallelism must be positive, got $parallelism")
    require(parts > 0, s"parts must be positive, got $parts")
    require(batches.nonEmpty, "directPublish needs at least one batch")
    val dests =
      MorselScheduler
        .map(batches, parallelism)((index, batch) => destOf(index, batch))
        .toArray
    val totals = new Array[Int](parts)
    // Prefix offset of each batch's rows within each partition: starts(b)(p) is the output
    // position of batch b's first row destined for p, so partitions fill disjoint ranges.
    val starts = new Array[Array[Int]](dests.length)
    var d = 0
    while (d < dests.length) {
      val counts = dests(d)._2
      val row = new Array[Int](parts)
      var p = 0
      while (p < parts) {
        if (d > 0) then row(p) = starts(d - 1)(p) + dests(d - 1)._2(p)
        totals(p) += counts(p)
        p += 1
      }
      starts(d) = row
      d += 1
    }
    val schema = batches(0).schema
    val perPart = new Array[Array[Column]](parts)
    var p = 0
    while (p < parts) {
      perPart(p) = new Array[Column](schema.size)
      p += 1
    }
    // One dispatch for the whole pass: each morsel fills one partition's every column, so a
    // partition's disjoint ranges are written by a single worker and no cursor is shared.
    MorselScheduler
      .map(Vector.tabulate(parts)(identity), parallelism) { (_, part) =>
        var ordinal = 0
        while (ordinal < schema.size) {
          fillColumn(batches, dests, starts, totals, ordinal, perPart, part, rowAt)
          ordinal += 1
        }
        ()
      }: Unit
    Vector.tabulate(parts)(part => new ColumnBatch(schema, perPart(part).toVector, totals(part)))

  private def extract[V, A <: Column: ClassTag](column: Column, f: A => Array[V]): Array[V] =
    column match
      case a: A => f(a)
      case other => throw new IllegalArgumentException(s"unexpected column $other")

  private def columnAt[A <: Column: ClassTag](column: Column): A =
    column match
      case a: A => a
      case other => throw new IllegalArgumentException(s"unexpected column $other")

  private def fillColumn(
      batches: Vector[ColumnBatch],
      dests: Array[(Array[Int], Array[Int])],
      starts: Array[Array[Int]],
      totals: Array[Int],
      ordinal: Int,
      perPart: Array[Array[Column]],
      part: Int,
      rowAt: (Int, Int) => Int,
  ): Unit =
    batches(0).columns(ordinal) match
      case _: Int32Column =>
        fillNumeric[Int](batches, dests, starts, totals, ordinal, perPart, part, rowAt)(
          c => extract(c, (x: Int32Column) => x.values),
          hasAbsence = true,
        ) { (values, validity, length, absence) =>
          absence match
            case Some(bits) => Int32Column.withAbsence(values, validity, bits, length)
            case None => Int32Column.of(values, validity, length)
        }
      case _: Int64Column =>
        fillNumeric[Long](batches, dests, starts, totals, ordinal, perPart, part, rowAt)(
          c => extract(c, (x: Int64Column) => x.values),
          hasAbsence = true,
        ) { (values, validity, length, absence) =>
          absence match
            case Some(bits) => Int64Column.withAbsence(values, validity, bits, length)
            case None => Int64Column.of(values, validity, length)
        }
      case _: Float64Column =>
        fillNumeric[Double](batches, dests, starts, totals, ordinal, perPart, part, rowAt)(
          c => extract(c, (x: Float64Column) => x.values),
          hasAbsence = false,
        )((values, validity, length, _) => Float64Column.of(values, validity, length))
      case _: Float32Column =>
        fillNumeric[Float](batches, dests, starts, totals, ordinal, perPart, part, rowAt)(
          c => extract(c, (x: Float32Column) => x.values),
          hasAbsence = false,
        )((values, validity, length, _) => Float32Column.of(values, validity, length))
      case _: BoolColumn =>
        fillNumeric[Byte](batches, dests, starts, totals, ordinal, perPart, part, rowAt)(
          c => extract(c, (x: BoolColumn) => x.values),
          hasAbsence = false,
        )((values, validity, length, _) => BoolColumn.of(values, validity, length))
      case _: DateColumn =>
        fillNumeric[Int](batches, dests, starts, totals, ordinal, perPart, part, rowAt)(
          c => extract(c, (x: DateColumn) => x.values),
          hasAbsence = false,
        )((values, validity, length, _) => DateColumn.of(values, validity, length))
      case _: TimestampColumn =>
        fillNumeric[Long](batches, dests, starts, totals, ordinal, perPart, part, rowAt)(
          c => extract(c, (x: TimestampColumn) => x.values),
          hasAbsence = false,
        )((values, validity, length, _) => TimestampColumn.of(values, validity, length))
      case _: TimeColumn =>
        fillNumeric[Long](batches, dests, starts, totals, ordinal, perPart, part, rowAt)(
          c => extract(c, (x: TimeColumn) => x.values),
          hasAbsence = false,
        )((values, validity, length, _) => TimeColumn.of(values, validity, length))
      case _: DecimalColumn =>
        fillDecimal(batches, dests, starts, totals, ordinal, perPart, part, rowAt)
      case _: DictUtf8Column =>
        fillUtf8(batches, dests, starts, totals, ordinal, perPart, part, rowAt)
      case _: BinaryColumn =>
        fillBinary(batches, dests, starts, totals, ordinal, perPart, part, rowAt)
      case _: UuidColumn =>
        fillUuid(batches, dests, starts, totals, ordinal, perPart, part, rowAt)

  private inline def fillNumeric[V: ClassTag](
      batches: Vector[ColumnBatch],
      dests: Array[(Array[Int], Array[Int])],
      starts: Array[Array[Int]],
      totals: Array[Int],
      ordinal: Int,
      perPart: Array[Array[Column]],
      part: Int,
      rowAt: (Int, Int) => Int,
  )(valuesOf: Column => Array[V], hasAbsence: Boolean)(
      build: (Array[V], Validity, Int, Option[Validity]) => Column,
  ): Unit =
    val allPresent = batches.forall(batch =>
      Validity.livePresent(batch.columns(ordinal).validity, batch.columns(ordinal).length),
    )
    val anyAbsence =
      hasAbsence && batches.exists {
        _.columns(ordinal) match
          case c: Int32Column => c.absence.isDefined
          case c: Int64Column => c.absence.isDefined
          case _ => false
      }
    val outputs = new Array[V](totals(part))
    val words = if allPresent then Array.empty[Long] else Validity.allocate(totals(part))
    val absentWords = if anyAbsence then Validity.allocate(totals(part)) else Array.empty[Long]
    var b = 0
    while (b < batches.length) {
      val column = batches(b).columns(ordinal)
      val values = valuesOf(column)
      val bits = column.validity.words
      val dest = dests(b)._1
      var at = starts(b)(part)
      var row = 0
      while (row < dest.length) {
        val source = rowAt(b, row)
        if (dest(row) == part) then
          outputs(at) = values(source)
          if (!allPresent && Validity.isSet(bits, source)) then Validity.setBit(words, at)
          if (anyAbsence) then
            val absence = column match
              case c: Int32Column => c.absence
              case c: Int64Column => c.absence
              case _ => None
            absence.foreach(sourceBits =>
              if (Validity.isSet(sourceBits.words, source)) then
                Validity.setBit(absentWords, at),
            )
          at += 1
        row += 1
      }
      b += 1
    }
    val validity = if allPresent then Validity.allValid(totals(part)) else Validity.fromWords(words, totals(part))
    val absence = if anyAbsence then Some(Validity.fromWords(absentWords, totals(part))) else None
    perPart(part)(ordinal) = build(outputs, validity, totals(part), absence)

  private def fillDecimal(
      batches: Vector[ColumnBatch],
      dests: Array[(Array[Int], Array[Int])],
      starts: Array[Array[Int]],
      totals: Array[Int],
      ordinal: Int,
      perPart: Array[Array[Column]],
      part: Int,
      rowAt: (Int, Int) => Int,
  ): Unit =
    val first = columnAt[DecimalColumn](batches(0).columns(ordinal))
    batches.foreach { batch =>
      val c = columnAt[DecimalColumn](batch.columns(ordinal))
      require(
        c.precision == first.precision && c.scale == first.scale,
        "cannot scatter decimals with different precision or scale",
      )
    }
    fillNumeric[Long](batches, dests, starts, totals, ordinal, perPart, part, rowAt)(
      c => extract(c, (x: DecimalColumn) => x.values),
      hasAbsence = false,
    ) { (values, validity, length, _) =>
      DecimalColumn.trusted(first.precision, first.scale, values, validity, length)
    }

  private def fillUtf8(
      batches: Vector[ColumnBatch],
      dests: Array[(Array[Int], Array[Int])],
      starts: Array[Array[Int]],
      totals: Array[Int],
      ordinal: Int,
      perPart: Array[Array[Column]],
      part: Int,
      rowAt: (Int, Int) => Int,
  ): Unit =
    val head = columnAt[DictUtf8Column](batches(0).columns(ordinal))
    val shared = batches.forall(batch =>
      ColumnBatches.sameDictionary(
        columnAt[DictUtf8Column](batch.columns(ordinal)).dictionary,
        head.dictionary,
      ),
    )
    if (shared) then
      fillNumeric[Int](batches, dests, starts, totals, ordinal, perPart, part, rowAt)(
        c => extract(c, (x: DictUtf8Column) => x.codes),
        hasAbsence = false,
      )((codes, validity, length, _) =>
        DictUtf8Column.of(head.dictionary, codes, validity, length),
      )
    else
      val outputs = new Array[Int](totals(part))
      val builder = DictUtf8Column.Words.withExpected(16)
      val words = Validity.allocate(totals(part))
      val remaps = Array.fill(batches.length)(null: Array[Int])
      var b = 0
      while (b < batches.length) {
        val column = columnAt[DictUtf8Column](batches(b).columns(ordinal))
        val codes = column.codes
        val bits = column.validity.words
        val dest = dests(b)._1
        var at = starts(b)(part)
        var row = 0
        while (row < dest.length) {
          val source = rowAt(b, row)
          if (dest(row) == part) then
            if (Validity.isSet(bits, source)) then
              var remap = remaps(b)
              if (remap eq null) then
                remap = Array.fill(column.dictionary.length)(-1)
                remaps(b) = remap
              var mapped = remap(codes(source))
              if (mapped < 0) then
                mapped = builder.intern(column.dictionary(codes(source)))
                remap(codes(source)) = mapped
              outputs(at) = mapped
              Validity.setBit(words, at)
            else outputs(at) = 0
            at += 1
          row += 1
        }
        b += 1
      }
      // An empty part keeps the head dictionary, as the slice-then-concat
      // `concat` of empty slices did; non-empty parts keep only interned strings.
      val dictionary = if (totals(part) == 0) head.dictionary else builder.toArray
      perPart(part)(ordinal) = DictUtf8Column.of(
        dictionary,
        outputs,
        Validity.fromWords(words, totals(part)),
        totals(part),
      )

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def fillBinary(
      batches: Vector[ColumnBatch],
      dests: Array[(Array[Int], Array[Int])],
      starts: Array[Array[Int]],
      totals: Array[Int],
      ordinal: Int,
      perPart: Array[Array[Column]],
      part: Int,
      rowAt: (Int, Int) => Int,
  ): Unit =
    // Total bytes for this partition, so the output byte array is right-sized.
    var byteTotal = 0
    var b = 0
    while (b < batches.length) {
      val column = columnAt[BinaryColumn](batches(b).columns(ordinal))
      val dest = dests(b)._1
      var r = 0
      while (r < dest.length) {
        if (dest(r) == part) then
          val source = rowAt(b, r)
          byteTotal += column.offsets(source + 1) - column.offsets(source)
        r += 1
      }
      b += 1
    }
    val offsets = new Array[Int](totals(part) + 1)
    val bytes = new Array[Byte](byteTotal)
    val words = Validity.allocate(totals(part))
    var byteCursor = 0
    var bb = 0
    while (bb < batches.length) {
      val column = columnAt[BinaryColumn](batches(bb).columns(ordinal))
      val bits = column.validity.words
      val dest = dests(bb)._1
      var at = starts(bb)(part)
      var row = 0
      while (row < dest.length) {
        val source = rowAt(bb, row)
        if (dest(row) == part) then
          val from = column.offsets(source)
          val len = column.offsets(source + 1) - from
          offsets(at) = byteCursor
          System.arraycopy(column.bytes, from, bytes, byteCursor, len)
          byteCursor += len
          if (Validity.isSet(bits, source)) then Validity.setBit(words, at)
          at += 1
        row += 1
      }
      bb += 1
    }
    offsets(totals(part)) = byteCursor
    perPart(part)(ordinal) =
      BinaryColumn.of(offsets, bytes, Validity.fromWords(words, totals(part)), totals(part))

  private def fillUuid(
      batches: Vector[ColumnBatch],
      dests: Array[(Array[Int], Array[Int])],
      starts: Array[Array[Int]],
      totals: Array[Int],
      ordinal: Int,
      perPart: Array[Array[Column]],
      part: Int,
      rowAt: (Int, Int) => Int,
  ): Unit =
    val msbs = new Array[Long](totals(part))
    val lssbs = new Array[Long](totals(part))
    val words = Validity.allocate(totals(part))
    var b = 0
    while (b < batches.length) {
      val column = columnAt[UuidColumn](batches(b).columns(ordinal))
      val bits = column.validity.words
      val dest = dests(b)._1
      var at = starts(b)(part)
      var row = 0
      while (row < dest.length) {
        val source = rowAt(b, row)
        if (dest(row) == part) then
          msbs(at) = column.msbs(source)
          lssbs(at) = column.lssbs(source)
          if (Validity.isSet(bits, source)) then Validity.setBit(words, at)
          at += 1
        row += 1
      }
      b += 1
    }
    perPart(part)(ordinal) =
      UuidColumn.of(msbs, lssbs, Validity.fromWords(words, totals(part)), totals(part))
