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
   * `ColumnBatches.concat` copy exists. `dest` arrays stay live for pass two, then drop.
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
    var d = 0
    while (d < dests.length) {
      val counts = dests(d)._2
      var p = 0
      while (p < parts) {
        totals(p) += counts(p)
        p += 1
      }
      d += 1
    }
    val schema = batches(0).schema
    val perPart = new Array[Array[Column]](parts)
    var p = 0
    while (p < parts) {
      perPart(p) = new Array[Column](schema.size)
      p += 1
    }
    var ordinal = 0
    while (ordinal < schema.size) {
      fillColumn(batches, dests, totals, ordinal, perPart, rowAt)
      ordinal += 1
    }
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
      totals: Array[Int],
      ordinal: Int,
      perPart: Array[Array[Column]],
      rowAt: (Int, Int) => Int,
  ): Unit =
    batches(0).columns(ordinal) match
      case _: Int32Column =>
        fillNumeric[Int](batches, dests, totals, ordinal, perPart, rowAt)(
          c => extract(c, (x: Int32Column) => x.values),
          hasAbsence = true,
        ) { (values, validity, length, absence) =>
          absence match
            case Some(bits) => Int32Column.withAbsence(values, validity, bits, length)
            case None => Int32Column.of(values, validity, length)
        }
      case _: Int64Column =>
        fillNumeric[Long](batches, dests, totals, ordinal, perPart, rowAt)(
          c => extract(c, (x: Int64Column) => x.values),
          hasAbsence = true,
        ) { (values, validity, length, absence) =>
          absence match
            case Some(bits) => Int64Column.withAbsence(values, validity, bits, length)
            case None => Int64Column.of(values, validity, length)
        }
      case _: Float64Column =>
        fillNumeric[Double](batches, dests, totals, ordinal, perPart, rowAt)(
          c => extract(c, (x: Float64Column) => x.values),
          hasAbsence = false,
        )((values, validity, length, _) => Float64Column.of(values, validity, length))
      case _: Float32Column =>
        fillNumeric[Float](batches, dests, totals, ordinal, perPart, rowAt)(
          c => extract(c, (x: Float32Column) => x.values),
          hasAbsence = false,
        )((values, validity, length, _) => Float32Column.of(values, validity, length))
      case _: BoolColumn =>
        fillNumeric[Byte](batches, dests, totals, ordinal, perPart, rowAt)(
          c => extract(c, (x: BoolColumn) => x.values),
          hasAbsence = false,
        )((values, validity, length, _) => BoolColumn.of(values, validity, length))
      case _: DateColumn =>
        fillNumeric[Int](batches, dests, totals, ordinal, perPart, rowAt)(
          c => extract(c, (x: DateColumn) => x.values),
          hasAbsence = false,
        )((values, validity, length, _) => DateColumn.of(values, validity, length))
      case _: TimestampColumn =>
        fillNumeric[Long](batches, dests, totals, ordinal, perPart, rowAt)(
          c => extract(c, (x: TimestampColumn) => x.values),
          hasAbsence = false,
        )((values, validity, length, _) => TimestampColumn.of(values, validity, length))
      case _: TimeColumn =>
        fillNumeric[Long](batches, dests, totals, ordinal, perPart, rowAt)(
          c => extract(c, (x: TimeColumn) => x.values),
          hasAbsence = false,
        )((values, validity, length, _) => TimeColumn.of(values, validity, length))
      case _: DecimalColumn => fillDecimal(batches, dests, totals, ordinal, perPart, rowAt)
      case _: DictUtf8Column => fillUtf8(batches, dests, totals, ordinal, perPart, rowAt)
      case _: BinaryColumn => fillBinary(batches, dests, totals, ordinal, perPart, rowAt)
      case _: UuidColumn => fillUuid(batches, dests, totals, ordinal, perPart, rowAt)

  private inline def fillNumeric[V: ClassTag](
      batches: Vector[ColumnBatch],
      dests: Array[(Array[Int], Array[Int])],
      totals: Array[Int],
      ordinal: Int,
      perPart: Array[Array[Column]],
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
    val outputs = totals.map(total => new Array[V](total))
    val words = if allPresent then Array.empty[Array[Long]] else totals.map(Validity.allocate)
    val absentWords =
      if anyAbsence then totals.map(Validity.allocate) else Array.empty[Array[Long]]
    val cursor = new Array[Int](totals.length)
    var b = 0
    while (b < batches.length) {
      val column = batches(b).columns(ordinal)
      val values = valuesOf(column)
      val bits = column.validity.words
      val dest = dests(b)._1
      var row = 0
      while (row < dest.length) {
        val source = rowAt(b, row)
        val part = dest(row)
        if (part >= 0) then
          val at = cursor(part)
          outputs(part)(at) = values(source)
          if (!allPresent && Validity.isSet(bits, source)) then Validity.setBit(words(part), at)
          if (anyAbsence) then
            val absence = column match
              case c: Int32Column => c.absence
              case c: Int64Column => c.absence
              case _ => None
            absence.foreach(sourceBits =>
              if (Validity.isSet(sourceBits.words, source)) then
                Validity.setBit(absentWords(part), at),
            )
          cursor(part) = at + 1
        row += 1
      }
      b += 1
    }
    var p = 0
    while (p < totals.length) {
      val validity =
        if allPresent then Validity.allValid(totals(p))
        else Validity.fromWords(words(p), totals(p))
      val absence =
        if anyAbsence then Some(Validity.fromWords(absentWords(p), totals(p))) else None
      perPart(p)(ordinal) = build(outputs(p), validity, totals(p), absence)
      p += 1
    }

  private def fillDecimal(
      batches: Vector[ColumnBatch],
      dests: Array[(Array[Int], Array[Int])],
      totals: Array[Int],
      ordinal: Int,
      perPart: Array[Array[Column]],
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
    fillNumeric[Long](batches, dests, totals, ordinal, perPart, rowAt)(
      c => extract(c, (x: DecimalColumn) => x.values),
      hasAbsence = false,
    ) { (values, validity, length, _) =>
      DecimalColumn.trusted(first.precision, first.scale, values, validity, length)
    }

  private def fillUtf8(
      batches: Vector[ColumnBatch],
      dests: Array[(Array[Int], Array[Int])],
      totals: Array[Int],
      ordinal: Int,
      perPart: Array[Array[Column]],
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
      fillNumeric[Int](batches, dests, totals, ordinal, perPart, rowAt)(
        c => extract(c, (x: DictUtf8Column) => x.codes),
        hasAbsence = false,
      )((codes, validity, length, _) =>
        DictUtf8Column.of(head.dictionary, codes, validity, length),
      )
    else
      val outputs = totals.map(total => new Array[Int](total))
      val builders = Array.fill(totals.length)(DictUtf8Column.Words.withExpected(16))
      val words = totals.map(Validity.allocate)
      val cursor = new Array[Int](totals.length)
      val remaps = Array.fill(batches.length, totals.length)(null: Array[Int])
      var b = 0
      while (b < batches.length) {
        val column = columnAt[DictUtf8Column](batches(b).columns(ordinal))
        val codes = column.codes
        val bits = column.validity.words
        val dest = dests(b)._1
        var row = 0
        while (row < dest.length) {
          val source = rowAt(b, row)
          val part = dest(row)
          if (part >= 0) then
            val at = cursor(part)
            if (Validity.isSet(bits, source)) then
              var remap = remaps(b)(part)
              if (remap eq null) then
                remap = Array.fill(column.dictionary.length)(-1)
                remaps(b)(part) = remap
              var mapped = remap(codes(source))
              if (mapped < 0) then
                mapped = builders(part).intern(column.dictionary(codes(source)))
                remap(codes(source)) = mapped
              outputs(part)(at) = mapped
              Validity.setBit(words(part), at)
            else outputs(part)(at) = 0
            cursor(part) = at + 1
          row += 1
        }
        b += 1
      }
      var p = 0
      while (p < totals.length) {
        // An empty part keeps the head dictionary, as the slice-then-concat
        // `concat` of empty slices did; non-empty parts keep only interned strings.
        val dictionary = if (totals(p) == 0) head.dictionary else builders(p).toArray
        perPart(p)(ordinal) = DictUtf8Column.of(
          dictionary,
          outputs(p),
          Validity.fromWords(words(p), totals(p)),
          totals(p),
        )
        p += 1
      }

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def fillBinary(
      batches: Vector[ColumnBatch],
      dests: Array[(Array[Int], Array[Int])],
      totals: Array[Int],
      ordinal: Int,
      perPart: Array[Array[Column]],
      rowAt: (Int, Int) => Int,
  ): Unit =
    val byteTotals = new Array[Int](totals.length)
    var b = 0
    while (b < batches.length) {
      val column = columnAt[BinaryColumn](batches(b).columns(ordinal))
      val dest = dests(b)._1
      var row = 0
      while (row < dest.length) {
        val source = rowAt(b, row)
        val part = dest(row)
        if (part >= 0) then byteTotals(part) += column.offsets(source + 1) - column.offsets(source)
        row += 1
      }
      b += 1
    }
    val offsets = totals.map(total => new Array[Int](total + 1))
    val bytes = byteTotals.map(total => new Array[Byte](total))
    val words = totals.map(Validity.allocate)
    val rowCursor = new Array[Int](totals.length)
    val byteCursor = new Array[Int](totals.length)
    b = 0
    while (b < batches.length) {
      val column = columnAt[BinaryColumn](batches(b).columns(ordinal))
      val bits = column.validity.words
      val dest = dests(b)._1
      var row = 0
      while (row < dest.length) {
        val source = rowAt(b, row)
        val part = dest(row)
        if (part >= 0) then
          val at = rowCursor(part)
          val from = column.offsets(source)
          val len = column.offsets(source + 1) - from
          offsets(part)(at) = byteCursor(part)
          System.arraycopy(column.bytes, from, bytes(part), byteCursor(part), len)
          byteCursor(part) += len
          if (Validity.isSet(bits, source)) then Validity.setBit(words(part), at)
          rowCursor(part) = at + 1
        row += 1
      }
      b += 1
    }
    var p = 0
    while (p < totals.length) {
      offsets(p)(rowCursor(p)) = byteCursor(p)
      perPart(p)(ordinal) =
        BinaryColumn.of(offsets(p), bytes(p), Validity.fromWords(words(p), totals(p)), totals(p))
      p += 1
    }

  private def fillUuid(
      batches: Vector[ColumnBatch],
      dests: Array[(Array[Int], Array[Int])],
      totals: Array[Int],
      ordinal: Int,
      perPart: Array[Array[Column]],
      rowAt: (Int, Int) => Int,
  ): Unit =
    val msbs = totals.map(total => new Array[Long](total))
    val lssbs = totals.map(total => new Array[Long](total))
    val words = totals.map(Validity.allocate)
    val cursor = new Array[Int](totals.length)
    var b = 0
    while (b < batches.length) {
      val column = columnAt[UuidColumn](batches(b).columns(ordinal))
      val bits = column.validity.words
      val dest = dests(b)._1
      var row = 0
      while (row < dest.length) {
        val source = rowAt(b, row)
        val part = dest(row)
        if (part >= 0) then
          val at = cursor(part)
          msbs(part)(at) = column.msbs(source)
          lssbs(part)(at) = column.lssbs(source)
          if (Validity.isSet(bits, source)) then Validity.setBit(words(part), at)
          cursor(part) = at + 1
        row += 1
      }
      b += 1
    }
    var p = 0
    while (p < totals.length) {
      perPart(p)(ordinal) =
        UuidColumn.of(msbs(p), lssbs(p), Validity.fromWords(words(p), totals(p)), totals(p))
      p += 1
    }
