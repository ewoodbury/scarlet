package com.ewoodbury.scarlet.columnar.internal

import scala.reflect.ClassTag

/**
 * The per-column scatter used by [[WideJoin]]'s spill split: one pass over the owned row lists per
 * column, writing one batch per hash part. All-present sources take the dense path; holes still
 * take an output slot and leave the validity bit clear.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object WideJoinScatter:

  private def sourcesOf[A <: Column](
      batches: Vector[ColumnBatch],
      ordinal: Int,
      kind: String,
  )(extract: PartialFunction[Column, A]): Vector[A] =
    val found = batches.map(batch => ColumnKernel.columnAt(batch, ordinal)).collect(extract)
    if found.length != batches.length then
      throw new IllegalArgumentException(s"column $ordinal is not $kind")
    found

  /**
   * Copy `rows` into the output starting at `atStart`. A fully present source writes every row. A
   * hole still takes an output slot and leaves that bit clear. Returns the next output index.
   */
  private inline def scatterSpan(
      rows: Array[Int],
      count: Int,
      atStart: Int,
      whole: Boolean,
      live: Boolean,
      sourceWords: Array[Long],
  )(inline write: (Int, Int) => Unit, inline mark: Int => Unit): Int =
    if whole then
      var index = 0
      var at = atStart
      while index < count do
        write(at, rows(index))
        at += 1
        index += 1
      at
    else if live then
      var index = 0
      var at = atStart
      while index < count do
        write(at, rows(index))
        mark(at)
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
    val sourceArray = sources.toArray
    val (live, whole) = liveFlags(sourceArray, validityOf)
    val parts: (Array[Array[A]], Array[Array[Long]]) = scatterParts[C, A](
      sourceArray,
      owned,
      totals,
      live,
      whole,
      (source: C) => validityOf(source).words,
    ) { (_, out, words, source, rows, at, liveFlag, sourceWords) =>
      val values = valuesOf(source)
      scatterSpan(rows, rows.length, at, whole, liveFlag, sourceWords)(
        (output, row) => out(output) = mapValue(values(row)),
        output => Validity.setBit(words, output),
      )
    }
    val outputs = parts._1
    val bitWords = parts._2
    Vector.tabulate(totals.length) { part =>
      val validity =
        if whole then Validity.prefixValid(totals(part), totals(part))
        else Validity.fromWords(bitWords(part), totals(part))
      build(outputs(part), validity, totals(part))
    }

  /**
   * One output array per part, filled batch by batch through `write`, which returns the next
   * output index. `write` receives the part, output array, validity words, source, its owned rows,
   * current index, all-present flag, and source validity words.
   */
  private inline def scatterParts[C, A](
      sources: Array[C],
      owned: Array[Array[Array[Int]]],
      totals: Array[Int],
      live: Array[Boolean],
      whole: Boolean,
      inline wordsOf: C => Array[Long],
  )(
      inline write: (Int, Array[A], Array[Long], C, Array[Int], Int, Boolean, Array[Long]) => Int,
  )(using ClassTag[A]): (Array[Array[A]], Array[Array[Long]]) =
    val width = totals.length
    val outputs: Array[Array[A]] = totals.map(total => new Array[A](total))
    val bitWords =
      if whole then Array.empty[Array[Long]]
      else totals.map(total => Validity.allocate(total))
    var part = 0
    while part < width do
      val out = outputs(part)
      val words = if whole then Array.emptyLongArray else bitWords(part)
      var at = 0
      var batchIndex = 0
      while batchIndex < sources.length do
        val rows = owned(batchIndex)(part)
        if rows.length > 0 then
          at = write(
            part,
            out,
            words,
            sources(batchIndex),
            rows,
            at,
            live(batchIndex),
            wordsOf(sources(batchIndex)),
          )
        batchIndex += 1
      part += 1
    (outputs, bitWords)

  /** Per-source all-present flags, and whether every source is fully present. */
  private inline def liveFlags[C <: Column](
      sourceArray: Array[C],
      inline validityOf: C => Validity,
  ): (Array[Boolean], Boolean) =
    val live = new Array[Boolean](sourceArray.length)
    var liveIndex = 0
    while liveIndex < sourceArray.length do
      live(liveIndex) =
        Validity.livePresent(validityOf(sourceArray(liveIndex)), sourceArray(liveIndex).length)
      liveIndex += 1
    var whole = true
    var liveSlot = 0
    while liveSlot < live.length do
      if !live(liveSlot) then whole = false
      liveSlot += 1
    (live, whole)

  /**
   * Scatter one typed column: extract the typed sources, then [[scatterValues]] with an identity
   * value map. `absentValues` picks the pooled all-absent array for the kind.
   */
  private inline def scatterTyped[C <: Column, A](
      batches: Vector[ColumnBatch],
      ordinal: Int,
      kindName: String,
      owned: Array[Array[Array[Int]]],
      totals: Array[Int],
      absent: AbsentColumns,
      inline valuesOf: C => Array[A],
      inline absentValues: AbsentColumns => Array[A],
      inline build: (Array[A], Validity, Int) => Column,
      inline mapValue: A => A = (value: A) => value,
  )(
      inline extract: PartialFunction[Column, C],
  )(using ClassTag[C], ClassTag[A]): Vector[Column] =
    scatterValues(
      sourcesOf(batches, ordinal, kindName)(extract),
      owned,
      totals,
      absent,
      valuesOf,
      (source: C) => source.validity,
      mapValue,
      absentValues,
    )(build)

  private[scarlet] def scatterColumn(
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
          "Int32",
          owned,
          totals,
          absent,
          (c: Int32Column) => c.values,
          (a: AbsentColumns) => a.ints,
          (values, validity, length) => Int32Column.of(values, validity, length),
        ) { case column: Int32Column => column }
      case _: Int64Column =>
        scatterTyped[Int64Column, Long](
          batches,
          ordinal,
          "Int64",
          owned,
          totals,
          absent,
          (c: Int64Column) => c.values,
          (a: AbsentColumns) => a.longs,
          (values, validity, length) => Int64Column.of(values, validity, length),
        ) { case column: Int64Column => column }
      case _: Float64Column =>
        scatterTyped[Float64Column, Double](
          batches,
          ordinal,
          "Float64",
          owned,
          totals,
          absent,
          (c: Float64Column) => c.values,
          (a: AbsentColumns) => a.doubles,
          (values, validity, length) => Float64Column.of(values, validity, length),
        ) { case column: Float64Column => column }
      case _: Float32Column =>
        scatterTyped[Float32Column, Float](
          batches,
          ordinal,
          "Float32",
          owned,
          totals,
          absent,
          (c: Float32Column) => c.values,
          (a: AbsentColumns) => a.floats,
          (values, validity, length) => Float32Column.of(values, validity, length),
        ) { case column: Float32Column => column }
      case _: BoolColumn =>
        scatterTyped[BoolColumn, Byte](
          batches,
          ordinal,
          "Bool",
          owned,
          totals,
          absent,
          (c: BoolColumn) => c.values,
          (a: AbsentColumns) => a.bytes,
          (values, validity, length) => BoolColumn.of(values, validity, length),
          (value: Byte) => ((value.toInt | -value.toInt) >>> 31).toByte,
        ) { case column: BoolColumn => column }
      case _: DictUtf8Column =>
        scatterUtf8(
          sourcesOf[DictUtf8Column](batches, ordinal, "Utf8") { case column: DictUtf8Column =>
            column
          },
          owned,
          totals,
          absent,
        )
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
          "Date",
          owned,
          totals,
          absent,
          (c: DateColumn) => c.values,
          (a: AbsentColumns) => a.ints,
          (values, validity, length) => DateColumn.of(values, validity, length),
        ) { case column: DateColumn => column }
      case _: TimestampColumn =>
        scatterTyped[TimestampColumn, Long](
          batches,
          ordinal,
          "Timestamp",
          owned,
          totals,
          absent,
          (c: TimestampColumn) => c.values,
          (a: AbsentColumns) => a.longs,
          (values, validity, length) => TimestampColumn.of(values, validity, length),
        ) { case column: TimestampColumn => column }
      case _: TimeColumn =>
        scatterTyped[TimeColumn, Long](
          batches,
          ordinal,
          "Time",
          owned,
          totals,
          absent,
          (c: TimeColumn) => c.values,
          (a: AbsentColumns) => a.longs,
          (values, validity, length) => TimeColumn.of(values, validity, length),
        ) { case column: TimeColumn => column }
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
    val sourceArray = sources.toArray
    val (live, whole) = liveFlags(sourceArray, (source: DictUtf8Column) => source.validity)
    val head = sourceArray.headOption
      .getOrElse(throw new IllegalArgumentException("utf8 scatter needs a column"))
      .dictionary
    val same = sources.forall(source => ColumnBatches.sameDictionary(source.dictionary, head))
    val builders = Array.fill(width)(DictUtf8Column.Words.empty)
    val parts: (Array[Array[Int]], Array[Array[Long]]) =
      scatterParts[DictUtf8Column, Int](
        sourceArray,
        owned,
        totals,
        live,
        whole,
        (source: DictUtf8Column) => source.validity.words,
      ) { (part, out, words, source, rows, at, liveFlag, sourceWords) =>
        val codes = source.codes
        if same then
          scatterSpan(rows, rows.length, at, whole, liveFlag, sourceWords)(
            (output, row) => out(output) = codes(row),
            output => Validity.setBit(words, output),
          )
        else
          val dictionary = source.dictionary
          val remap = new Array[Int](dictionary.length)
          // Intern only codes this part writes; the source dictionary is the whole batch.
          scatterSpan(rows, rows.length, at, whole, liveFlag, sourceWords)(
            (output, row) => {
              val old = codes(row)
              var mapped = remap(old)
              if mapped == 0 then
                mapped = builders(part).intern(dictionary(old)) + 1
                remap(old) = mapped
              out(output) = mapped - 1
            },
            output => Validity.setBit(words, output),
          )
      }
    val outputs = parts._1
    val bitWords = parts._2
    Vector.tabulate(width) { part =>
      val validity =
        if whole then Validity.prefixValid(totals(part), totals(part))
        else Validity.fromWords(bitWords(part), totals(part))
      DictUtf8Column.of(
        if same then head else builders(part).toArray,
        outputs(part),
        validity,
        totals(part),
      )
    }
