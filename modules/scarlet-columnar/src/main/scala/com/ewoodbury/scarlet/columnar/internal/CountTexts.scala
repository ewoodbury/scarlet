package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

import com.ewoodbury.scarlet.core.internal.Texts

/**
 * Counts the rows of each string of one column. The id a table gives a string is also the number
 * of its group, so a row adds one to an array element and nothing is hashed twice.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.MutableDataStructures",
  ),
)
private[columnar] object CountTexts:

  /** One row for each string and one for null, when there is a null. The strings come first. */
  def count(batches: Seq[ColumnBatch], key: Int): ColumnBatch =
    val table = new Counts
    batches.foreach(batch => table.absorb(WideGroupText.textColumn(batch, key), batch.length))
    table.emit()

  /**
   * An array for the id plus one of each code of `column`, with zero for a code not looked up yet.
   * A dictionary no longer than its batch becomes the first ids of an empty `words` as it is.
   */
  def freshIds(column: DictUtf8Column, words: DictUtf8Column.Words, rows: Int): Array[Int] =
    val ids = new Array[Int](column.texts.length)
    if ids.length <= rows && words.adopt(column) then
      var code = 0
      while code < ids.length do
        ids(code) = code + 1
        code += 1
    ids

  private final class Counts:
    private val words = DictUtf8Column.Words.empty
    // Counts by id plus one. Nulls are at zero.
    private var counts = new Array[Long](16)
    private var dictionary = Texts.empty
    private var ids = Array.emptyIntArray

    def absorb(column: DictUtf8Column, rows: Int): Unit =
      if !(dictionary eq column.texts) then
        dictionary = column.texts
        ids = freshIds(column, words, rows)
      val bits = column.validity.words
      val present = Validity.livePresent(bits, rows)
      resolve(column, bits, rows)
      if words.count >= counts.length then
        counts = Arrays.copyOf(counts, math.max(words.count + 1, counts.length * 2))
      if present then add(column.codes, ids, counts, rows)
      else addPresent(column.codes, bits, ids, counts, rows)

    private def resolve(column: DictUtf8Column, bits: Array[Long], rows: Int): Unit =
      val codes = column.codes
      val hashes = column.hashesFor(rows)
      var row = 0
      while row < rows do
        if Validity.isSet(bits, row) then
          val code = codes(row)
          if ids(code) == 0 then
            val hash = DictUtf8Column.hashAt(hashes, dictionary, code)
            ids(code) = words.intern(dictionary, code, hash) + 1
        row += 1

    private def add(codes: Array[Int], ids: Array[Int], counts: Array[Long], rows: Int): Unit =
      var row = 0
      while row < rows do
        counts(ids(codes(row))) += 1L
        row += 1

    private def addPresent(
        codes: Array[Int],
        bits: Array[Long],
        ids: Array[Int],
        counts: Array[Long],
        rows: Int,
    ): Unit =
      var row = 0
      while row < rows do
        val at = if Validity.isSet(bits, row) then ids(codes(row)) else 0
        counts(at) += 1L
        row += 1

    def emit(): ColumnBatch =
      val codes = new Array[Int](words.count + 1)
      val totals = new Array[Long](words.count + 1)
      var used = 0
      var id = 1
      while id <= words.count do
        // An adopted dictionary can hold strings that no row uses.
        if counts(id) > 0L then
          codes(used) = id - 1
          totals(used) = counts(id)
          used += 1
        id += 1
      val nulls = counts(0) > 0L
      if nulls then totals(used) = counts(0)
      val groups = if nulls then used + 1 else used
      val columns = Vector(
        words.column(codes, Validity.prefixValid(codes.length, used), groups).fitted(2 * groups),
        Int64Column.of(totals, Validity.prefixValid(totals.length, groups), groups),
      )
      new ColumnBatch(columns.map(_.logicalType), columns, groups)
