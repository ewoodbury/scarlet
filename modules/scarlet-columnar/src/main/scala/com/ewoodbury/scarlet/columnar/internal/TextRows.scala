package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.*

/**
 * Builds a text column a row at a time. Each different text is kept once, as bytes, so a string
 * that is made for a row can go as soon as it is added. A row that gets no text is null.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] final class TextRows private (count: Int, held: Reservation):
  held.add(HeapArrays.bytes(count, 4) + HeapArrays.bytes(count, 1))
  private val codes = new Array[Int](count)
  private val present = new Array[Boolean](count)
  private val gather = new TextGather(math.min(count, TextRows.Expected), held.add)

  /** Sets a row to `text`, and gives its code for [[put]]. */
  def add(row: Int, text: String): Int = put(row, gather.add(text))

  /** Sets a row to entry `code` of `texts`. */
  def add(row: Int, texts: Texts, code: Int): Int = put(row, gather.add(texts, code))

  /** For many rows with entries of one dictionary: each entry is looked up once. */
  final class Source private[TextRows] (texts: Texts):
    private val known =
      if texts.length > count then Array.emptyIntArray
      else
        held.add(HeapArrays.bytes(texts.length, 4))
        new Array[Int](texts.length)

    def add(row: Int, code: Int): Unit =
      if known.length == 0 then
        val _ = TextRows.this.add(row, texts, code)
      else
        val found = known(code) - 1
        if found >= 0 then
          val _ = put(row, found)
        else known(code) = TextRows.this.add(row, texts, code) + 1

  def source(texts: Texts): Source = new Source(texts)

  /** Sets a row to the text of another one. */
  def put(row: Int, code: Int): Int =
    present(row) = true
    codes(row) = code
    code

  private def column: DictUtf8Column =
    val (texts, hashes) = gather.take()
    if texts.encoded then
      DictUtf8Column.hashed(texts, hashes, codes, Validity.packed(present), count)
    // Texts that cannot be bytes came one for each row, so some of them may be the same.
    else DictCode.recode(new Utf8Codes(codes, texts, hashes), present, count, false, held)

private[columnar] object TextRows:

  /** Room for this many different texts at first. */
  private inline val Expected = 1 << 14

  /**
   * The column of the `count` rows that `fill` sets. What is made on the way is reserved, and the
   * caller reserves the column.
   */
  def of(count: Int)(fill: TextRows => Unit): DictUtf8Column =
    val held = new Reservation(MemoryScope.current)
    try
      val rows = new TextRows(count, held)
      fill(rows)
      rows.column
    finally held.close()
