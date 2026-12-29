package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.Texts

/** The texts that the rows of one column use, in arrays of their own, and a code for each row. */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] final class SpillTexts private (val texts: Texts, val codes: Array[Int])

@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] object SpillTexts:

  def used(column: DictUtf8Column): SpillTexts =
    val rows = column.length
    val source = column.texts
    val words = column.validity.words
    // One more than the new code of each entry, or zero while no row has named it.
    val renamed = new Array[Int](source.length)
    val kept = new Array[Int](math.min(rows, source.length))
    val codes = new Array[Int](rows)
    var count = 0
    var row = 0
    while row < rows do
      if Validity.isSet(words, row) then
        val code = column.codes(row)
        if renamed(code) == 0 then
          kept(count) = code
          count += 1
          renamed(code) = count
        codes(row) = renamed(code) - 1
      row += 1
    new SpillTexts(gather(source, kept, count), codes)

  private def gather(source: Texts, kept: Array[Int], count: Int): Texts =
    if !source.encoded then Texts.of(Array.tabulate(count)(at => source(kept(at))))
    else
      val starts = new Array[Int](count + 1)
      var at = 0
      while at < count do
        starts(at + 1) = Math.addExact(starts(at), source.size(kept(at)))
        at += 1
      val bytes = new Array[Byte](starts(count))
      at = 0
      while at < count do
        source.copyTo(kept(at), bytes, starts(at))
        at += 1
      Texts.trusted(bytes, starts, count, source.ascii)
