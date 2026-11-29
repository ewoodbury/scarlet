package com.ewoodbury.scarlet.columnar

import com.ewoodbury.scarlet.core.{CompareOp, HostText, TextRule}

/**
 * UTF-16 length and a 1-based slice of a string column.
 *
 * A null cell stays null. An empty string has length zero. `"é"` has length 1 and `"e\u0301"` has
 * length 2. `slice` uses those same units. A start past the end is empty. The end is exclusive and
 * clamped to the string length.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
object WideText:

  def length(column: Column, count: Int): Int32Column = column match
    case texts: DictUtf8Column =>
      val values = new Array[Int](count)
      val present = new Array[Boolean](count)
      var row = 0
      while row < count do
        if texts.isValid(row) then
          present(row) = true
          values(row) = TextRule.length(texts.dictionary(texts.codes(row)))
        row += 1
      Int32Column.of(values, Validity.pack(count, at => present(at)), count)
    case other =>
      throw new IllegalArgumentException(s"length of ${other.logicalType} is not supported")

  def slice(column: Column, start: Int, units: Int, count: Int): DictUtf8Column = column match
    case texts: DictUtf8Column =>
      val values = new Array[Option[String]](count)
      var row = 0
      while row < count do
        values(row) =
          if texts.isValid(row) then
            Some(TextRule.slice(texts.dictionary(texts.codes(row)), start, units))
          else None
        row += 1
      DictUtf8Column.fromNullable(values.toSeq)
    case other =>
      throw new IllegalArgumentException(s"substring of ${other.logicalType} is not supported")

  def host(column: Column, count: Int): DictUtf8Column = column match
    case texts: DictUtf8Column =>
      val values = new Array[Option[String]](count)
      var row = 0
      while row < count do
        values(row) =
          if texts.isValid(row) then Some(HostText.extract(texts.dictionary(texts.codes(row))))
          else None
        row += 1
      DictUtf8Column.fromNullable(values.toSeq)
    case other =>
      throw new IllegalArgumentException(s"replace of ${other.logicalType} is not supported")

  /** Both columns are strings. A null on either side stays null. A pattern is not ordered. */
  def compare(
      left: DictUtf8Column,
      right: DictUtf8Column,
      op: CompareOp,
      count: Int,
  ): BoolColumn =
    op match
      case CompareOp.Like | CompareOp.Unlike =>
        throw new IllegalArgumentException(s"a pattern is not ordered: $op")
      case _ =>
        val values = new Array[Byte](count)
        val present = new Array[Boolean](count)
        var row = 0
        while row < count do
          if left.isValid(row) && right.isValid(row) then
            present(row) = true
            val hit = CompareOp.text(
              op,
              left.dictionary(left.codes(row)),
              right.dictionary(right.codes(row)),
            )
            if hit then values(row) = 1.toByte
          row += 1
        BoolColumn.of(values, Validity.pack(count, at => present(at)), count)
