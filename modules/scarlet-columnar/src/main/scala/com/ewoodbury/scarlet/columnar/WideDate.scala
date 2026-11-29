package com.ewoodbury.scarlet.columnar

import com.ewoodbury.scarlet.core.DateRule

/**
 * Calendar year of an int32 day count or an int64 epoch in seconds.
 *
 * A null cell stays null. An int32 day uses [[DateRule.yearOfDay]]. An int64 epoch uses
 * [[DateRule.yearOfEpoch]].
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
object WideDate:

  def year(column: Column, count: Int): Int32Column = column match
    case days: Int32Column =>
      years(count, days.isValid, row => DateRule.yearOfDay(days.values(row)))
    case epochs: Int64Column =>
      years(count, epochs.isValid, row => DateRule.yearOfEpoch(epochs.values(row)))
    case other =>
      throw new IllegalArgumentException(s"year of ${other.logicalType} is not supported")

  private def years(count: Int, valid: Int => Boolean, yearAt: Int => Int): Int32Column =
    val values = new Array[Int](count)
    val present = new Array[Boolean](count)
    var row = 0
    while row < count do
      if valid(row) then
        present(row) = true
        values(row) = yearAt(row)
      row += 1
    Int32Column.of(values, Validity.pack(count, at => present(at)), count)
