package com.ewoodbury.scarlet.columnar.internal

/**
 * The rows of one batch counted by group slot, once for all of its measures.
 *
 * With few groups most rows add to a slot the row before also added to, and each such add waits
 * for the last one to be stored. [[add]] and [[addInts]] keep four sums per slot and take rows in
 * turn, so neighbouring rows do not meet.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] final class SlotTally(found: Array[Int], rows: Int, val slots: Int):
  import SlotTally.{Lanes, SmallSlots}

  /** Rows per slot; empty when there are too many slots, or a row has none. */
  val counts: Array[Int] =
    if slots > SmallSlots || rows < slots * Lanes then Array.emptyIntArray
    else SlotTally.count(found, rows, slots)

  def usable: Boolean = counts.length > 0

  /** Adds the rows of each slot to `totals`. */
  def addCounts(totals: Array[Long]): Unit =
    var slot = 0
    while slot < counts.length do
      totals(slot) += counts(slot)
      slot += 1

  private lazy val lanes = new Array[Long](slots * Lanes)

  /** Adds each row's value to its slot of `sums`. The caller knows that no sum can overflow. */
  def add(values: Array[Long], sums: Array[Long]): Unit =
    val lane = lanes
    val whole = rows & -Lanes
    var row = 0
    while row < whole do
      lane(found(row) * Lanes) += values(row)
      lane(found(row + 1) * Lanes + 1) += values(row + 1)
      lane(found(row + 2) * Lanes + 2) += values(row + 2)
      lane(found(row + 3) * Lanes + 3) += values(row + 3)
      row += Lanes
    while row < rows do
      lane(found(row) * Lanes) += values(row)
      row += 1
    drain(sums)

  /** [[add]] for an int column. */
  def addInts(values: Array[Int], sums: Array[Long]): Unit =
    val lane = lanes
    val whole = rows & -Lanes
    var row = 0
    while row < whole do
      lane(found(row) * Lanes) += values(row)
      lane(found(row + 1) * Lanes + 1) += values(row + 1)
      lane(found(row + 2) * Lanes + 2) += values(row + 2)
      lane(found(row + 3) * Lanes + 3) += values(row + 3)
      row += Lanes
    while row < rows do
      lane(found(row) * Lanes) += values(row)
      row += 1
    drain(sums)

  private def drain(sums: Array[Long]): Unit =
    val lane = lanes
    var slot = 0
    while slot < slots do
      val at = slot * Lanes
      sums(slot) += lane(at) + lane(at + 1) + lane(at + 2) + lane(at + 3)
      slot += 1
    java.util.Arrays.fill(lane, 0L)

@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] object SlotTally:
  /** With more slots than this, neighbouring rows seldom share one. */
  private inline val SmallSlots = 256
  private inline val Lanes = 4

  /** A method of its own: a loop in the constructor stays interpreted when it runs seldom. */
  private def count(found: Array[Int], rows: Int, slots: Int): Array[Int] =
    val out = new Array[Int](slots * Lanes)
    var dropped = 0
    var row = 0
    while row < rows do
      val slot = found(row)
      if slot < 0 then dropped = -1 else out(slot * Lanes + (row & (Lanes - 1))) += 1
      row += 1
    if dropped < 0 then Array.emptyIntArray
    else
      var slot = 0
      while slot < slots do
        val at = slot * Lanes
        out(slot) = out(at) + out(at + 1) + out(at + 2) + out(at + 3)
        slot += 1
      java.util.Arrays.copyOf(out, slots)
