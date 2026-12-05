package com.ewoodbury.scarlet.execution

/**
 * Fixed int columns for the columnar tests that used to share the materialisation study.
 *
 * `generate` is a fixed LCG so a test can recompute the same values. `expectPlus` is the sum of
 * each value plus `steps`.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[execution] object ColumnFixture:

  val batchSize: Int = 8192
  val sourcePartitions: Int = 2
  val elementRows: Int = 1000000

  def generate(rows: Int): Array[Int] =
    val values = new Array[Int](rows)
    var index = 0
    var state = 0x12345678
    while (index < rows) {
      state = state * 1664525 + 1013904223
      val mixed = state & 0x7fffffff
      values(index) = (mixed % 2000001) - 1000000
      index += 1
    }
    values

  def expectPlus(values: Array[Int], steps: Int): Long =
    var index = 0
    var sum = 0L
    val extra = steps.toLong
    while (index < values.length) {
      sum += values(index).toLong + extra
      index += 1
    }
    sum
