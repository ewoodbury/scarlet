package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

/**
 * Flat, unboxed open-addressed hash-join table for single `Int`/`Long` keys.
 *
 * Build keys live in one flat `Array[Long]` of slot keys, with `head` + `next` chains so duplicate
 * build keys emit the full cartesian product. `Int` keys widen to `Long` on insert and probe, so
 * one table shape serves both. Slots are addressed by a Fibonacci mix of the key and a
 * power-of-two mask. No boxed keys, no `HashMap` entries, and no per-row object allocations on
 * build or probe: output is two grown `Array[Int]` index vectors plus a match count, in probe
 * order with the build chain newest-first within a probe row.
 *
 * A null key is not inserted and is not probed, so a stored `0` does not match a null probe.
 * `writeIndices` optionally marks each matched probe row in `hit`, which is what left-outer, semi,
 * and anti joins use to keep or drop unmatched probe rows. Composite and non-primitive keys stay
 * on the general key path; spill stays in the callers.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object PrimitiveHashJoin:

  /** A build side hashed once and probed from many probe batches, as a broadcast join does. */
  final class BuildOnce private[scarlet] (private val table: BuildTable):
    def writeIndices(
        probeKeys: Int64Column,
        hit: Option[Array[Boolean]] = None,
    ): (Array[Int], Array[Int], Int) =
      if (probeKeys.length == 0) then (Array.emptyIntArray, Array.emptyIntArray, 0)
      else table.writeIndicesLong(probeKeys, hit)

    def writeIndicesInt(
        probeKeys: Int32Column,
        hit: Option[Array[Boolean]] = None,
    ): (Array[Int], Array[Int], Int) =
      if (probeKeys.length == 0) then (Array.emptyIntArray, Array.emptyIntArray, 0)
      else table.writeIndicesInt(probeKeys, hit)

  object BuildOnce:
    private[scarlet] def apply(table: BuildTable): BuildOnce = new BuildOnce(table)

  /** Builds since [[resetKernelCallsForTest]]. */
  private[scarlet] def kernelCallsForTest: Int = kernelCalls.get

  /** Clears [[kernelCallsForTest]]. */
  private[scarlet] def resetKernelCallsForTest(): Unit = kernelCalls.set(0)

  private val kernelCalls: java.util.concurrent.atomic.AtomicInteger =
    new java.util.concurrent.atomic.AtomicInteger(0)

  def build(buildKeys: Int64Column): BuildOnce =
    kernelCalls.incrementAndGet()
    BuildOnce(BuildTable(buildKeys.values, buildKeys.validity.words, buildKeys.length))

  def buildInt(buildKeys: Int32Column): BuildOnce =
    kernelCalls.incrementAndGet()
    BuildOnce(
      BuildTable(buildKeys.values.map(_.toLong), buildKeys.validity.words, buildKeys.length),
    )

  private[scarlet] final class BuildTable(
      buildKeyValues: Array[Long],
      keyWords: Array[Long],
      rows: Int,
  ):
    private val slotCapacity: Int = ColumnHash.tableSize(rows)
    private val mask: Int = slotCapacity - 1
    private val slotKey: Array[Long] = new Array[Long](slotCapacity)
    private val head: Array[Int] = new Array[Int](slotCapacity)
    private val next: Array[Int] = new Array[Int](rows)

    Arrays.fill(head, -1)
    Arrays.fill(next, -1)

    var row = 0
    while (row < rows) {
      if (Validity.isSet(keyWords, row)) then insert(buildKeyValues(row), row)
      row += 1
    }

    private def insert(key: Long, buildRow: Int): Unit =
      var slot = slotOf(key)
      var placed = false
      while (!placed) {
        if (head(slot) == -1) then
          head(slot) = buildRow
          slotKey(slot) = key
          placed = true
        else if (slotKey(slot) == key) then
          next(buildRow) = head(slot)
          head(slot) = buildRow
          placed = true
        else slot = (slot + 1) & mask
      }

    def writeIndicesLong(
        probeKeys: Int64Column,
        hit: Option[Array[Boolean]],
    ): (Array[Int], Array[Int], Int) =
      probe(probeKeys.values, probeKeys.validity.words, probeKeys.length, hit)

    def writeIndicesInt(
        probeKeys: Int32Column,
        hit: Option[Array[Boolean]],
    ): (Array[Int], Array[Int], Int) =
      val widened = probeKeys.values.map(_.toLong)
      probe(widened, probeKeys.validity.words, probeKeys.length, hit)

    private def probe(
        probeKeyValues: Array[Long],
        probeKeyWords: Array[Long],
        probeRows: Int,
        hit: Option[Array[Boolean]],
    ): (Array[Int], Array[Int], Int) =
      var capacity = math.max(16, probeRows)
      var filled = 0
      var buildAt = new Array[Int](capacity)
      var probeAt = new Array[Int](capacity)
      var row = 0
      while (row < probeRows) {
        if (Validity.isSet(probeKeyWords, row)) then
          val key = probeKeyValues(row)
          var slot = slotOf(key)
          var resolved = false
          while (!resolved) {
            if (head(slot) == -1) then resolved = true
            else if (slotKey(slot) == key) then
              hit.foreach(_.update(row, true))
              var buildRow = head(slot)
              while (buildRow != -1) {
                if (filled == capacity) then
                  capacity = ColumnHash.doubled(capacity)
                  buildAt = Arrays.copyOf(buildAt, capacity)
                  probeAt = Arrays.copyOf(probeAt, capacity)
                buildAt(filled) = buildRow
                probeAt(filled) = row
                filled += 1
                buildRow = next(buildRow)
              }
              resolved = true
            else slot = (slot + 1) & mask
          }
        row += 1
      }
      (Arrays.copyOf(buildAt, filled), Arrays.copyOf(probeAt, filled), filled)

    private def slotOf(key: Long): Int =
      ColumnHash.mixLong(key) & mask
