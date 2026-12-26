package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

import com.ewoodbury.scarlet.core.internal.DecimalRules

/**
 * Inner hash join of decimal keys and `Int64` row indices.
 *
 * The table is the long shuffle-hash shape, keyed by the raw build unscaled value. A build column
 * has a single scale, so canonical pairs are in bijection with raw values: equal canonical values
 * are exactly equal raw values. A probe at the build scale therefore compares raw unscaled values
 * directly, and a probe at another scale is canonicalized once and rescaled to the build scale
 * before the same raw lookup. A null key is not inserted and is not probed. Output is `(unscaled,
 * build, probe)` as longs so [[WideJoin]] can gather by those indices. This kernel does not read
 * the spill budget.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object DecimalHashJoin:

  def inner(build: HashJoin.JoinSide, probe: HashJoin.JoinSide): ColumnBatch =
    val buildKeys = ColumnHash.decimalAt(build.batch, build.key)
    val buildValues = ColumnHash.int64At(build.batch, build.value)
    val probeKeys = ColumnHash.decimalAt(probe.batch, probe.key)
    val probeValues = ColumnHash.int64At(probe.batch, probe.value)
    require(buildKeys.length == buildValues.length, "build key and value columns differ in length")
    require(probeKeys.length == probeValues.length, "probe key and value columns differ in length")
    if (buildKeys.length == 0 || probeKeys.length == 0) then ColumnBatches.emptyLongJoin
    else indexed(buildKeys, buildValues).write(probeKeys, probeValues)

  private def indexed(buildKeys: DecimalColumn, buildValues: Int64Column): BuildTable =
    val table = new BuildTable(buildKeys, buildValues)
    table.insert()
    table

  /** A build table hashed once and probed from many probe batches, as a broadcast join does. */
  final class BuildOnce private[scarlet] (private val table: BuildTable):
    def write(probeKeys: DecimalColumn, probeValues: Int64Column): ColumnBatch =
      if (probeKeys.length == 0) then ColumnBatches.emptyLongJoin
      else table.write(probeKeys, probeValues)

  object BuildOnce:
    private[scarlet] def apply(table: BuildTable): BuildOnce = new BuildOnce(table)

  def buildOnce(buildKeys: DecimalColumn, buildValues: Int64Column): BuildOnce =
    BuildOnce(indexed(buildKeys, buildValues))

  private[scarlet] final class BuildTable(buildKeys: DecimalColumn, buildValues: Int64Column):
    private val rows: Int = buildKeys.length
    private val slotCapacity: Int = ColumnHash.tableSize(rows)
    private val mask: Int = slotCapacity - 1
    private val slotUnscaled: Array[Long] = new Array[Long](slotCapacity)
    private val head: Array[Int] = new Array[Int](slotCapacity)
    private val next: Array[Int] = new Array[Int](rows)
    private val buildKeyValues: Array[Long] = buildKeys.values
    private val buildScale: Int = buildKeys.scale
    private val keyWords: Array[Long] = buildKeys.validity.words

    Arrays.fill(head, -1)
    Arrays.fill(next, -1)

    def insert(): Unit =
      var row = 0
      while (row < rows) {
        if (Validity.isSet(keyWords, row)) then
          val key = buildKeyValues(row)
          var slot = slotOf(key)
          var placed = false
          while (!placed) {
            if (head(slot) == -1) then
              head(slot) = row
              slotUnscaled(slot) = key
              placed = true
            else if (slotUnscaled(slot) == key) then
              next(row) = head(slot)
              head(slot) = row
              placed = true
            else slot = (slot + 1) & mask
          }
        row += 1
      }

    def write(probeKeys: DecimalColumn, probeValues: Int64Column): ColumnBatch =
      var outCapacity = math.max(16, probeKeys.length)
      var filled = 0
      var outKeys = new Array[Long](outCapacity)
      var outBuild = new Array[Long](outCapacity)
      var outProbe = new Array[Long](outCapacity)
      var buildWords = Validity.allocate(outCapacity)
      var probeWords = Validity.allocate(outCapacity)
      val buildValueValues = buildValues.values
      val buildValueWords = buildValues.validity.words
      val probeValueValues = probeValues.values
      val probeValueWords = probeValues.validity.words
      val probeKeyValues = probeKeys.values
      val probeScale = probeKeys.scale
      val probeKeyWords = probeKeys.validity.words
      val probeRows = probeKeys.length
      val sameScale = probeScale == buildScale
      var row = 0
      while (row < probeRows) {
        if (Validity.isSet(probeKeyWords, row)) then
          var targetKey = 0L
          var hasTarget = false
          if (sameScale) then
            targetKey = probeKeyValues(row)
            hasTarget = true
          else
            val (key, scale) = DecimalRules.canonical(probeKeyValues(row), probeScale)
            rescaleToBuild(key, scale) match
              case Some(rescaled) =>
                targetKey = rescaled
                hasTarget = true
              case None => ()
          if (hasTarget) then
            var slot = slotOf(targetKey)
            var resolved = false
            while (!resolved) {
              if (head(slot) == -1) then resolved = true
              else if (slotUnscaled(slot) == targetKey) then
                var buildRow = head(slot)
                while (buildRow != -1) {
                  if (filled == outCapacity) then
                    outCapacity = ColumnHash.doubled(outCapacity)
                    outKeys = Arrays.copyOf(outKeys, outCapacity)
                    outBuild = Arrays.copyOf(outBuild, outCapacity)
                    outProbe = Arrays.copyOf(outProbe, outCapacity)
                    buildWords = Validity.growWords(buildWords, outCapacity)
                    probeWords = Validity.growWords(probeWords, outCapacity)
                  outKeys(filled) = buildKeyValues(buildRow)
                  if (Validity.isSet(buildValueWords, buildRow)) then
                    outBuild(filled) = buildValueValues(buildRow)
                    Validity.setBit(buildWords, filled)
                  if (Validity.isSet(probeValueWords, row)) then
                    outProbe(filled) = probeValueValues(row)
                    Validity.setBit(probeWords, filled)
                  filled += 1
                  buildRow = next(buildRow)
                }
                resolved = true
              else slot = (slot + 1) & mask
            }
        row += 1
      }
      if (filled == 0) then ColumnBatches.emptyLongJoin
      else publish(outKeys, outBuild, outProbe, buildWords, probeWords, outCapacity, filled)

    private def slotOf(key: Long): Int =
      ColumnHash.mixLong(key) & mask

    /**
     * The raw build-scale value equal to a canonical probe key, or `None` when no build row can
     * hold it.
     */
    private def rescaleToBuild(canonicalKey: Long, canonicalScale: Int): Option[Long] =
      if (canonicalScale <= buildScale) then
        val factor = DecimalRules.pow10(buildScale - canonicalScale)
        if (canonicalKey > Long.MaxValue / factor || canonicalKey < Long.MinValue / factor)
        then None
        else Some(canonicalKey * factor)
      else
        val factor = DecimalRules.pow10(canonicalScale - buildScale)
        if (canonicalKey % factor == 0L) then Some(canonicalKey / factor) else None

  private def publish(
      keys: Array[Long],
      buildValues: Array[Long],
      probeValues: Array[Long],
      buildWords: Array[Long],
      probeWords: Array[Long],
      capacity: Int,
      rows: Int,
  ): ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Int64, LogicalType.Int64, LogicalType.Int64),
      Vector(
        Int64Column.of(keys, Validity.prefixValid(capacity, rows), rows),
        Int64Column.of(buildValues, Validity.fromWords(buildWords, capacity), rows),
        Int64Column.of(probeValues, Validity.fromWords(probeWords, capacity), rows),
      ),
      rows,
    )
