package com.ewoodbury.scarlet.columnar

import java.util.Arrays

import com.ewoodbury.scarlet.core.DecimalRules

/**
 * Inner hash join of decimal keys and `Int64` row indices.
 *
 * The table is the long shuffle-hash shape, except the slot key is the canonical scaled long:
 * equal values at different scales share a slot. A null key is not inserted and is not probed.
 * Output is `(unscaled, build, probe)` as longs so [[WideJoin]] can gather by those indices. This
 * kernel does not read the spill budget.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
object DecimalHashJoin:

  def inner(build: HashJoin.JoinSide, probe: HashJoin.JoinSide): ColumnBatch =
    val buildKeys = ColumnHash.decimalAt(build.batch, build.key)
    val buildValues = ColumnHash.int64At(build.batch, build.value)
    val probeKeys = ColumnHash.decimalAt(probe.batch, probe.key)
    val probeValues = ColumnHash.int64At(probe.batch, probe.value)
    require(buildKeys.length == buildValues.length, "build key and value columns differ in length")
    require(probeKeys.length == probeValues.length, "probe key and value columns differ in length")
    if (buildKeys.length == 0 || probeKeys.length == 0) then ColumnBatches.emptyLongJoin
    else indexed(buildKeys, buildValues).write(probeKeys, probeValues)

  def prepare(build: HashJoin.JoinSide): PreparedInner =
    val buildKeys = ColumnHash.decimalAt(build.batch, build.key)
    val buildValues = ColumnHash.int64At(build.batch, build.value)
    require(buildKeys.length == buildValues.length, "build key and value columns differ in length")
    if (buildKeys.length == 0) then new PreparedInner(None)
    else new PreparedInner(Some(indexed(buildKeys, buildValues)))

  final class PreparedInner private[DecimalHashJoin] (table: Option[BuildTable]):
    def probe(side: HashJoin.JoinSide): ColumnBatch =
      val probeKeys = ColumnHash.decimalAt(side.batch, side.key)
      val probeValues = ColumnHash.int64At(side.batch, side.value)
      require(
        probeKeys.length == probeValues.length,
        "probe key and value columns differ in length",
      )
      if (probeKeys.length == 0) then ColumnBatches.emptyLongJoin
      else
        table match
          case Some(built) => built.write(probeKeys, probeValues)
          case None => ColumnBatches.emptyLongJoin

  private def indexed(buildKeys: DecimalColumn, buildValues: Int64Column): BuildTable =
    val table = new BuildTable(buildKeys, buildValues)
    table.insert()
    table

  private final class BuildTable(buildKeys: DecimalColumn, buildValues: Int64Column):
    private val rows: Int = buildKeys.length
    private val slotCapacity: Int = ColumnHash.tableSize(rows)
    private val mask: Int = slotCapacity - 1
    private val slotUnscaled: Array[Long] = new Array[Long](slotCapacity)
    private val slotScale: Array[Int] = new Array[Int](slotCapacity)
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
          val (key, scale) = DecimalRules.canonical(buildKeyValues(row), buildScale)
          var slot = slotOf(key, scale)
          var placed = false
          while (!placed) {
            if (head(slot) == -1) then
              head(slot) = row
              slotUnscaled(slot) = key
              slotScale(slot) = scale
              placed = true
            else if (slotUnscaled(slot) == key && slotScale(slot) == scale) then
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
      var row = 0
      while (row < probeRows) {
        if (Validity.isSet(probeKeyWords, row)) then
          val (key, scale) = DecimalRules.canonical(probeKeyValues(row), probeScale)
          var slot = slotOf(key, scale)
          var resolved = false
          while (!resolved) {
            if (head(slot) == -1) then resolved = true
            else if (slotUnscaled(slot) == key && slotScale(slot) == scale) then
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

    private def slotOf(key: Long, scale: Int): Int =
      ColumnHash.mix(DecimalRules.hash(key, scale)) & mask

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
