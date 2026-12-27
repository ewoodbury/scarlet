package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.DecimalRules

/**
 * Inner hash join of decimal keys and `Int64` row indices.
 *
 * The table is [[LongKeyJoinTable]], keyed on the canonical scaled long: equal values at
 * different scales share a slot. A null key is not inserted and is not probed. Output is
 * `(unscaled, build, probe)` as longs so [[WideJoin]] can gather by those indices. This
 * kernel does not read the spill budget.
 */
private[scarlet] object DecimalHashJoin:

  def inner(build: HashJoin.JoinSide, probe: HashJoin.JoinSide): ColumnBatch =
    val buildKeys = ColumnHash.decimalAt(build.batch, build.key)
    val buildValues = ColumnHash.int64At(build.batch, build.value)
    val probeKeys = ColumnHash.decimalAt(probe.batch, probe.key)
    val probeValues = ColumnHash.int64At(probe.batch, probe.value)
    require(buildKeys.length == buildValues.length, "build key and value columns differ in length")
    require(probeKeys.length == probeValues.length, "probe key and value columns differ in length")
    if (buildKeys.length == 0 || probeKeys.length == 0) then ColumnBatches.emptyLongJoin
    else buildOnce(buildKeys, buildValues).write(probeKeys, probeValues)

  /** A build table hashed once and probed from many probe batches, as a broadcast join does. */
  final class BuildOnce private[scarlet] (
      private val table: LongKeyJoinTable,
      private val buildKeys: DecimalColumn,
      private val buildValues: Int64Column,
  ):
    def write(probeKeys: DecimalColumn, probeValues: Int64Column): ColumnBatch =
      if (probeKeys.length == 0) then ColumnBatches.emptyLongJoin
      else
        table.write(
          probeKeys.length,
          row => DecimalRules.canonical(probeKeys.values(row), probeKeys.scale),
          row => Validity.isSet(probeKeys.validity.words, row),
          buildValues,
          probeValues,
          row => buildKeys.values(row),
          publish,
        )

  object BuildOnce:
    private[scarlet] def apply(
        table: LongKeyJoinTable,
        buildKeys: DecimalColumn,
        buildValues: Int64Column,
    ): BuildOnce = new BuildOnce(table, buildKeys, buildValues)

  def buildOnce(buildKeys: DecimalColumn, buildValues: Int64Column): BuildOnce =
    val table = new LongKeyJoinTable(
      buildKeys.length,
      (key, scale) => ColumnHash.mix(DecimalRules.hash(key, scale)),
    )
    table.insert(
      row => DecimalRules.canonical(buildKeys.values(row), buildKeys.scale),
      row => Validity.isSet(buildKeys.validity.words, row),
    )
    BuildOnce(table, buildKeys, buildValues)

  private def publish(
      keys: Array[Long],
      buildValues: Array[Long],
      probeValues: Array[Long],
      buildWords: Array[Long],
      probeWords: Array[Long],
      capacity: Int,
      rows: Int,
  ): ColumnBatch =
    if (rows == 0) then ColumnBatches.emptyLongJoin
    else
      new ColumnBatch(
        Vector(LogicalType.Int64, LogicalType.Int64, LogicalType.Int64),
        Vector(
          Int64Column.of(keys, Validity.prefixValid(capacity, rows), rows),
          Int64Column.of(buildValues, Validity.fromWords(buildWords, capacity), rows),
          Int64Column.of(probeValues, Validity.fromWords(probeWords, capacity), rows),
        ),
        rows,
      )
