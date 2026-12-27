package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

/**
 * Open-addressed hash table for one inner join of long keys and `Int64` values on both sides.
 *
 * The caller supplies how a row's key is read and hashed; the key is stored as a `(key, aux)` pair
 * so a caller can keep a secondary part of the key (a decimal scale) beside the hashed long. A
 * null key is never inserted and never probed. Duplicate keys form a chain, newest first, so every
 * probe row emits the full cartesian product. Output is `(key, build, probe)` where the key is the
 * raw build row's key value, read by the caller's `outKey`.
 *
 * Shared by [[IntLongHashJoin]] (int key, aux 0) and [[DecimalHashJoin]] (canonical scaled long,
 * aux scale). This is not [[LongHashJoin]]: that kernel has dense and packed variants and reads
 * its value as a long key side.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] final class LongKeyJoinTable(
    private val rows: Int,
    private val hashOf: (Long, Int) => Int,
):
  private val slotCapacity: Int = ColumnHash.tableSize(rows)
  private val mask: Int = slotCapacity - 1
  private val slotKey: Array[Long] = new Array[Long](slotCapacity)
  private val slotAux: Array[Int] = new Array[Int](slotCapacity)
  private val head: Array[Int] = new Array[Int](slotCapacity)
  private val next: Array[Int] = new Array[Int](rows)

  Arrays.fill(head, -1)
  Arrays.fill(next, -1)

  /** Insert every valid build row. `keyOf` returns the `(key, aux)` pair to store. */
  def insert(keyOf: Int => (Long, Int), valid: Int => Boolean): Unit =
    var row = 0
    while (row < rows) {
      if (valid(row)) then
        val (key, aux) = keyOf(row)
        var slot = slotOf(key, aux)
        var placed = false
        while (!placed) {
          if (head(slot) == -1) then
            head(slot) = row
            slotKey(slot) = key
            slotAux(slot) = aux
            placed = true
          else if (slotKey(slot) == key && slotAux(slot) == aux) then
            next(row) = head(slot)
            head(slot) = row
            placed = true
          else slot = (slot + 1) & mask
        }
      row += 1
    }

  /** Probe with `probeKeyOf` / `probeValid` and publish `(outKey, build, probe)` rows. */
  def write(
      probeRows: Int,
      probeKeyOf: Int => (Long, Int),
      probeValid: Int => Boolean,
      buildValues: Int64Column,
      probeValues: Int64Column,
      outKey: Int => Long,
      publish: (
          Array[Long],
          Array[Long],
          Array[Long],
          Array[Long],
          Array[Long],
          Int,
          Int,
      ) => ColumnBatch,
  ): ColumnBatch =
    var outCapacity = math.max(16, probeRows)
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
    var row = 0
    while (row < probeRows) {
      if (probeValid(row)) then
        val (key, aux) = probeKeyOf(row)
        var slot = slotOf(key, aux)
        var resolved = false
        while (!resolved) {
          if (head(slot) == -1) then resolved = true
          else if (slotKey(slot) == key && slotAux(slot) == aux) then
            var buildRow = head(slot)
            while (buildRow != -1) {
              if (filled == outCapacity) then
                outCapacity = ColumnHash.doubled(outCapacity)
                outKeys = Arrays.copyOf(outKeys, outCapacity)
                outBuild = Arrays.copyOf(outBuild, outCapacity)
                outProbe = Arrays.copyOf(outProbe, outCapacity)
                buildWords = Validity.growWords(buildWords, outCapacity)
                probeWords = Validity.growWords(probeWords, outCapacity)
              outKeys(filled) = outKey(buildRow)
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
    publish(outKeys, outBuild, outProbe, buildWords, probeWords, outCapacity, filled)

  private def slotOf(key: Long, aux: Int): Int = hashOf(key, aux) & mask
