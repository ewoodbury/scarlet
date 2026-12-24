package com.ewoodbury.scarlet.columnar.internal

/**
 * The probe walk and the unmatched-build walk that [[LongHashOuter]] and [[StringHashOuter]]
 * share. The kind owns its value arrays and its build table. This owns the output row count, the
 * validity and absence bits, and the growth of those bit arrays.
 *
 * Both walks are `inline`, and the kind's hooks are inline lambdas, so each kind gets its own copy
 * of the loop and no hook is a call. A hook writes values only. Every bit is set here.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] object HashOuterGen:

  /**
   * The bits of one outer output. A kind adds its value arrays and publishes. [[filled]] rows are
   * written in arrays that hold [[capacity]]. `secondAbsence` marks a probe row with no partner.
   * `firstAbsence` marks an unmatched build row.
   */
  final class Rows(
      val capacity: Int,
      val filled: Int,
      val keyWords: Array[Long],
      val probeWords: Array[Long],
      val buildWords: Array[Long],
      val firstAbsence: Option[Array[Long]],
      val secondAbsence: Option[Array[Long]],
  )

  /**
   * One output row per probe row and chain entry, in probe order. A null probe key or an empty
   * build never calls `head`. `preserveProbe` keeps a probe row with no partner. `head` is the
   * first build row of the probe row's key, or `-1`. `alloc(capacity)` resizes the kind's arrays
   * and runs once before the first row. `put(at, probeRow, probePresent, buildRow, buildPresent)`
   * writes row `at`; `buildRow` is `-1` for a probe row with no partner. Each emitted match sets
   * one bit in `matched`, which this walk owns.
   */
  inline def probeRows(
      probeKeyWords: Array[Long],
      probeValueWords: Array[Long],
      buildValueWords: Array[Long],
      probeCount: Int,
      buildCount: Int,
      preserveProbe: Boolean,
      matched: Option[Array[Long]],
      next: Array[Int],
      inline head: Int => Int,
      inline alloc: Int => Unit,
      inline put: (Int, Int, Boolean, Int, Boolean) => Unit,
  ): Rows =
    var capacity = math.max(16, probeCount)
    var filled = 0
    var keyWords = Validity.allocate(capacity)
    var probeWords = Validity.allocate(capacity)
    var buildWords = Validity.allocate(capacity)
    var buildAbsence =
      if (preserveProbe) then Validity.allocate(capacity) else Array.emptyLongArray
    alloc(capacity)

    var row = 0
    while (row < probeCount) {
      var buildRow =
        if (Validity.isSet(probeKeyWords, row) && buildCount > 0) then head(row) else -1
      // An unmatched probe row is emitted once (when preserved); a match walks its chain.
      var more = buildRow >= 0 || preserveProbe
      while (more) {
        if (filled == capacity) then
          capacity = ColumnHash.doubled(capacity)
          alloc(capacity)
          keyWords = Validity.growWords(keyWords, capacity)
          probeWords = Validity.growWords(probeWords, capacity)
          buildWords = Validity.growWords(buildWords, capacity)
          if (preserveProbe) then buildAbsence = Validity.growWords(buildAbsence, capacity)
        val probePresent = Validity.isSet(probeValueWords, row)
        val buildPresent = buildRow >= 0 && Validity.isSet(buildValueWords, buildRow)
        put(filled, row, probePresent, buildRow, buildPresent)
        if (Validity.isSet(probeKeyWords, row)) then Validity.setBit(keyWords, filled)
        if (probePresent) then Validity.setBit(probeWords, filled)
        if (buildPresent) then Validity.setBit(buildWords, filled)
        if (buildRow < 0) then
          if (preserveProbe) then Validity.setBit(buildAbsence, filled)
        else
          matched match
            case Some(bits) => Validity.setBit(bits, buildRow)
            case None => ()
          buildRow = next(buildRow)
        filled += 1
        more = buildRow >= 0
      }
      row += 1
    }
    new Rows(
      capacity,
      filled,
      keyWords,
      probeWords,
      buildWords,
      None,
      if (preserveProbe) then Some(buildAbsence) else None,
    )

  /**
   * One output row per build row that has a present key and no bit in `matched`, in table order,
   * for `clear` such rows. The probe value is absent. `put(at, buildRow, buildPresent)` writes row
   * `at` into arrays of length `clear`.
   */
  inline def unmatchedRows(
      buildCount: Int,
      clear: Int,
      buildKeyWords: Array[Long],
      buildValueWords: Array[Long],
      matched: Array[Long],
      inline put: (Int, Int, Boolean) => Unit,
  ): Rows =
    val keyWords = Validity.allocate(clear)
    val probeWords = Validity.allocate(clear)
    val buildWords = Validity.allocate(clear)
    val probeAbsence = Validity.allocate(clear)
    var filled = 0
    var row = 0
    while (row < buildCount) {
      if (Validity.isSet(buildKeyWords, row) && !Validity.isSet(matched, row)) then
        val present = Validity.isSet(buildValueWords, row)
        put(filled, row, present)
        Validity.setBit(keyWords, filled)
        if (present) then Validity.setBit(buildWords, filled)
        Validity.setBit(probeAbsence, filled)
        filled += 1
      row += 1
    }
    new Rows(clear, filled, keyWords, probeWords, buildWords, Some(probeAbsence), None)
