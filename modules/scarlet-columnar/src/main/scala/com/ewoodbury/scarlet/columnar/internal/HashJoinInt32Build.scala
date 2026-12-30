package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

/**
 * The open int build table shared by every probe of an int join.
 *
 * The table is built once in [[HashJoin.openInt32]], then probed from many probe batches. The
 * filtering and output walk stays in [[HashJoin]]; this file holds the build table itself and its
 * probes.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object HashJoinInt32Build:

  /**
   * Build table shared by every probe. `probe` writes `(key, probe value, build value)`. An empty
   * build returns an empty batch when `preserveProbe` is false. `preserveProbe` keeps the probe
   * side: each probe-side row with no partner is emitted, including a null probe key, and the
   * build value's absence bit is set. Its validity bit stays clear. A null value is not absence. A
   * null build key is not inserted, so it does not match probe key 0. The chain walk is
   * newest-first, which is a kernel detail.
   */
  final class Int32Build private[HashJoinInt32Build] (
      index: Option[JoinSlots],
      buildKeys: Array[Int],
      buildKeyWords: Array[Long],
      buildValues: Array[Int],
      buildValueWords: Array[Long],
      rows: Int,
  ):

    private[scarlet] def insert(): Unit =
      index match
        case None => ()
        case Some(slots) =>
          var row = 0
          while (row < rows) {
            // A null key stays out of the table. Its payload is 0, and inserting it would match
            // probe key 0.
            if (Validity.isSet(buildKeyWords, row)) then slots.insert(buildKeys(row), row)
            row += 1
          }

    /** Slots in the open-addressed table. An empty build reports zero. */
    private[scarlet] def slotCount: Int =
      index match
        case None => 0
        case Some(slots) => slots.slots

    /** Inner probe. A probe row with no build match, including a null key, is dropped. */
    def probe(side: HashJoin.JoinSide): ColumnBatch = probe(side, preserveProbe = false)

    /**
     * `preserveProbe` appends each probe-side row with no partner. The build value's absence bit
     * is set on that row, and its validity bit stays clear. A null probe key does not match and is
     * kept only when `preserveProbe` is set. A null value is not absence.
     */
    def probe(side: HashJoin.JoinSide, preserveProbe: Boolean): ColumnBatch =
      val probeKeys = ColumnHash.int32At(side.batch, side.key)
      val probeValues = ColumnHash.int32At(side.batch, side.value)
      require(
        probeKeys.length == probeValues.length,
        "probe key and value columns differ in length",
      )
      if (probeKeys.length == 0 || (rows == 0 && !preserveProbe)) then ColumnBatches.emptyIntJoin
      else writeProbe(probeKeys, probeValues, preserveProbe)

    private def writeProbe(
        probeKeys: Int32Column,
        probeValues: Int32Column,
        preserveProbe: Boolean,
    ): ColumnBatch =
      val probeKeyValuesEarly = probeKeys.values
      val probeKeyWordsEarly = probeKeys.validity.words
      val reserved = HashJoin.matchReserve(
        index,
        probeKeyValuesEarly,
        probeKeyWordsEarly,
        probeKeys.length,
        rows,
        preserveProbe,
      )
      if (reserved == 0) then ColumnBatches.emptyIntJoin
      else if (!preserveProbe) then
        index match
          case Some(slots) =>
            JoinWrite.writePresent(
              slots,
              buildKeys,
              buildValues,
              buildValueWords,
              rows,
              probeKeys,
              probeValues,
              reserved,
              probeBeforeBuild = true,
            ) match
              case Some(batch) => batch
              case None => writeProbeReserved(probeKeys, probeValues, preserveProbe, reserved)
          case None => writeProbeReserved(probeKeys, probeValues, preserveProbe, reserved)
      else writeProbeReserved(probeKeys, probeValues, preserveProbe, reserved)

    private def writeProbeReserved(
        probeKeys: Int32Column,
        probeValues: Int32Column,
        preserveProbe: Boolean,
        reserved: Int,
    ): ColumnBatch =
      var outCapacity = reserved
      var filled = 0
      var outKeys = new Array[Int](outCapacity)
      var outProbe = new Array[Int](outCapacity)
      var outBuild = new Array[Int](outCapacity)
      var keyWords = Validity.allocate(outCapacity)
      var probeWords = Validity.allocate(outCapacity)
      var buildWords = Validity.allocate(outCapacity)
      var buildAbsence =
        if (preserveProbe) then Some(Validity.allocate(outCapacity)) else None
      val probeValueValues = probeValues.values
      val probeValueWords = probeValues.validity.words
      val probeKeyValues = probeKeys.values
      val probeKeyWords = probeKeys.validity.words
      val probeRows = probeKeys.length

      def grow(): Unit =
        outCapacity = ColumnHash.doubled(outCapacity)
        outKeys = Arrays.copyOf(outKeys, outCapacity)
        outProbe = Arrays.copyOf(outProbe, outCapacity)
        outBuild = Arrays.copyOf(outBuild, outCapacity)
        keyWords = Validity.growWords(keyWords, outCapacity)
        probeWords = Validity.growWords(probeWords, outCapacity)
        buildWords = Validity.growWords(buildWords, outCapacity)
        buildAbsence = buildAbsence.map(bits => Validity.growWords(bits, outCapacity))

      def append(
          key: Int,
          keyPresent: Boolean,
          probeValue: Int,
          probePresent: Boolean,
          buildValue: Int,
          buildPresent: Boolean,
      ): Unit =
        if (filled == outCapacity) then grow()
        outKeys(filled) = key
        if (keyPresent) then Validity.setBit(keyWords, filled)
        if (probePresent) then
          outProbe(filled) = probeValue
          Validity.setBit(probeWords, filled)
        if (buildPresent) then
          outBuild(filled) = buildValue
          Validity.setBit(buildWords, filled)
        filled += 1

      def appendUnmatched(probeRow: Int): Unit =
        append(
          probeKeyValues(probeRow),
          Validity.isSet(probeKeyWords, probeRow),
          probeValueValues(probeRow),
          Validity.isSet(probeValueWords, probeRow),
          0,
          false,
        )
        buildAbsence.foreach(bits => Validity.setBit(bits, filled - 1))

      var row = 0
      while (row < probeRows) {
        if (!Validity.isSet(probeKeyWords, row)) then
          if (preserveProbe) then appendUnmatched(row)
        else if (rows == 0) then
          if (preserveProbe) then appendUnmatched(row)
        else
          val key = probeKeyValues(row)
          index match
            case None =>
              if (preserveProbe) then appendUnmatched(row)
            case Some(slots) =>
              val slot = slots.locate(key)
              if (slot < 0) then
                if (preserveProbe) then appendUnmatched(row)
              else
                var buildRow = slots.headRow(slot)
                while (buildRow != -1) {
                  val buildPresent = Validity.isSet(buildValueWords, buildRow)
                  append(
                    buildKeys(buildRow),
                    true,
                    probeValueValues(row),
                    Validity.isSet(probeValueWords, row),
                    if (buildPresent) then buildValues(buildRow) else 0,
                    buildPresent,
                  )
                  buildRow = slots.nextRow(buildRow)
                }
        row += 1
      }
      if (filled == 0) then ColumnBatches.emptyIntJoin
      // publish takes its value arrays as (first, second). Passing probe first writes
      // (key, probe, build), which the broadcast path turns into (key, left, right).
      // The missing build value is that second column. An inner probe passes no absence words.
      else if (preserveProbe) then
        HashJoin.publish(
          outKeys,
          outProbe,
          outBuild,
          probeWords,
          buildWords,
          outCapacity,
          filled,
          keyWords,
          secondAbsence = buildAbsence,
        )
      else
        HashJoin.publish(
          outKeys,
          outProbe,
          outBuild,
          probeWords,
          buildWords,
          outCapacity,
          filled,
          keyWords,
        )

    /** Live build rows in this table. Null keys are not included. */
    private[scarlet] def buildRows: Int = rows

    /**
     * Full-outer probe. A probe row with no partner is kept, including a null probe key. Each
     * emitted match sets one bit in `matched`. `matched` is owned by this probe: plain stores, and
     * no other probe writes it. A null probe key sets no bit. Output is `(key, probe, build)`.
     */
    def probeFull(side: HashJoin.JoinSide, matched: Array[Long]): ColumnBatch =
      require(
        matched.length == ((rows + 63) >>> 6),
        s"matched bitmap has ${matched.length} words for $rows build rows",
      )
      val probeKeys = ColumnHash.int32At(side.batch, side.key)
      val probeValues = ColumnHash.int32At(side.batch, side.value)
      require(
        probeKeys.length == probeValues.length,
        "probe key and value columns differ in length",
      )
      if (probeKeys.length == 0 || rows == 0) then probe(side, preserveProbe = true)
      else writeTracked(probeKeys, probeValues, matched)

    /**
     * Build rows whose bit is clear, in table order. Output is `(key, absent probe, build value)`.
     * `None` means every build row was matched, or the table is empty. A null build key is not a
     * row of this table.
     */
    def unmatchedBuild(matched: Array[Long]): Option[ColumnBatch] =
      require(
        matched.length == ((rows + 63) >>> 6),
        s"matched bitmap has ${matched.length} words for $rows build rows",
      )
      var clear = 0
      var row = 0
      while (row < rows) {
        if (!Validity.isSet(matched, row)) then clear += 1
        row += 1
      }
      if (clear == 0) then None else Some(writeUnmatched(matched, clear))

    private def writeTracked(
        probeKeys: Int32Column,
        probeValues: Int32Column,
        matched: Array[Long],
    ): ColumnBatch =
      val reserved = HashJoin.matchReserve(
        index,
        probeKeys.values,
        probeKeys.validity.words,
        probeKeys.length,
        rows,
        keepMisses = true,
      )
      if (reserved == 0) then ColumnBatches.emptyIntJoin
      else writeTrackedReserved(probeKeys, probeValues, matched, reserved)

    private def writeTrackedReserved(
        probeKeys: Int32Column,
        probeValues: Int32Column,
        matched: Array[Long],
        reserved: Int,
    ): ColumnBatch =
      var outCapacity = reserved
      var filled = 0
      var outKeys = new Array[Int](outCapacity)
      var outProbe = new Array[Int](outCapacity)
      var outBuild = new Array[Int](outCapacity)
      var keyWords = Validity.allocate(outCapacity)
      var probeWords = Validity.allocate(outCapacity)
      var buildWords = Validity.allocate(outCapacity)
      var buildAbsence = Validity.allocate(outCapacity)
      val probeValueValues = probeValues.values
      val probeValueWords = probeValues.validity.words
      val probeKeyValues = probeKeys.values
      val probeKeyWords = probeKeys.validity.words
      val probeRows = probeKeys.length

      def grow(): Unit =
        outCapacity = ColumnHash.doubled(outCapacity)
        outKeys = Arrays.copyOf(outKeys, outCapacity)
        outProbe = Arrays.copyOf(outProbe, outCapacity)
        outBuild = Arrays.copyOf(outBuild, outCapacity)
        keyWords = Validity.growWords(keyWords, outCapacity)
        probeWords = Validity.growWords(probeWords, outCapacity)
        buildWords = Validity.growWords(buildWords, outCapacity)
        buildAbsence = Validity.growWords(buildAbsence, outCapacity)

      def append(
          key: Int,
          keyPresent: Boolean,
          probeValue: Int,
          probePresent: Boolean,
          buildValue: Int,
          buildPresent: Boolean,
      ): Unit =
        if (filled == outCapacity) then grow()
        outKeys(filled) = key
        if (keyPresent) then Validity.setBit(keyWords, filled)
        if (probePresent) then
          outProbe(filled) = probeValue
          Validity.setBit(probeWords, filled)
        if (buildPresent) then
          outBuild(filled) = buildValue
          Validity.setBit(buildWords, filled)
        filled += 1

      def appendUnmatched(probeRow: Int): Unit =
        append(
          probeKeyValues(probeRow),
          Validity.isSet(probeKeyWords, probeRow),
          probeValueValues(probeRow),
          Validity.isSet(probeValueWords, probeRow),
          0,
          false,
        )
        Validity.setBit(buildAbsence, filled - 1)

      var row = 0
      while (row < probeRows) {
        if (!Validity.isSet(probeKeyWords, row)) then appendUnmatched(row)
        else
          val key = probeKeyValues(row)
          index match
            case None => appendUnmatched(row)
            case Some(slots) =>
              val slot = slots.locate(key)
              if (slot < 0) then appendUnmatched(row)
              else
                var buildRow = slots.headRow(slot)
                while (buildRow != -1) {
                  val buildPresent = Validity.isSet(buildValueWords, buildRow)
                  append(
                    buildKeys(buildRow),
                    true,
                    probeValueValues(row),
                    Validity.isSet(probeValueWords, row),
                    if (buildPresent) then buildValues(buildRow) else 0,
                    buildPresent,
                  )
                  // One plain store per emitted pair. `matched` is not shared.
                  Validity.setBit(matched, buildRow)
                  buildRow = slots.nextRow(buildRow)
                }
        row += 1
      }
      if (filled == 0) then ColumnBatches.emptyIntJoin
      else
        HashJoin.publish(
          outKeys,
          outProbe,
          outBuild,
          probeWords,
          buildWords,
          outCapacity,
          filled,
          keyWords,
          secondAbsence = Some(buildAbsence),
        )

    private def writeUnmatched(matched: Array[Long], clear: Int): ColumnBatch =
      val outKeys = new Array[Int](clear)
      val outProbe = new Array[Int](clear)
      val outBuild = new Array[Int](clear)
      val keyWords = Validity.allocate(clear)
      val probeWords = Validity.allocate(clear)
      val buildWords = Validity.allocate(clear)
      val probeAbsence = Validity.allocate(clear)
      var filled = 0
      var row = 0
      while (row < rows) {
        if (!Validity.isSet(matched, row)) then
          outKeys(filled) = buildKeys(row)
          Validity.setBit(keyWords, filled)
          if (Validity.isSet(buildValueWords, row)) then
            outBuild(filled) = buildValues(row)
            Validity.setBit(buildWords, filled)
          // The probe value is the missing side. The build value stays present.
          Validity.setBit(probeAbsence, filled)
          filled += 1
        row += 1
      }
      HashJoin.publish(
        outKeys,
        outProbe,
        outBuild,
        probeWords,
        buildWords,
        clear,
        filled,
        keyWords,
        firstAbsence = Some(probeAbsence),
      )

  private[scarlet] object Int32Build:

    def empty: Int32Build =
      new Int32Build(
        index = None,
        buildKeys = Array.emptyIntArray,
        buildKeyWords = Array.emptyLongArray,
        buildValues = Array.emptyIntArray,
        buildValueWords = Array.emptyLongArray,
        rows = 0,
      )

    def apply(flat: HashJoin.FlatBuild, budget: Long): Int32Build =
      new Int32Build(
        index = Some(new JoinSlots(flat.rows, budget)),
        buildKeys = flat.keys,
        buildKeyWords = flat.keyWords,
        buildValues = flat.values,
        buildValueWords = flat.valueWords,
        rows = flat.rows,
      )
