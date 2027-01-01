package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays
import java.util.concurrent.atomic.AtomicInteger

/**
 * Inner hash join of `Int32` keys. Null keys are dropped on both sides. A null value is preserved
 * on a matched row and stored as `0`. The published join is the multiset of matches: multiplicity,
 * values, and null semantics. Order is unspecified.
 *
 * [[innerInt32]] builds from one batch and writes `(key, build value, probe value)`. Within a
 * probe row the build chain is newest-first. That walk is a kernel detail, not a public contract.
 *
 * [[openInt32]] fills one table from every build batch, then probes. A later batch is inserted
 * after an earlier batch, and a later row after an earlier row, so the chain walk is newest-first.
 * That walk is a kernel detail. `probe` writes `(key, probe value, build value)`. The inner
 * broadcast caller restores `(key, left, right)` when the logical left input was the build side.
 * The table is not mutated by a probe, so probes may run together. [[innerInt32]] does not use
 * this table. A non-empty build is estimated before the table is allocated. The estimate covers
 * that table only. An estimate above `buildBudgetBytes` throws `IllegalStateException`.
 *
 * Both tables start at [[InitialBuildSlots]], or at [[ColumnHash.tableSize]] when that is smaller,
 * and double when a new key would push occupied slots above half the capacity. A duplicate key
 * does not grow the table. [[retainedBuildBytes]] still prices `tableSize` slots, so a build that
 * refuses today still refuses. A growth step checks that same price and throws before allocating
 * when the step would exceed the budget.
 *
 * Each side names its key and value ordinals. The probe writes matches directly, with the row
 * index in a `var`, so the hot loop stays allocation-free like `ColumnKernel`. Output columns keep
 * the grown capacity and `length` is the match count, so the result is not copied down to size.
 *
 * A full outer probe records each matched build row in a caller-owned bitmap. The table stays
 * immutable, so each probe thread supplies its own bitmap and the caller ORs them after the probes
 * join. Null build keys are removed before insert: they have no slot and no bit. The bitmap is not
 * part of `buildBudgetBytes`.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object HashJoin:

  /**
   * First open-addressed capacity. A build whose ideal table is smaller starts at that size and
   * does not grow. A larger build starts here.
   */
  private[scarlet] val InitialBuildSlots: Int = 4096

  /** One side of the join. `key` and `value` are column ordinals in `batch`. */
  final case class JoinSide(batch: ColumnBatch, key: Int, value: Int)

  private val kernelCalls = new AtomicInteger

  /**
   * Entries to [[innerInt32]] and [[openInt32]] since [[resetKernelCallsForTest]].
   *
   * A mixed join decodes one side and runs on the row executor, so this stays zero. The row
   * executor's hash join does not come through these two methods.
   */
  private[scarlet] def kernelCallsForTest: Int = kernelCalls.get

  /** Clears [[kernelCallsForTest]]. */
  private[scarlet] def resetKernelCallsForTest(): Unit =
    kernelCalls.set(0)

  private def noteKernel(): Unit =
    val _ = kernelCalls.incrementAndGet()

  def innerInt32(build: JoinSide, probe: JoinSide): ColumnBatch =
    noteKernel()
    val buildKeys = ColumnHash.int32At(build.batch, build.key)
    val buildValues = ColumnHash.int32At(build.batch, build.value)
    val probeKeys = ColumnHash.int32At(probe.batch, probe.key)
    val probeValues = ColumnHash.int32At(probe.batch, probe.value)
    require(buildKeys.length == buildValues.length, "build key and value columns differ in length")
    require(probeKeys.length == probeValues.length, "probe key and value columns differ in length")
    if (buildKeys.length == 0 || probeKeys.length == 0) then ColumnBatches.emptyIntJoin
    else indexed(buildKeys, buildValues).write(probeKeys, probeValues)

  /**
   * Match rows [[innerInt32]] would publish. A null key is not a match. A null value is. No output
   * column is allocated.
   */
  private[scarlet] def countInner(build: JoinSide, probe: JoinSide): Int =
    val buildKeys = ColumnHash.int32At(build.batch, build.key)
    val buildValues = ColumnHash.int32At(build.batch, build.value)
    val probeKeys = ColumnHash.int32At(probe.batch, probe.key)
    val probeValues = ColumnHash.int32At(probe.batch, probe.value)
    require(buildKeys.length == buildValues.length, "build key and value columns differ in length")
    require(probeKeys.length == probeValues.length, "probe key and value columns differ in length")
    if (buildKeys.length == 0 || probeKeys.length == 0) then 0
    else indexed(buildKeys, buildValues).countMatches(probeKeys)

  /**
   * `build * 31 + probe` over the matches [[countInner]] would count. A null value on either side
   * drops that match. An empty side is zero. The chain is folded once per build slot. This does
   * not call [[JoinWrite.writeGrouped]], [[JoinWrite.writeDense]], or the per-row writer.
   */
  private[scarlet] def sumValuePair(build: JoinSide, probe: JoinSide): Long =
    val buildKeys = ColumnHash.int32At(build.batch, build.key)
    val buildValues = ColumnHash.int32At(build.batch, build.value)
    val probeKeys = ColumnHash.int32At(probe.batch, probe.key)
    val probeValues = ColumnHash.int32At(probe.batch, probe.value)
    require(buildKeys.length == buildValues.length, "build key and value columns differ in length")
    require(probeKeys.length == probeValues.length, "probe key and value columns differ in length")
    if (buildKeys.length == 0 || probeKeys.length == 0) then 0L
    else indexed(buildKeys, buildValues).foldValuePair(probeKeys, probeValues)

  /**
   * Sum of triples an inner join already wrote. Column 1 is the build value and column 2 is the
   * probe value, which is what [[innerInt32]] publishes. A null on either value drops the row. The
   * in-budget probe uses [[sumValuePair]] and does not write these columns.
   */
  private[scarlet] def sumWrittenPairs(batches: Vector[ColumnBatch]): Long =
    batches.foldLeft(0L)((total, batch) => total + sumWrittenPair(batch))

  private def sumWrittenPair(batch: ColumnBatch): Long =
    val rows = batch.length
    if (rows == 0) then 0L
    else
      val left = ColumnHash.int32At(batch, 1)
      val right = ColumnHash.int32At(batch, 2)
      val leftDense = Validity.livePresent(left.validity, rows)
      val rightDense = Validity.livePresent(right.validity, rows)
      if (leftDense && rightDense) then sumDenseWritten(left.values, right.values, rows)
      else sumSparseWritten(left, right, rows, leftDense, rightDense)

  private def sumDenseWritten(left: Array[Int], right: Array[Int], rows: Int): Long =
    var row = 0
    var sum = 0L
    while (row < rows) {
      sum += left(row).toLong * 31L + right(row).toLong
      row += 1
    }
    sum

  private def sumSparseWritten(
      left: Int32Column,
      right: Int32Column,
      rows: Int,
      leftDense: Boolean,
      rightDense: Boolean,
  ): Long =
    val leftValues = left.values
    val rightValues = right.values
    val leftWords = left.validity.words
    val rightWords = right.validity.words
    var row = 0
    var sum = 0L
    while (row < rows) {
      val leftOk = leftDense || Validity.isSet(leftWords, row)
      if (leftOk && (rightDense || Validity.isSet(rightWords, row))) then
        sum += leftValues(row).toLong * 31L + rightValues(row).toLong
      row += 1
    }
    sum

  /**
   * One build table for every batch in `sides`, in vector order. An empty input, or batches whose
   * live lengths sum to zero, probes to an empty batch and allocates nothing. A non-int column or
   * a bad ordinal fails before the table is built. Otherwise [[retainedBuildBytes]] is compared
   * with `buildBudgetBytes` before any table array is allocated.
   */
  def openInt32(sides: Vector[JoinSide], buildBudgetBytes: Long): Int32Build =
    noteKernel()
    val checked = sides.map(checkedSide)
    val totalLong = checked.iterator.map(side => side.keys.length.toLong).sum
    require(totalLong <= Int.MaxValue.toLong, s"build side has $totalLong rows")
    val total = totalLong.toInt
    if (total == 0) then Int32Build.empty
    else
      val estimate = retainedBuildBytes(total)
      if (estimate > buildBudgetBytes) then refuseBuild(total, estimate, buildBudgetBytes)
      else
        val flat = copyBuild(checked, total)
        val table = Int32Build(flat, buildBudgetBytes)
        table.insert()
        table

  /**
   * Retained bytes of the open build table for `rows` live build rows. Each row keeps a 4-byte
   * key, a 4-byte value, and one byte for the validity bitmaps. Each slot keeps a 4-byte key and a
   * 4-byte head; a slot is free when its head is -1. Each row also keeps a 4-byte chain link. The
   * validity charge is whole bytes, which rounds those bitsets up, and a fixed allowance covers
   * the array headers and alignment. This is the build table only. A full outer join's matched-row
   * bitmaps are allocated beside the table and are not included.
   */
  private[scarlet] def retainedBuildBytes(rows: Int): Long =
    retainedAt(rows, ColumnHash.tableSize(rows))

  /**
   * [[retainedBuildBytes]] with an explicit slot count. The per-slot chain-length array is not
   * included, so a growth check prices the same bytes as the upfront refusal.
   */
  private[columnar] def retainedAt(rows: Int, slots: Int): Long =
    val rowBytes = 4L + 4L + 1L
    val slotBytes = 4L + 4L
    val chainBytes = 4L
    val headers = 256L
    rows.toLong * rowBytes + slots.toLong * slotBytes + rows.toLong * chainBytes + headers

  private[columnar] def refuseSized(rows: Int, estimate: Long, budget: Long): Nothing =
    refuseBuild(rows, estimate, budget)

  private def refuseBuild(rows: Int, estimate: Long, budget: Long): Nothing =
    throw new IllegalStateException(
      s"broadcast build table retains about $estimate bytes for $rows rows, above the budget of $budget bytes",
    )

  private def checkedSide(side: JoinSide): CheckedSide =
    val keys = ColumnHash.int32At(side.batch, side.key)
    val values = ColumnHash.int32At(side.batch, side.value)
    require(keys.length == values.length, "build key and value columns differ in length")
    CheckedSide(keys, values)

  private def copyBuild(sides: Vector[CheckedSide], total: Int): FlatBuild =
    val keys = new Array[Int](total)
    val values = new Array[Int](total)
    val keyWords = Validity.allocate(total)
    val valueWords = Validity.allocate(total)
    var cursor = 0
    sides.foreach { side =>
      val count = side.keys.length
      System.arraycopy(side.keys.values, 0, keys, cursor, count)
      System.arraycopy(side.values.values, 0, values, cursor, count)
      var row = 0
      while (row < count) {
        if (Validity.isSet(side.keys.validity.words, row)) then
          Validity.setBit(keyWords, cursor + row)
        if (Validity.isSet(side.values.validity.words, row)) then
          Validity.setBit(valueWords, cursor + row)
        row += 1
      }
      cursor += count
    }
    FlatBuild(total, keys, keyWords, values, valueWords)

  private final case class CheckedSide(keys: Int32Column, values: Int32Column)

  private[scarlet] final case class FlatBuild(
      rows: Int,
      keys: Array[Int],
      keyWords: Array[Long],
      values: Array[Int],
      valueWords: Array[Long],
  )

  private def indexed(buildKeys: Int32Column, buildValues: Int32Column): BuildTable =
    val table = new BuildTable(buildKeys, buildValues)
    table.insert()
    table

  /** A build table hashed once and probed from many probe batches, as a broadcast join does. */
  final class BuildOnce private[scarlet] (private val table: BuildTable):
    /** Whether no two build rows have one key. */
    def unique: Boolean = table.unique

    /** The most build rows that have one key. */
    def most: Int = table.most

    /** How many build rows each row of `probeKeys` matches. */
    def counts(probeKeys: Int32Column): Array[Int] = table.counts(probeKeys)

    def write(probeKeys: Int32Column, probeValues: Int32Column): ColumnBatch =
      if (probeKeys.length == 0) then ColumnBatches.emptyIntJoin
      else table.write(probeKeys, probeValues)

  object BuildOnce:
    private[scarlet] def apply(table: BuildTable): BuildOnce = new BuildOnce(table)

  def buildOnce(buildKeys: Int32Column, buildValues: Int32Column): BuildOnce =
    noteKernel()
    BuildOnce(indexed(buildKeys, buildValues))

  /** Slot count of one shuffle-hash build. An empty side reports zero. */
  private[scarlet] def innerSlotCount(build: JoinSide): Int =
    val keys = ColumnHash.int32At(build.batch, build.key)
    val values = ColumnHash.int32At(build.batch, build.value)
    require(keys.length == values.length, "build key and value columns differ in length")
    if (keys.length == 0) then 0 else indexed(keys, values).slotCount

  private[scarlet] final class BuildTable(buildKeys: Int32Column, buildValues: Int32Column):
    private val rows: Int = buildKeys.length
    private val slots = new JoinSlots(rows, Long.MaxValue)
    def unique: Boolean = slots.maxChain <= 1
    def most: Int = slots.maxChain

    def counts(probeKeys: Int32Column): Array[Int] =
      val found = new Array[Int](probeKeys.length)
      var row = 0
      while (row < found.length) {
        if (Validity.isSet(probeKeys.validity.words, row)) then
          val slot = slots.locate(probeKeys.values(row))
          if (slot >= 0) then found(row) = slots.chainAt(slot)
        row += 1
      }
      found

    private val buildKeyValues: Array[Int] = buildKeys.values
    private val keyWords: Array[Long] = buildKeys.validity.words

    def insert(): Unit =
      // An all-valid key column has nothing to skip. The bit test stays when a null is possible.
      if (Validity.livePresent(keyWords, rows)) then insertPresent()
      else insertSparse()

    private def insertPresent(): Unit =
      var row = 0
      while (row < rows) {
        slots.insert(buildKeyValues(row), row)
        row += 1
      }

    private def insertSparse(): Unit =
      var row = 0
      while (row < rows) {
        if (Validity.isSet(keyWords, row)) then slots.insert(buildKeyValues(row), row)
        row += 1
      }

    def slotCount: Int = slots.slots

    /** Inner matches. A null probe key contributes nothing. */
    def countMatches(probeKeys: Int32Column): Int =
      slots.countOutput(
        probeKeys.values,
        probeKeys.validity.words,
        probeKeys.length,
        keepMisses = false,
      )

    /** [[countMatches]] as `build * 31 + probe`. A null value on either side adds nothing. */
    def foldValuePair(probeKeys: Int32Column, probeValues: Int32Column): Long =
      slots.foldValuePair(
        buildValues.values,
        buildValues.validity.words,
        rows,
        probeKeys.values,
        probeKeys.validity.words,
        probeValues.values,
        probeValues.validity.words,
        probeKeys.length,
      )

    def write(probeKeys: Int32Column, probeValues: Int32Column): ColumnBatch =
      val buildValueValues = buildValues.values
      val buildValueWords = buildValues.validity.words
      val probeValueValues = probeValues.values
      val probeValueWords = probeValues.validity.words
      val probeKeyValues = probeKeys.values
      val probeKeyWords = probeKeys.validity.words
      val probeRows = probeKeys.length
      val reserved =
        matchReserve(
          Some(slots),
          probeKeyValues,
          probeKeyWords,
          probeRows,
          rows,
          keepMisses = false,
        )
      val present = JoinWrite.dense(probeKeys, probeValues, buildValues)
      if (reserved == 0) then ColumnBatches.emptyIntJoin
      else if (slots.maxChain > 1 && probeRows <= JoinWrite.MaxProbeRows && present) then
        // One walk of each chain, then a copy per hit. A null stays on the loop below.
        JoinWrite.writeGrouped(slots, buildValueValues, probeKeys, probeValues, reserved)
      else if (present) then
        JoinWrite.writeDense(
          slots,
          buildKeyValues,
          buildValueValues,
          probeKeyValues,
          probeValueValues,
          probeRows,
          reserved,
          probeBeforeBuild = false,
        )
      else
        var outCapacity = reserved
        var filled = 0
        var outKeys = new Array[Int](outCapacity)
        var outBuild = new Array[Int](outCapacity)
        var outProbe = new Array[Int](outCapacity)
        var buildWords = Validity.allocate(outCapacity)
        var probeWords = Validity.allocate(outCapacity)
        var row = 0
        while (row < probeRows) {
          if (Validity.isSet(probeKeyWords, row)) then
            val key = probeKeyValues(row)
            val slot = slots.locate(key)
            if (slot >= 0) then
              var buildRow = slots.headRow(slot)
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
                buildRow = slots.nextRow(buildRow)
              }
          row += 1
        }
        if (filled == 0) then ColumnBatches.emptyIntJoin
        else publish(outKeys, outBuild, outProbe, buildWords, probeWords, outCapacity, filled)

  private[scarlet] def publish(
      keys: Array[Int],
      buildValues: Array[Int],
      probeValues: Array[Int],
      buildWords: Array[Long],
      probeWords: Array[Long],
      capacity: Int,
      rows: Int,
  ): ColumnBatch =
    publish(
      keys,
      buildValues,
      probeValues,
      buildWords,
      probeWords,
      capacity,
      rows,
      Validity.prefixValid(capacity, rows).words,
    )

  /**
   * `firstAbsence` follows the first value array and `secondAbsence` the second. That order is the
   * array order, which an outer probe passes as `(probe, build)`. The inner path passes neither,
   * and this does not allocate a bitmap for it.
   */
  private[scarlet] def publish(
      keys: Array[Int],
      buildValues: Array[Int],
      probeValues: Array[Int],
      buildWords: Array[Long],
      probeWords: Array[Long],
      capacity: Int,
      rows: Int,
      keyWords: Array[Long],
      firstAbsence: Option[Array[Long]] = None,
      secondAbsence: Option[Array[Long]] = None,
  ): ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32, LogicalType.Int32),
      Vector(
        Int32Column.of(keys, Validity.fromWords(keyWords, capacity), rows),
        valueColumn(buildValues, buildWords, firstAbsence, capacity, rows),
        valueColumn(probeValues, probeWords, secondAbsence, capacity, rows),
      ),
      rows,
    )

  private def valueColumn(
      values: Array[Int],
      words: Array[Long],
      absence: Option[Array[Long]],
      capacity: Int,
      rows: Int,
  ): Int32Column =
    val validity = Validity.fromWords(words, capacity)
    absence match
      case Some(bits) if Validity.anySet(bits, rows) =>
        Int32Column.withAbsence(values, validity, Validity.fromWords(bits, capacity), rows)
      case _ => Int32Column.of(values, validity, rows)

  /**
   * Rows to allocate before a probe writes. A chain longer than one stores a multiplicity, so the
   * reserve is the exact match count, including one row per miss when `keepMisses` is set. A
   * unique key has multiplicity one and reserves the probe length. With no chain, the reserve
   * starts at twice the build length, and at least the probe length, and the writer doubles if
   * that is short. Zero means the probe emits nothing.
   */
  private[scarlet] def matchReserve(
      index: Option[JoinSlots],
      probeKeys: Array[Int],
      probeWords: Array[Long],
      probeRows: Int,
      buildRows: Int,
      keepMisses: Boolean,
  ): Int =
    if (probeRows == 0) then 0
    else
      index match
        case Some(table) if table.maxChain > 1 =>
          table.countOutput(probeKeys, probeWords, probeRows, keepMisses)
        case Some(table) if table.maxChain == 0 && !keepMisses => 0
        case Some(_) => math.max(16, probeRows)
        case None =>
          val multiple = math.max(16, buildRows) << 1
          math.max(multiple, math.max(16, probeRows))

  /**
   * The open build table, now in [[HashJoinInt32Build]]; the alias keeps `HashJoin.Int32Build`
   * working.
   */
  private[scarlet] type Int32Build = HashJoinInt32Build.Int32Build
  private[scarlet] val Int32Build = HashJoinInt32Build.Int32Build

  /**
   * Pulls null-key build rows out of `sides`. Insert skips a null key, so it has no slot and no
   * matched-row bit. `None` means every live key is present, and `sides` is returned unchanged.
   * Otherwise the present-key rows are one batch and the null-key rows are carried beside it, in
   * input order.
   */
  private[scarlet] def separateNullBuildKeys(
      sides: Vector[JoinSide],
  ): (Vector[JoinSide], Option[ColumnBatch]) =
    val columns = sides.map { side =>
      val keys = ColumnHash.int32At(side.batch, side.key)
      val values = ColumnHash.int32At(side.batch, side.value)
      require(keys.length == values.length, "build key and value columns differ in length")
      (keys, values)
    }
    val nullRows = columns.foldLeft(0L) { (total, column) =>
      val keys = column._1
      total + (keys.length - Validity.countSet(keys.validity.words, keys.length)).toLong
    }
    require(nullRows <= Int.MaxValue.toLong, s"null build keys has $nullRows rows")
    if (nullRows == 0L) then (sides, None)
    else
      val presentRows = columns.foldLeft(0L)((total, column) => total + column._1.length.toLong) -
        nullRows
      require(presentRows <= Int.MaxValue.toLong, s"present build keys has $presentRows rows")
      val carried = copyBuildRows(columns, keepNullKeys = true, nullRows.toInt)
      val present: Vector[JoinSide] =
        if (presentRows == 0L) then Vector.empty
        else
          Vector(
            JoinSide(
              copyBuildRows(columns, keepNullKeys = false, presentRows.toInt),
              key = 0,
              value = 1,
            ),
          )
      (present, Some(carried))

  /**
   * One `(key, absent probe, build value)` row per null-key build row. The key bit stays clear.
   * The probe value's absence bit is set and its validity bit stays clear. The build value bit is
   * copied. These rows are not inserted.
   */
  private[scarlet] def emitNullBuildKeys(batch: ColumnBatch): ColumnBatch =
    val keys = ColumnHash.int32At(batch, 0)
    val values = ColumnHash.int32At(batch, 1)
    require(keys.length == values.length, "build key and value columns differ in length")
    val count = keys.length
    if (count == 0) then ColumnBatches.emptyIntJoin
    else
      val outKeys = Arrays.copyOf(keys.values, count)
      val outProbe = new Array[Int](count)
      val outBuild = Arrays.copyOf(values.values, count)
      val keyWords = Validity.allocate(count)
      val probeWords = Validity.allocate(count)
      val buildWords = Validity.allocate(count)
      val probeAbsence = Validity.allocate(count)
      var row = 0
      while (row < count) {
        if (Validity.isSet(keys.validity.words, row)) then Validity.setBit(keyWords, row)
        if (Validity.isSet(values.validity.words, row)) then Validity.setBit(buildWords, row)
        Validity.setBit(probeAbsence, row)
        row += 1
      }
      publish(
        outKeys,
        outProbe,
        outBuild,
        probeWords,
        buildWords,
        count,
        count,
        keyWords,
        firstAbsence = Some(probeAbsence),
      )

  private def copyBuildRows(
      columns: Vector[(Int32Column, Int32Column)],
      keepNullKeys: Boolean,
      total: Int,
  ): ColumnBatch =
    val keys = new Array[Int](total)
    val values = new Array[Int](total)
    val keyWords = Validity.allocate(total)
    val valueWords = Validity.allocate(total)
    var cursor = 0
    columns.foreach { case (keyColumn, valueColumn) =>
      val keyValues = keyColumn.values
      val keyValidity = keyColumn.validity.words
      val valueValues = valueColumn.values
      val valueValidity = valueColumn.validity.words
      var row = 0
      while (row < keyColumn.length) {
        val keyPresent = Validity.isSet(keyValidity, row)
        if (keyPresent != keepNullKeys) then
          keys(cursor) = keyValues(row)
          values(cursor) = valueValues(row)
          if (keyPresent) then Validity.setBit(keyWords, cursor)
          if (Validity.isSet(valueValidity, row)) then Validity.setBit(valueWords, cursor)
          cursor += 1
        row += 1
      }
    }
    require(cursor == total, s"copied $cursor build rows, expected $total")
    new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32),
      Vector(
        Int32Column.of(keys, Validity.fromWords(keyWords, total), total),
        Int32Column.of(values, Validity.fromWords(valueWords, total), total),
      ),
      total,
    )
