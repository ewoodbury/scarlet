package com.ewoodbury.scarlet.columnar.internal

/** Binary and uuid key matching for [[WideJoin]]: hash by value, compare on probe. */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object WideJoinMatches:

  def binaryMatches(
      probe: ColumnBatch,
      build: ColumnBatch,
      probeKey: Int,
      buildKey: Int,
  ): (Array[Int], Array[Int], Int) =
    matches(
      binaryAt(probe, probeKey),
      binaryAt(build, buildKey),
      probe.length,
      build.length,
      (column: BinaryColumn, row: Int) =>
        BinaryKey.hashBinary(column.bytes, column.offsets(row), column.offsets(row + 1)),
      (column: BinaryColumn, left: Int, right: Int) => binaryAt(column, left, right),
      (left: BinaryColumn, leftRow: Int, right: BinaryColumn, rightRow: Int) =>
        binaryAt(left, leftRow, right, rightRow),
    )

  def uuidMatches(
      probe: ColumnBatch,
      build: ColumnBatch,
      probeKey: Int,
      buildKey: Int,
  ): (Array[Int], Array[Int], Int) =
    matches(
      uuidAt(probe, probeKey),
      uuidAt(build, buildKey),
      probe.length,
      build.length,
      (column: UuidColumn, row: Int) => BinaryKey.hashUuid(column.msbs(row), column.lssbs(row)),
      (column: UuidColumn, left: Int, right: Int) => uuidAt(column, left, right),
      (left: UuidColumn, leftRow: Int, right: UuidColumn, rightRow: Int) =>
        uuidAt(left, leftRow, right, rightRow),
    )

  private inline def matches[C <: Column](
      probeColumn: C,
      buildColumn: C,
      probeLength: Int,
      buildLength: Int,
      inline hashOf: (C, Int) => Int,
      inline sameInColumn: (C, Int, Int) => Boolean,
      inline sameAcrossColumns: (C, Int, C, Int) => Boolean,
  ): (Array[Int], Array[Int], Int) =
    val cap = ColumnHash.tableSize(math.max(buildLength, 1))
    val mask = cap - 1
    val head = Array.fill(cap)(-1)
    val next = Array.fill(buildLength)(-1)
    val buildWords = buildColumn.validity.words
    var row = 0
    while (row < buildLength) {
      if (Validity.isSet(buildWords, row)) then
        var slot = ColumnHash.mix(hashOf(buildColumn, row)) & mask
        var placed = false
        while (!placed) {
          val existing = head(slot)
          if (existing < 0) then
            head(slot) = row
            placed = true
          else if (sameInColumn(buildColumn, existing, row)) then
            next(row) = existing
            head(slot) = row
            placed = true
          else slot = (slot + 1) & mask
        }
      row += 1
    }
    var outCapacity = math.max(16, probeLength)
    var buildOut = new Array[Int](outCapacity)
    var probeOut = new Array[Int](outCapacity)
    var count = 0
    val probeWords = probeColumn.validity.words
    row = 0
    while (row < probeLength) {
      if (Validity.isSet(probeWords, row)) then
        var slot = ColumnHash.mix(hashOf(probeColumn, row)) & mask
        var done = false
        while (!done) {
          val existing = head(slot)
          if (existing < 0) then done = true
          else if (sameAcrossColumns(buildColumn, existing, probeColumn, row)) then
            var buildRow = existing
            while (buildRow >= 0) {
              if (count == outCapacity) then
                outCapacity = ColumnHash.doubled(outCapacity)
                buildOut = java.util.Arrays.copyOf(buildOut, outCapacity)
                probeOut = java.util.Arrays.copyOf(probeOut, outCapacity)
              buildOut(count) = buildRow
              probeOut(count) = row
              count += 1
              buildRow = next(buildRow)
            }
            done = true
          else slot = (slot + 1) & mask
        }
      row += 1
    }
    (
      java.util.Arrays.copyOf(buildOut, count),
      java.util.Arrays.copyOf(probeOut, count),
      count,
    )

  def binaryAt(column: BinaryColumn, left: Int, right: Int): Boolean =
    BinaryKey.compareBinary(
      column.bytes,
      column.offsets(left),
      column.offsets(left + 1),
      column.bytes,
      column.offsets(right),
      column.offsets(right + 1),
    ) == 0

  def binaryAt(
      left: BinaryColumn,
      leftRow: Int,
      right: BinaryColumn,
      rightRow: Int,
  ): Boolean =
    BinaryKey.compareBinary(
      left.bytes,
      left.offsets(leftRow),
      left.offsets(leftRow + 1),
      right.bytes,
      right.offsets(rightRow),
      right.offsets(rightRow + 1),
    ) == 0

  def uuidAt(column: UuidColumn, left: Int, right: Int): Boolean =
    column.msbs(left) == column.msbs(right) && column.lssbs(left) == column.lssbs(right)

  def uuidAt(
      left: UuidColumn,
      leftRow: Int,
      right: UuidColumn,
      rightRow: Int,
  ): Boolean =
    left.msbs(leftRow) == right.msbs(rightRow) && left.lssbs(leftRow) == right.lssbs(rightRow)

  def binaryAt(batch: ColumnBatch, ordinal: Int): BinaryColumn =
    ColumnKernel.columnAt(batch, ordinal) match
      case column: BinaryColumn => column
      case other =>
        throw new IllegalArgumentException(
          s"column $ordinal is ${other.logicalType}, expected Binary",
        )

  def uuidAt(batch: ColumnBatch, ordinal: Int): UuidColumn =
    ColumnKernel.columnAt(batch, ordinal) match
      case column: UuidColumn => column
      case other =>
        throw new IllegalArgumentException(
          s"column $ordinal is ${other.logicalType}, expected Uuid",
        )
