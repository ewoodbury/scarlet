package com.ewoodbury.scarlet.columnar.internal

/** Binary and uuid key matching for [[WideJoin]]: hash by value, compare on probe. */
import com.ewoodbury.scarlet.core.internal.{MemoryScope, Reservation}

@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object WideJoinMatches:

  def binaryMatches(
      probe: ColumnBatch,
      build: ColumnBatch,
      probeKey: Int,
      buildKey: Int,
  ): (Array[Int], Array[Int], Int) =
    val probeColumn = binaryAt(probe, probeKey)
    val buildColumn = binaryAt(build, buildKey)
    val room = new Reservation(MemoryScope.current)
    try
      matchKeys(
        room,
        build.length,
        probe.length,
        buildColumn,
        probeColumn,
        binaryPresent,
        binaryHash,
        binaryPresent,
        binaryHash,
        binaryAt,
        binaryAt,
      )
    finally room.close()

  def uuidMatches(
      probe: ColumnBatch,
      build: ColumnBatch,
      probeKey: Int,
      buildKey: Int,
  ): (Array[Int], Array[Int], Int) =
    val probeColumn = uuidAt(probe, probeKey)
    val buildColumn = uuidAt(build, buildKey)
    val room = new Reservation(MemoryScope.current)
    try
      matchKeys(
        room,
        build.length,
        probe.length,
        buildColumn,
        probeColumn,
        uuidPresent,
        uuidHash,
        uuidPresent,
        uuidHash,
        uuidAt,
        uuidAt,
      )
    finally room.close()

  private inline def binaryPresent(column: BinaryColumn, row: Int): Boolean =
    column.isValid(row)

  private inline def binaryHash(column: BinaryColumn, row: Int): Int =
    BinaryKey.hashBinary(column.bytes, column.offsets(row), column.offsets(row + 1))

  private inline def uuidPresent(column: UuidColumn, row: Int): Boolean =
    column.isValid(row)

  private inline def uuidHash(column: UuidColumn, row: Int): Int =
    BinaryKey.hashUuid(column.msbs(row), column.lssbs(row))

  /**
   * The shared hash-match walk. Builds a hash table over the valid build rows, chaining equal keys
   * in reverse build order, then probes it in probe order. Null keys are skipped on both sides.
   * The output arrays grow by doubling and are trimmed to the match count. Inline function
   * parameters keep the present/hash/same tests monomorphic, so no `Option`, boxed hash, or
   * closure is created per row.
   */
  private inline def matchKeys[B, P](
      room: Reservation,
      buildLength: Int,
      probeLength: Int,
      buildColumn: B,
      probeColumn: P,
      inline buildPresent: (B, Int) => Boolean,
      inline buildHash: (B, Int) => Int,
      inline probePresent: (P, Int) => Boolean,
      inline probeHash: (P, Int) => Int,
      inline buildSame: (B, Int, Int) => Boolean,
      inline crossSame: (B, Int, P, Int) => Boolean,
  ): (Array[Int], Array[Int], Int) =
    val cap = ColumnHash.tableSize(math.max(buildLength, 1))
    val mask = cap - 1
    val head = Array.fill(cap)(-1)
    val next = Array.fill(buildLength)(-1)
    var row = 0
    while row < buildLength do
      if buildPresent(buildColumn, row) then
        val hash = buildHash(buildColumn, row)
        var slot = ColumnHash.mix(hash) & mask
        var placed = false
        while !placed do
          val existing = head(slot)
          if existing < 0 then
            head(slot) = row
            placed = true
          else if buildSame(buildColumn, existing, row) then
            next(row) = existing
            head(slot) = row
            placed = true
          else slot = (slot + 1) & mask
      row += 1
    var outCapacity = math.max(16, probeLength)
    room.add(outCapacity.toLong * 8L)
    var buildOut = new Array[Int](outCapacity)
    var probeOut = new Array[Int](outCapacity)
    var count = 0
    row = 0
    while row < probeLength do
      if probePresent(probeColumn, row) then
        val hash = probeHash(probeColumn, row)
        var slot = ColumnHash.mix(hash) & mask
        var done = false
        while !done do
          val existing = head(slot)
          if existing < 0 then done = true
          else if crossSame(buildColumn, existing, probeColumn, row) then
            var buildRow = existing
            while buildRow >= 0 do
              if count == outCapacity then
                val before = outCapacity
                outCapacity = ColumnHash.doubled(outCapacity)
                room.add(outCapacity.toLong * 8L - before.toLong * 8L)
                buildOut = java.util.Arrays.copyOf(buildOut, outCapacity)
                probeOut = java.util.Arrays.copyOf(probeOut, outCapacity)
              buildOut(count) = buildRow
              probeOut(count) = row
              count += 1
              buildRow = next(buildRow)
            done = true
          else slot = (slot + 1) & mask
      row += 1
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
