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
    val probeColumn = binaryAt(probe, probeKey)
    val buildColumn = binaryAt(build, buildKey)
    val buildRows = build.length
    val cap = ColumnHash.tableSize(math.max(buildRows, 1))
    val mask = cap - 1
    val head = Array.fill(cap)(-1)
    val next = Array.fill(buildRows)(-1)
    var row = 0
    while row < buildRows do
      if buildColumn.isValid(row) then
        val hash = BinaryKey.hashBinary(
          buildColumn.bytes,
          buildColumn.offsets(row),
          buildColumn.offsets(row + 1),
        )
        var slot = ColumnHash.mix(hash) & mask
        var placed = false
        while !placed do
          val existing = head(slot)
          if existing < 0 then
            head(slot) = row
            placed = true
          else if binaryAt(buildColumn, existing, row) then
            next(row) = existing
            head(slot) = row
            placed = true
          else slot = (slot + 1) & mask
      row += 1
    var outCapacity = math.max(16, probe.length)
    var buildOut = new Array[Int](outCapacity)
    var probeOut = new Array[Int](outCapacity)
    var count = 0
    row = 0
    while row < probe.length do
      if probeColumn.isValid(row) then
        val hash = BinaryKey.hashBinary(
          probeColumn.bytes,
          probeColumn.offsets(row),
          probeColumn.offsets(row + 1),
        )
        var slot = ColumnHash.mix(hash) & mask
        var done = false
        while !done do
          val existing = head(slot)
          if existing < 0 then done = true
          else if binaryAt(buildColumn, existing, probeColumn, row) then
            var buildRow = existing
            while buildRow >= 0 do
              if count == outCapacity then
                outCapacity = ColumnHash.doubled(outCapacity)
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

  def uuidMatches(
      probe: ColumnBatch,
      build: ColumnBatch,
      probeKey: Int,
      buildKey: Int,
  ): (Array[Int], Array[Int], Int) =
    val probeColumn = uuidAt(probe, probeKey)
    val buildColumn = uuidAt(build, buildKey)
    val buildRows = build.length
    val cap = ColumnHash.tableSize(math.max(buildRows, 1))
    val mask = cap - 1
    val head = Array.fill(cap)(-1)
    val next = Array.fill(buildRows)(-1)
    var row = 0
    while row < buildRows do
      if buildColumn.isValid(row) then
        val hash = BinaryKey.hashUuid(buildColumn.msbs(row), buildColumn.lssbs(row))
        var slot = ColumnHash.mix(hash) & mask
        var placed = false
        while !placed do
          val existing = head(slot)
          if existing < 0 then
            head(slot) = row
            placed = true
          else if uuidAt(buildColumn, existing, row) then
            next(row) = existing
            head(slot) = row
            placed = true
          else slot = (slot + 1) & mask
      row += 1
    var outCapacity = math.max(16, probe.length)
    var buildOut = new Array[Int](outCapacity)
    var probeOut = new Array[Int](outCapacity)
    var count = 0
    row = 0
    while row < probe.length do
      if probeColumn.isValid(row) then
        val hash = BinaryKey.hashUuid(probeColumn.msbs(row), probeColumn.lssbs(row))
        var slot = ColumnHash.mix(hash) & mask
        var done = false
        while !done do
          val existing = head(slot)
          if existing < 0 then done = true
          else if uuidAt(buildColumn, existing, probeColumn, row) then
            var buildRow = existing
            while buildRow >= 0 do
              if count == outCapacity then
                outCapacity = ColumnHash.doubled(outCapacity)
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
