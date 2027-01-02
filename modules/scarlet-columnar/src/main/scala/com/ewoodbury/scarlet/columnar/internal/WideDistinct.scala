package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.{MemoryScope, Reservation}
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

import DistinctKernel.{BinaryIntern, IntSet, LongSet, UuidIntern}

/**
 * Exact distinct count of one int, long, float, double, decimal, string, date, timestamp, time,
 * binary, or uuid column.
 *
 * Nulls are skipped. An empty string and an empty binary count. `"é"` and `"e\u0301"` stay
 * distinct because each string keeps one canonical id, not its batch-local dictionary code. Binary
 * compares by bytes and uuid by both halves, each interned once into a canonical id.
 * Floating-point values compare by canonical bits: all NaNs are one value and `-0.0` joins `0.0`.
 * Empty input, and a column of only nulls, count as zero. The grouped form is a second pass over
 * the same batches: the group kernel is unchanged, and each output row gains the size of that
 * key's set. Primitive and dictionary-coded arguments use open-addressed sets, and binary and uuid
 * keys or values are interned into unboxed canonical ids instead of boxed cells. A dictionary
 * mapping is cached while the same dictionary array recurs, and a run of equal group keys reuses
 * its slot without re-probing the group table. A null key component keeps its own group, so a null
 * group gains the distinct count of its rows. There is no spill.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[scarlet] object WideDistinct:

  /**
   * Sets start at 64 slots and double as they fill, reserving each new size with the query's
   * memory account before allocating it, so a wide or repeated input pays only for the distinct
   * values it actually holds. The reservation is given back when the count returns.
   */
  def count(batches: Seq[ColumnBatch], ordinal: Int, kind: ColumnKind): Long =
    val room = new Reservation(MemoryScope.current)
    try
      kind match
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp |
            ColumnKind.Time =>
          val seen = new LongSet(64, room)
          batches.foreach(batch => addLongs(seen, batch, ordinal, kind))
          seen.count
        case ColumnKind.Float64 | ColumnKind.Float32 =>
          val seen = new LongSet(64, room)
          batches.foreach(batch => addFloats(seen, batch, ordinal, kind))
          seen.count
        case ColumnKind.Utf8 =>
          // The ids and the texts grow apart, and each sets what it takes itself.
          val words = new Reservation(MemoryScope.current)
          try
            val seen = new IntSet(64, room)
            val intern = new DictIntern(words)
            batches.foreach(batch => addTexts(seen, intern, batch, ordinal))
            seen.count
          finally words.close()
        case ColumnKind.Binary =>
          val intern = new BinaryIntern(room)
          batches.foreach { batch =>
            val column = binaryColumn(batch, ordinal)
            var row = 0
            while row < column.length do
              if column.isValid(row) then
                val _ = intern.idOf(column, row)
              row += 1
          }
          intern.count
        case ColumnKind.Uuid =>
          val intern = new UuidIntern(room)
          batches.foreach { batch =>
            val column = uuidColumn(batch, ordinal)
            var row = 0
            while row < column.length do
              if column.isValid(row) then
                val _ = intern.idOf(column, row)
              row += 1
          }
          intern.count
        case other =>
          throw new IllegalArgumentException(s"distinct of $other is not supported")
    finally room.close()

  /**
   * Appends the distinct count of `distinct` onto a finished group batch. Keys in that batch are
   * columns 0 and, when `key2` is set, 1. Input ordinals are the source columns.
   */
  def attach(
      grouped: ColumnBatch,
      inputs: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      key: Int,
      key2: Option[Int],
      distinct: Int,
  ): ColumnBatch =
    val keyKind = WideGroup.fieldKind(fields, key)
    val key2Kind = key2.map(WideGroup.fieldKind(fields, _))
    val kind = WideGroup.fieldKind(fields, distinct)
    val groups = new Groups(keyKind, key2Kind, kind)
    inputs.foreach(batch => groups.observe(batch, key, key2, distinct))
    val counts = groups.counts(grouped)
    append(grouped, counts)

  private def addLongs(seen: LongSet, batch: ColumnBatch, ordinal: Int, kind: ColumnKind): Unit =
    val column = WideGroup.columnAt(batch, ordinal)
    var row = 0
    while row < batch.length do
      if column.isValid(row) then
        val value = kind match
          case ColumnKind.Int32 =>
            column match
              case ints: Int32Column => ints.values(row).toLong
              case other =>
                throw new IllegalStateException(
                  s"column $ordinal is ${other.logicalType}, expected Int32",
                )
          case ColumnKind.Date =>
            column match
              case dates: DateColumn => dates.values(row).toLong
              case other =>
                throw new IllegalStateException(
                  s"column $ordinal is ${other.logicalType}, expected Date",
                )
          case ColumnKind.Timestamp =>
            column match
              case stamps: TimestampColumn => stamps.values(row)
              case other =>
                throw new IllegalStateException(
                  s"column $ordinal is ${other.logicalType}, expected Timestamp",
                )
          case ColumnKind.Time =>
            column match
              case times: TimeColumn => times.values(row)
              case other =>
                throw new IllegalStateException(
                  s"column $ordinal is ${other.logicalType}, expected Time",
                )
          case _ =>
            column match
              case longs: Int64Column => longs.values(row)
              case other =>
                throw new IllegalStateException(
                  s"column $ordinal is ${other.logicalType}, expected Int64",
                )
        val _ = seen.add(value)
      row += 1

  /**
   * Float distinct for a projected scan, with the same canonical bits as [[count]]: all NaNs are
   * one value and `-0.0` joins `0.0`, matching wide `SELECT DISTINCT`.
   */
  private[scarlet] def countByBits(
      batches: Seq[ColumnBatch],
      ordinal: Int,
      kind: ColumnKind,
  ): Long = count(batches, ordinal, kind)

  private def addFloats(seen: LongSet, batch: ColumnBatch, ordinal: Int, kind: ColumnKind): Unit =
    val column = WideGroup.columnAt(batch, ordinal)
    var row = 0
    while row < batch.length do
      if column.isValid(row) then
        val bits = kind match
          case ColumnKind.Float32 =>
            column match
              case floats: Float32Column =>
                canonicalFloat(floats.values(row))
              case other =>
                throw new IllegalStateException(
                  s"column $ordinal is ${other.logicalType}, expected Float32",
                )
          case _ =>
            column match
              case doubles: Float64Column =>
                canonicalDouble(doubles.values(row))
              case other =>
                throw new IllegalStateException(
                  s"column $ordinal is ${other.logicalType}, expected Float64",
                )
        val _ = seen.add(bits)
      row += 1

  private def canonicalDouble(value: Double): Long =
    val bits = java.lang.Double.doubleToLongBits(value)
    if bits == Long.MinValue then 0L else bits

  private def canonicalFloat(value: Float): Long =
    val bits = java.lang.Float.floatToIntBits(value)
    if bits == Int.MinValue then 0L else bits.toLong

  private def addId(table: IntSet, id: Int): Unit =
    val _ = table.add(id)

  private def addTexts(
      seen: IntSet,
      intern: DictIntern,
      batch: ColumnBatch,
      ordinal: Int,
  ): Unit =
    val column = textColumn(batch, ordinal)
    val mapped = intern.idsOf(column)
    val codes = column.codes
    val words = column.validity.words
    var row = 0
    while row < column.length do
      if Validity.isSet(words, row) then addId(seen, mapped(codes(row)))
      row += 1

  private def append(batch: ColumnBatch, values: Array[Long]): ColumnBatch =
    val column = Int64Column.of(values, Validity.allValid(batch.length), batch.length)
    val columns = batch.columns :+ column
    new ColumnBatch(batch.schema :+ column.logicalType, columns, batch.length)

  private def binaryColumn(batch: ColumnBatch, ordinal: Int): BinaryColumn =
    WideGroup.columnAt(batch, ordinal) match
      case column: BinaryColumn => column
      case other =>
        throw new IllegalStateException(
          s"column $ordinal is ${other.logicalType}, expected Binary",
        )

  private def uuidColumn(batch: ColumnBatch, ordinal: Int): UuidColumn =
    WideGroup.columnAt(batch, ordinal) match
      case column: UuidColumn => column
      case other =>
        throw new IllegalStateException(s"column $ordinal is ${other.logicalType}, expected Uuid")

  private def textColumn(batch: ColumnBatch, ordinal: Int): DictUtf8Column =
    WideGroup.columnAt(batch, ordinal) match
      case column: DictUtf8Column => column
      case other =>
        throw new IllegalStateException(s"column $ordinal is ${other.logicalType}, expected Utf8")

  /** One set per group key. A missing distinct value leaves the key's count at zero. */
  @SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
  private final class Groups(
      leftKind: ColumnKind,
      rightKind: Option[ColumnKind],
      distinctKind: ColumnKind,
  ):
    private val leftText = leftKind == ColumnKind.Utf8
    private val leftBinary = leftKind == ColumnKind.Binary
    private val leftUuid = leftKind == ColumnKind.Uuid
    private val two = rightKind.isDefined
    private val rightText = rightKind.contains(ColumnKind.Utf8)
    private val rightBinary = rightKind.contains(ColumnKind.Binary)
    private val rightUuid = rightKind.contains(ColumnKind.Uuid)
    private val textual = distinctKind == ColumnKind.Utf8
    private val binaryValue = distinctKind == ColumnKind.Binary
    private val uuidValue = distinctKind == ColumnKind.Uuid
    private val leftByRow = leftBinary || leftUuid
    private val rightByRow = rightBinary || rightUuid
    private val intern = new DictIntern
    private val leftBinaryIntern = Option.when(leftBinary)(new BinaryIntern)
    private val leftUuidIntern = Option.when(leftUuid)(new UuidIntern)
    private val rightBinaryIntern = Option.when(rightBinary)(new BinaryIntern)
    private val rightUuidIntern = Option.when(rightUuid)(new UuidIntern)
    private val valueBinaryIntern = Option.when(binaryValue)(new BinaryIntern)
    private val valueUuidIntern = Option.when(uuidValue)(new UuidIntern)
    private var cap = 16
    private var size = 0
    private var used = new Array[Boolean](cap)
    private var leftNulls = new Array[Boolean](cap)
    private var rightNulls = new Array[Boolean](cap)
    private var leftNum = new Array[Long](cap)
    private var rightNum = new Array[Long](cap)
    private var longs = new Array[LongSet](cap)
    private var texts =
      if !two && numericKind(leftKind) && numericKind(distinctKind) then new Array[IntSet](0)
      else new Array[IntSet](cap)
    private val numericOne = !two && numericKind(leftKind) && numericKind(distinctKind)
    private var lastKey = 0L
    private var lastAbsent = false
    private var lastSlot = -1
    private var lastGenLeft = 0L
    private var lastGenRight = 0L
    private var lastGenLeftAbsent = false
    private var lastGenRightAbsent = false
    private var lastGenSlot = -1
    private def numericKind(kind: ColumnKind): Boolean = kind match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp |
          ColumnKind.Time =>
        true
      case _ => false

    def observe(
        batch: ColumnBatch,
        key: Int,
        key2: Option[Int],
        distinct: Int,
    ): Unit =
      if numericOne then observeNumeric(batch, key, distinct)
      else observeGeneral(batch, key, key2, distinct)

    private def numericArrays(column: Column): (Array[Long], Array[Int], Array[Long]) =
      column match
        case found: Int64Column => (found.values, null, found.validity.words)
        case found: TimestampColumn => (found.values, null, found.validity.words)
        case found: TimeColumn => (found.values, null, found.validity.words)
        case found: Int32Column => (null, found.values, found.validity.words)
        case found: DateColumn => (null, found.values, found.validity.words)
        case other =>
          throw new IllegalStateException(s"${other.logicalType} is not a numeric column")

    private def observeNumeric(batch: ColumnBatch, key: Int, distinct: Int): Unit =
      val keyCol = WideGroup.columnAt(batch, key)
      val valueCol = WideGroup.columnAt(batch, distinct)
      val (keyLongs, keyInts, keyWords) = numericArrays(keyCol)
      val (valueLongs, valueInts, valueWords) = numericArrays(valueCol)
      val rows = batch.length
      var row = 0
      while row < rows do
        val absent = !Validity.isSet(keyWords, row)
        val left =
          if absent then 0L else if keyInts != null then keyInts(row).toLong else keyLongs(row)
        val slot =
          if lastSlot >= 0 && left == lastKey && absent == lastAbsent then lastSlot
          else
            if (size + 1) * 10 > cap * 7 then grow()
            val found = locateNumeric(left, absent, create = true)
            lastKey = left
            lastAbsent = absent
            lastSlot = found
            found
        if Validity.isSet(valueWords, row) then
          val value = if valueInts != null then valueInts(row).toLong else valueLongs(row)
          val _ = longs(slot).add(value)
        row += 1

    private def observeGeneral(
        batch: ColumnBatch,
        key: Int,
        key2: Option[Int],
        distinct: Int,
    ): Unit =
      val keyCol = WideGroup.columnAt(batch, key)
      val key2Col = key2.map(ordinal => WideGroup.columnAt(batch, ordinal))
      val distinctCol = WideGroup.columnAt(batch, distinct)
      val leftIds =
        if leftText then intern.idsOf(asUtf8(keyCol))
        else if leftBinary then binaryIds(requireIntern(leftBinaryIntern), keyCol)
        else if leftUuid then uuidIds(requireIntern(leftUuidIntern), keyCol)
        else Array.emptyIntArray
      val rightIds = key2Col match
        case Some(column) if rightText => intern.idsOf(asUtf8(column))
        case Some(column) if rightBinary => binaryIds(requireIntern(rightBinaryIntern), column)
        case Some(column) if rightUuid => uuidIds(requireIntern(rightUuidIntern), column)
        case _ => Array.emptyIntArray
      val valueIds =
        if textual then intern.idsOf(asUtf8(distinctCol))
        else if binaryValue then binaryIds(requireIntern(valueBinaryIntern), distinctCol)
        else if uuidValue then uuidIds(requireIntern(valueUuidIntern), distinctCol)
        else Array.emptyIntArray
      var row = 0
      while row < batch.length do
        val leftValid = keyCol.isValid(row)
        val rightValid = key2Col.forall(_.isValid(row))
        val left =
          if leftValid then keyNumber(keyCol, leftIds, row, leftText, leftByRow) else 0L
        val right =
          if !two then 0L
          else
            key2Col match
              case Some(column) =>
                if rightValid then keyNumber(column, rightIds, row, rightText, rightByRow)
                else 0L
              case None => 0L
        val leftAbsent = !leftValid
        val rightAbsent = two && !rightValid
        val slot =
          if lastGenSlot >= 0 && left == lastGenLeft && right == lastGenRight &&
            leftAbsent == lastGenLeftAbsent && rightAbsent == lastGenRightAbsent
          then lastGenSlot
          else
            val found = slotOf(left, leftAbsent, right, rightAbsent)
            lastGenLeft = left
            lastGenRight = right
            lastGenLeftAbsent = leftAbsent
            lastGenRightAbsent = rightAbsent
            lastGenSlot = found
            found
        if distinctCol.isValid(row) then addValue(slot, distinctCol, distinct, row, valueIds)
        row += 1

    def counts(grouped: ColumnBatch): Array[Long] =
      if numericOne then countsNumeric(grouped)
      else countsGeneral(grouped)

    private def countsNumeric(grouped: ColumnBatch): Array[Long] =
      val rows = grouped.length
      val out = new Array[Long](rows)
      if size == 0 then out
      else
        val keyCol = WideGroup.columnAt(grouped, 0)
        val (keyLongs, keyInts, keyWords) = numericArrays(keyCol)
        var row = 0
        while row < rows do
          val absent = !Validity.isSet(keyWords, row)
          val left =
            if absent then 0L else if keyInts != null then keyInts(row).toLong else keyLongs(row)
          val slot = locateNumeric(left, absent, create = false)
          out(row) = if slot < 0 then 0L else longs(slot).count
          row += 1
        out

    private def countsGeneral(grouped: ColumnBatch): Array[Long] =
      val rows = grouped.length
      val out = new Array[Long](rows)
      if size == 0 then out
      else
        val leftCol = WideGroup.columnAt(grouped, 0)
        val leftIds =
          if leftText then intern.idsOf(asUtf8(leftCol))
          else if leftBinary then findBinaryIds(requireIntern(leftBinaryIntern), leftCol)
          else if leftUuid then findUuidIds(requireIntern(leftUuidIntern), leftCol)
          else Array.emptyIntArray
        val rightCol = if two then Some(WideGroup.columnAt(grouped, 1)) else None
        val rightIds = rightCol match
          case Some(column) if rightText => intern.idsOf(asUtf8(column))
          case Some(column) if rightBinary =>
            findBinaryIds(requireIntern(rightBinaryIntern), column)
          case Some(column) if rightUuid => findUuidIds(requireIntern(rightUuidIntern), column)
          case _ => Array.emptyIntArray
        var row = 0
        while row < rows do
          val leftValid = leftCol.isValid(row)
          val rightValid = rightCol.forall(_.isValid(row))
          val left =
            if leftValid then keyNumber(leftCol, leftIds, row, leftText, leftByRow) else 0L
          val right =
            if !two then 0L
            else
              rightCol match
                case Some(column) =>
                  if rightValid then keyNumber(column, rightIds, row, rightText, rightByRow)
                  else 0L
                case None => 0L
          val slot = locate(left, !leftValid, right, two && !rightValid, create = false)
          out(row) = if slot < 0 then 0L else sizeAt(slot)
          row += 1
        out

    private def addValue(
        slot: Int,
        column: Column,
        distinct: Int,
        row: Int,
        valueIds: Array[Int],
    ): Unit =
      if textual then
        column match
          case text: DictUtf8Column => addId(texts(slot), valueIds(text.codes(row)))
          case other =>
            throw new IllegalStateException(
              s"column $distinct is ${other.logicalType}, expected Utf8",
            )
      else if binaryValue then
        column match
          case _: BinaryColumn => addId(texts(slot), valueIds(row))
          case other =>
            throw new IllegalStateException(
              s"column $distinct is ${other.logicalType}, expected Binary",
            )
      else if uuidValue then
        column match
          case _: UuidColumn => addId(texts(slot), valueIds(row))
          case other =>
            throw new IllegalStateException(
              s"column $distinct is ${other.logicalType}, expected Uuid",
            )
      else
        val value = distinctKind match
          case ColumnKind.Int32 =>
            column match
              case ints: Int32Column => ints.values(row).toLong
              case other =>
                throw new IllegalStateException(
                  s"column $distinct is ${other.logicalType}, expected Int32",
                )
          case ColumnKind.Int64 =>
            column match
              case longs: Int64Column => longs.values(row)
              case other =>
                throw new IllegalStateException(
                  s"column $distinct is ${other.logicalType}, expected Int64",
                )
          case ColumnKind.Date =>
            column match
              case dates: DateColumn => dates.values(row).toLong
              case other =>
                throw new IllegalStateException(
                  s"column $distinct is ${other.logicalType}, expected Date",
                )
          case ColumnKind.Timestamp =>
            column match
              case stamps: TimestampColumn => stamps.values(row)
              case other =>
                throw new IllegalStateException(
                  s"column $distinct is ${other.logicalType}, expected Timestamp",
                )
          case ColumnKind.Time =>
            column match
              case times: TimeColumn => times.values(row)
              case other =>
                throw new IllegalStateException(
                  s"column $distinct is ${other.logicalType}, expected Time",
                )
          case ColumnKind.Float64 =>
            column match
              case doubles: Float64Column => canonicalDouble(doubles.values(row))
              case other =>
                throw new IllegalStateException(
                  s"column $distinct is ${other.logicalType}, expected Float64",
                )
          case ColumnKind.Float32 =>
            column match
              case floats: Float32Column => canonicalFloat(floats.values(row))
              case other =>
                throw new IllegalStateException(
                  s"column $distinct is ${other.logicalType}, expected Float32",
                )
          case ColumnKind.Decimal(_, _) =>
            column match
              case decimals: DecimalColumn =>
                decimalKey(decimals.values(row), decimals.scale)
              case other =>
                throw new IllegalStateException(
                  s"column $distinct is ${other.logicalType}, expected Decimal",
                )
          case other =>
            throw new IllegalArgumentException(s"distinct of $other is not supported")
        val _ = longs(slot).add(value)

    /**
     * Decimal identity across scales: strip trailing zeros while scale allows, then pack the
     * normalized unscaled value (at most 18 digits, so below 2^60) with its scale in the low 4
     * bits. Packing is injective, so equal decimals at different scales share one set entry.
     */
    private def decimalKey(unscaled: Long, scale: Int): Long =
      var value = unscaled
      var digits = scale
      while digits > 0 && value % 10L == 0L do
        value /= 10L
        digits -= 1
      (value << 4) | digits.toLong

    private def binaryIds(inter: BinaryIntern, column: Column): Array[Int] =
      val binary = asBinary(column)
      val ids = new Array[Int](binary.length)
      var row = 0
      while row < binary.length do
        if binary.isValid(row) then ids(row) = inter.idOf(binary, row)
        row += 1
      ids

    private def findBinaryIds(inter: BinaryIntern, column: Column): Array[Int] =
      val binary = asBinary(column)
      val ids = new Array[Int](binary.length)
      var row = 0
      while row < binary.length do
        if binary.isValid(row) then ids(row) = inter.find(binary, row)
        row += 1
      ids

    private def uuidIds(inter: UuidIntern, column: Column): Array[Int] =
      val uuid = asUuid(column)
      val ids = new Array[Int](uuid.length)
      var row = 0
      while row < uuid.length do
        if uuid.isValid(row) then ids(row) = inter.idOf(uuid, row)
        row += 1
      ids

    private def findUuidIds(inter: UuidIntern, column: Column): Array[Int] =
      val uuid = asUuid(column)
      val ids = new Array[Int](uuid.length)
      var row = 0
      while row < uuid.length do
        if uuid.isValid(row) then ids(row) = inter.find(uuid, row)
        row += 1
      ids

    private def requireIntern[A](found: Option[A]): A =
      found.getOrElse(throw new IllegalStateException("distinct intern is missing"))

    private def keyNumber(
        column: Column,
        ids: Array[Int],
        row: Int,
        byCode: Boolean,
        byRow: Boolean,
    ): Long =
      if byCode then ids(asUtf8(column).codes(row)).toLong
      else if byRow then ids(row).toLong
      else longOfColumn(column, row)

    private def sizeAt(slot: Int): Long =
      if textual || binaryValue || uuidValue then texts(slot).count else longs(slot).count

    private def slotOf(left: Long, leftAbsent: Boolean, right: Long, rightAbsent: Boolean): Int =
      if (size + 1) * 10 > cap * 7 then grow()
      locate(left, leftAbsent, right, rightAbsent, create = true)

    private def locateNumeric(left: Long, absent: Boolean, create: Boolean): Int =
      var index = (if absent then 0x51ed270b else ColumnHash.mixLong(left)) & (cap - 1)
      while used(index) && (leftNulls(index) != absent || (!absent && leftNum(index) != left)) do
        index = (index + 1) & (cap - 1)
      if used(index) then index
      else if !create then -1
      else
        used(index) = true
        leftNum(index) = left
        leftNulls(index) = absent
        rightNulls(index) = false
        longs(index) = new LongSet(8)
        size += 1
        index

    private def locate(
        left: Long,
        leftAbsent: Boolean,
        right: Long,
        rightAbsent: Boolean,
        create: Boolean,
    ): Int =
      var index = mixKey(left, leftAbsent, right, rightAbsent) & (cap - 1)
      var steps = 0
      while steps < cap && used(index) &&
        !same(index, left, leftAbsent, right, rightAbsent)
      do
        index = (index + 1) & (cap - 1)
        steps += 1
      if steps >= cap then
        if create then throw new IllegalStateException("distinct table is full")
        else -1
      else if used(index) then index
      else if !create then -1
      else
        used(index) = true
        leftNum(index) = left
        rightNum(index) = right
        leftNulls(index) = leftAbsent
        rightNulls(index) = rightAbsent
        if textual || binaryValue || uuidValue then texts(index) = new IntSet(16)
        else longs(index) = new LongSet(8)
        size += 1
        index

    private def same(
        index: Int,
        left: Long,
        leftAbsent: Boolean,
        right: Long,
        rightAbsent: Boolean,
    ): Boolean =
      leftNulls(index) == leftAbsent &&
        rightNulls(index) == rightAbsent &&
        (leftAbsent || leftNum(index) == left) &&
        (!two || rightAbsent || rightNum(index) == right)

    private def grow(): Unit =
      lastSlot = -1
      lastGenSlot = -1
      val oldCap = cap
      val oldUsed = used
      val oldLeftNulls = leftNulls
      val oldRightNulls = rightNulls
      val oldLeftNum = leftNum
      val oldRightNum = rightNum
      val oldLongs = longs
      val oldTexts = texts
      cap *= 2
      size = 0
      used = new Array[Boolean](cap)
      leftNulls = new Array[Boolean](cap)
      rightNulls = new Array[Boolean](cap)
      leftNum = new Array[Long](cap)
      rightNum = new Array[Long](cap)
      longs = new Array[LongSet](cap)
      texts = if numericOne then new Array[IntSet](0) else new Array[IntSet](cap)
      var row = 0
      while row < oldCap do
        if oldUsed(row) then
          if numericOne then
            val slot = locateNumeric(oldLeftNum(row), oldLeftNulls(row), create = true)
            longs(slot) = oldLongs(row)
          else
            val slot = locate(
              oldLeftNum(row),
              oldLeftNulls(row),
              oldRightNum(row),
              oldRightNulls(row),
              create = true,
            )
            if textual || binaryValue || uuidValue then texts(slot) = oldTexts(row)
            else longs(slot) = oldLongs(row)
        row += 1

    private def mixKey(
        left: Long,
        leftAbsent: Boolean,
        right: Long,
        rightAbsent: Boolean,
    ): Int =
      val leftHash = if leftAbsent then 0x51ed270b else ColumnHash.mixLong(left)
      val rightHash =
        if !two then 0
        else if rightAbsent then 0x51ed270b
        else ColumnHash.mixLong(right)
      leftHash ^ Integer.rotateLeft(rightHash, 13)

  private def asUtf8(column: Column): DictUtf8Column = column match
    case found: DictUtf8Column => found
    case other =>
      throw new IllegalStateException(s"${other.logicalType} is not Utf8")

  private def asBinary(column: Column): BinaryColumn = column match
    case found: BinaryColumn => found
    case other =>
      throw new IllegalStateException(s"${other.logicalType} is not Binary")

  private def asUuid(column: Column): UuidColumn = column match
    case found: UuidColumn => found
    case other =>
      throw new IllegalStateException(s"${other.logicalType} is not Uuid")

  private def longOfColumn(column: Column, row: Int): Long = column match
    case found: Int32Column => found.values(row).toLong
    case found: Int64Column => found.values(row)
    case found: Float64Column => canonicalDouble(found.values(row))
    case found: Float32Column => canonicalFloat(found.values(row))
    case found: DateColumn => found.values(row).toLong
    case found: TimestampColumn => found.values(row)
    case found: TimeColumn => found.values(row)
    case other =>
      throw new IllegalStateException(s"${other.logicalType} is not a numeric key")
