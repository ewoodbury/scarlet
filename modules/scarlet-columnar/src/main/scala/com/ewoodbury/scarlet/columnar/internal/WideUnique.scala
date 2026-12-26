package com.ewoodbury.scarlet.columnar.internal

/**
 * First-seen distinct rows of wide batches. Nulls in a column compare equal. A later duplicate is
 * dropped. Output order is the first time each tuple appeared. Distinct INTERSECT keeps first-seen
 * left rows that appear on the right. Distinct EXCEPT keeps first-seen left rows that do not.
 * `all` keeps or subtracts copies by multiplicity, in left order.
 *
 * Each batch is resolved once into typed [[CellAccess]] values, so the hash-table loops read
 * validity words and value arrays directly instead of re-matching column types per cell.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.Equals",
    "org.wartremover.warts.SeqApply",
  ),
)
private[scarlet] object WideUnique:

  def apply(batches: Seq[ColumnBatch]): ColumnBatch =
    require(batches.nonEmpty, "distinct needs a batch")
    val indexed = batches.toIndexedSeq
    val kept = firstSeen(indexed)
    val total = indexed.foldLeft(0)((sum, batch) => sum + batch.length)
    if kept.length == total && indexed.size == 1 then atBatch(indexed, 0)
    else WideOrder.gather(indexed, kept)

  def intersect(left: Seq[ColumnBatch], right: Seq[ColumnBatch], all: Boolean): ColumnBatch =
    keep(left, right, present = true, all)

  def except(left: Seq[ColumnBatch], right: Seq[ColumnBatch], all: Boolean): ColumnBatch =
    keep(left, right, present = false, all)

  private def keep(
      left: Seq[ColumnBatch],
      right: Seq[ColumnBatch],
      present: Boolean,
      all: Boolean,
  ): ColumnBatch =
    require(left.nonEmpty, "set op needs a left batch")
    require(right.nonEmpty, "set op needs a right batch")
    val lefts = left.toIndexedSeq
    val rights = right.toIndexedSeq
    val kept =
      if all then bagMatching(lefts, rights, present)
      else firstSeenMatching(lefts, rights, present)
    val total = lefts.foldLeft(0)((sum, batch) => sum + batch.length)
    if kept.length == total && lefts.size == 1 then atBatch(lefts, 0)
    else WideOrder.gather(lefts, kept)

  private def firstSeenMatching(
      lefts: IndexedSeq[ColumnBatch],
      rights: IndexedSeq[ColumnBatch],
      present: Boolean,
  ): Array[Int] =
    val total = lefts.foldLeft(0)((sum, batch) => sum + batch.length)
    if total == 0 then Array.emptyIntArray
    else
      val member = members(rights)
      val resolved = resolve(lefts)
      val starts = prefix(lefts)
      val cap = ColumnHash.tableSize(total)
      val table = Array.fill(cap)(-1)
      val kept = new Array[Int](total)
      var count = 0
      var global = 0
      var batch = 0
      while batch < lefts.size do
        val rows = resolved(batch).length
        var row = 0
        while row < rows do
          val hash = hashRow(resolved(batch), row)
          var slot = ColumnHash.mix(hash) & (cap - 1)
          var placed = false
          var novel = false
          while !placed do
            val existing = table(slot)
            if existing < 0 then
              table(slot) = global
              novel = true
              placed = true
            else if sameRow(resolved, starts, existing, batch, row) then placed = true
            else slot = (slot + 1) & (cap - 1)
          if novel && member.contains(resolved, batch, row) == present then
            kept(count) = global
            count += 1
          global += 1
          row += 1
        batch += 1
      java.util.Arrays.copyOf(kept, count)

  private def bagMatching(
      lefts: IndexedSeq[ColumnBatch],
      rights: IndexedSeq[ColumnBatch],
      present: Boolean,
  ): Array[Int] =
    val total = lefts.foldLeft(0)((sum, batch) => sum + batch.length)
    if total == 0 then Array.emptyIntArray
    else
      val bag = bags(rights)
      val resolved = resolve(lefts)
      val kept = new Array[Int](total)
      var count = 0
      var global = 0
      var batch = 0
      while batch < lefts.size do
        val rows = resolved(batch).length
        var row = 0
        while row < rows do
          if bag.take(resolved, batch, row) == present then
            kept(count) = global
            count += 1
          global += 1
          row += 1
        batch += 1
      java.util.Arrays.copyOf(kept, count)

  private def bags(batches: IndexedSeq[ColumnBatch]): Bags =
    val total = batches.foldLeft(0)((sum, batch) => sum + batch.length)
    if total == 0 then Bags.empty
    else
      val resolved = resolve(batches)
      val starts = prefix(batches)
      val cap = ColumnHash.tableSize(total)
      val table = Array.fill(cap)(-1)
      val counts = new Array[Int](total)
      var global = 0
      var batch = 0
      while batch < batches.size do
        val rows = resolved(batch).length
        var row = 0
        while row < rows do
          val hash = hashRow(resolved(batch), row)
          var slot = ColumnHash.mix(hash) & (cap - 1)
          var placed = false
          while !placed do
            val existing = table(slot)
            if existing < 0 then
              table(slot) = global
              counts(global) = 1
              placed = true
            else if sameRow(resolved, starts, existing, batch, row) then
              counts(existing) += 1
              placed = true
            else slot = (slot + 1) & (cap - 1)
          global += 1
          row += 1
        batch += 1
      Bags(resolved, starts, table, counts, cap)

  private final class Bags(
      resolved: Array[ResolvedBatch],
      starts: Array[Int],
      table: Array[Int],
      counts: Array[Int],
      cap: Int,
  ):
    def take(leftResolved: Array[ResolvedBatch], batch: Int, row: Int): Boolean =
      if table.isEmpty then false
      else
        val hash = hashRow(leftResolved(batch), row)
        var slot = ColumnHash.mix(hash) & (cap - 1)
        var found = false
        var done = false
        while !done do
          val existing = table(slot)
          if existing < 0 then done = true
          else if sameAcross(resolved, starts, existing, leftResolved, batch, row) then
            if counts(existing) > 0 then
              counts(existing) -= 1
              found = true
            done = true
          else slot = (slot + 1) & (cap - 1)
        found

  private object Bags:
    val empty: Bags =
      Bags(Array.empty, Array.emptyIntArray, Array.emptyIntArray, Array.emptyIntArray, 1)

  private def members(batches: IndexedSeq[ColumnBatch]): Members =
    val total = batches.foldLeft(0)((sum, batch) => sum + batch.length)
    if total == 0 then Members.empty
    else
      val resolved = resolve(batches)
      val starts = prefix(batches)
      val cap = ColumnHash.tableSize(total)
      val table = Array.fill(cap)(-1)
      var global = 0
      var batch = 0
      while batch < batches.size do
        val rows = resolved(batch).length
        var row = 0
        while row < rows do
          val hash = hashRow(resolved(batch), row)
          var slot = ColumnHash.mix(hash) & (cap - 1)
          var placed = false
          while !placed do
            val existing = table(slot)
            if existing < 0 then
              table(slot) = global
              placed = true
            else if sameRow(resolved, starts, existing, batch, row) then placed = true
            else slot = (slot + 1) & (cap - 1)
          global += 1
          row += 1
        batch += 1
      Members(resolved, starts, table, cap)

  private final class Members(
      resolved: Array[ResolvedBatch],
      starts: Array[Int],
      table: Array[Int],
      cap: Int,
  ):
    def contains(leftResolved: Array[ResolvedBatch], batch: Int, row: Int): Boolean =
      if table.isEmpty then false
      else
        val hash = hashRow(leftResolved(batch), row)
        var slot = ColumnHash.mix(hash) & (cap - 1)
        var found = false
        var done = false
        while !done do
          val existing = table(slot)
          if existing < 0 then done = true
          else if sameAcross(resolved, starts, existing, leftResolved, batch, row) then
            found = true
            done = true
          else slot = (slot + 1) & (cap - 1)
        found

  private object Members:
    val empty: Members = Members(Array.empty, Array.emptyIntArray, Array.emptyIntArray, 1)

  private def sameAcross(
      resolved: Array[ResolvedBatch],
      starts: Array[Int],
      global: Int,
      leftResolved: Array[ResolvedBatch],
      leftBatch: Int,
      leftRow: Int,
  ): Boolean =
    val (rightBatch, rightRow) = locate(starts, global)
    sameCells(resolved(rightBatch), rightRow, leftResolved(leftBatch), leftRow)

  private def firstSeen(batches: IndexedSeq[ColumnBatch]): Array[Int] =
    val total = batches.foldLeft(0)((sum, batch) => sum + batch.length)
    if total == 0 then Array.emptyIntArray
    else
      val resolved = resolve(batches)
      val starts = prefix(batches)
      val cap = ColumnHash.tableSize(total)
      val table = Array.fill(cap)(-1)
      val kept = new Array[Int](total)
      var count = 0
      var global = 0
      var batch = 0
      while batch < batches.size do
        val rows = resolved(batch).length
        var row = 0
        while row < rows do
          val hash = hashRow(resolved(batch), row)
          var slot = ColumnHash.mix(hash) & (cap - 1)
          var placed = false
          while !placed do
            val existing = table(slot)
            if existing < 0 then
              table(slot) = global
              kept(count) = global
              count += 1
              placed = true
            else if sameRow(resolved, starts, existing, batch, row) then placed = true
            else slot = (slot + 1) & (cap - 1)
          global += 1
          row += 1
        batch += 1
      java.util.Arrays.copyOf(kept, count)

  private def prefix(batches: IndexedSeq[ColumnBatch]): Array[Int] =
    val starts = new Array[Int](batches.size)
    var at = 0
    var batch = 0
    while batch < batches.size do
      starts(batch) = at
      at += atBatch(batches, batch).length
      batch += 1
    starts

  /** The last batch whose start is `<= global`; empty batches share a start with the next. */
  private def locate(starts: Array[Int], global: Int): (Int, Int) =
    var low = 0
    var high = starts.length
    while low < high do
      val mid = (low + high) >>> 1
      if starts(mid) <= global then low = mid + 1
      else high = mid
    val found = low - 1
    (found, global - starts(found))

  private def sameRow(
      resolved: Array[ResolvedBatch],
      starts: Array[Int],
      global: Int,
      rightBatch: Int,
      rightRow: Int,
  ): Boolean =
    val (leftBatch, leftRow) = locate(starts, global)
    sameCells(resolved(leftBatch), leftRow, resolved(rightBatch), rightRow)

  private def sameCells(
      left: ResolvedBatch,
      leftRow: Int,
      right: ResolvedBatch,
      rightRow: Int,
  ): Boolean =
    var ordinal = 0
    var same = left.access.length == right.access.length
    while same && ordinal < left.access.length do
      same = left.access(ordinal).sameCell(right.access(ordinal), leftRow, rightRow)
      ordinal += 1
    same

  private def hashRow(resolved: ResolvedBatch, row: Int): Int =
    var hash = 1
    var ordinal = 0
    while ordinal < resolved.access.length do
      hash = 31 * hash + resolved.access(ordinal).hash(row)
      ordinal += 1
    hash

  private def resolve(batches: IndexedSeq[ColumnBatch]): Array[ResolvedBatch] =
    val resolved = new Array[ResolvedBatch](batches.size)
    var batch = 0
    while batch < batches.size do
      val found = atBatch(batches, batch)
      val access = new Array[CellAccess](found.columns.length)
      var ordinal = 0
      while ordinal < found.columns.length do
        access(ordinal) = CellAccess.of(ColumnKernel.columnAt(found, ordinal))
        ordinal += 1
      resolved(batch) = ResolvedBatch(found.length, access)
      batch += 1
    resolved

  private final case class ResolvedBatch(length: Int, access: Array[CellAccess])

  /** One resolved column: validity words plus the typed value array. */
  private sealed trait CellAccess:
    def isValid(row: Int): Boolean

    /** Hash of a present cell; a null cell hashes as 0. */
    def hash(row: Int): Int

    /** Cell equality, null equal to null, for two resolved columns of the same width. */
    def sameCell(other: CellAccess, row: Int, otherRow: Int): Boolean

  private object CellAccess:

    def of(column: Column): CellAccess = column match
      case ints: Int32Column => IntAccess(ints.validity.words, ints.values)
      case dates: DateColumn => IntAccess(dates.validity.words, dates.values)
      case longs: Int64Column => LongAccess(longs.validity.words, longs.values)
      case stamps: TimestampColumn => LongAccess(stamps.validity.words, stamps.values)
      case times: TimeColumn => LongAccess(times.validity.words, times.values)
      case doubles: Float64Column => Float64Access(doubles.validity.words, doubles.values)
      case floats: Float32Column => Float32Access(floats.validity.words, floats.values)
      case bools: BoolColumn => BoolAccess(bools.validity.words, bools.values)
      case text: DictUtf8Column => Utf8Access(text.validity.words, text.dictionary, text.codes)
      case decimals: DecimalColumn =>
        DecimalAccess(decimals.validity.words, decimals.values, decimals.scale)
      case binary: BinaryColumn =>
        BinaryAccess(binary.validity.words, binary.bytes, binary.offsets)
      case uuid: UuidColumn => UuidAccess(uuid.validity.words, uuid.msbs, uuid.lssbs)

    private final case class IntAccess(words: Array[Long], values: Array[Int]) extends CellAccess:
      def isValid(row: Int): Boolean = Validity.isSet(words, row)
      def hash(row: Int): Int = if isValid(row) then values(row) else 0
      def sameCell(other: CellAccess, row: Int, otherRow: Int): Boolean = other match
        case IntAccess(_, otherValues) =>
          if isValid(row) != other.isValid(otherRow) then false
          else if !isValid(row) then true
          else values(row) == otherValues(otherRow)
        case _ => false

    private final case class LongAccess(words: Array[Long], values: Array[Long])
        extends CellAccess:
      def isValid(row: Int): Boolean = Validity.isSet(words, row)
      def hash(row: Int): Int = if isValid(row) then java.lang.Long.hashCode(values(row)) else 0
      def sameCell(other: CellAccess, row: Int, otherRow: Int): Boolean = other match
        case LongAccess(_, otherValues) =>
          if isValid(row) != other.isValid(otherRow) then false
          else if !isValid(row) then true
          else values(row) == otherValues(otherRow)
        case _ => false

    private final case class Float64Access(words: Array[Long], values: Array[Double])
        extends CellAccess:
      def isValid(row: Int): Boolean = Validity.isSet(words, row)
      def hash(row: Int): Int =
        if isValid(row) then
          java.lang.Long.hashCode(java.lang.Double.doubleToLongBits(values(row)))
        else 0
      def sameCell(other: CellAccess, row: Int, otherRow: Int): Boolean = other match
        case Float64Access(_, otherValues) =>
          if isValid(row) != other.isValid(otherRow) then false
          else if !isValid(row) then true
          else
            java.lang.Double.doubleToLongBits(values(row)) ==
              java.lang.Double.doubleToLongBits(otherValues(otherRow))
        case _ => false

    private final case class Float32Access(words: Array[Long], values: Array[Float])
        extends CellAccess:
      def isValid(row: Int): Boolean = Validity.isSet(words, row)
      def hash(row: Int): Int =
        if isValid(row) then java.lang.Float.floatToIntBits(values(row)) else 0
      def sameCell(other: CellAccess, row: Int, otherRow: Int): Boolean = other match
        case Float32Access(_, otherValues) =>
          if isValid(row) != other.isValid(otherRow) then false
          else if !isValid(row) then true
          else
            java.lang.Float.floatToIntBits(values(row)) ==
              java.lang.Float.floatToIntBits(otherValues(otherRow))
        case _ => false

    private final case class BoolAccess(words: Array[Long], values: Array[Byte])
        extends CellAccess:
      def isValid(row: Int): Boolean = Validity.isSet(words, row)
      def hash(row: Int): Int = if isValid(row) then values(row).toInt else 0
      def sameCell(other: CellAccess, row: Int, otherRow: Int): Boolean = other match
        case BoolAccess(_, otherValues) =>
          if isValid(row) != other.isValid(otherRow) then false
          else if !isValid(row) then true
          else values(row) == otherValues(otherRow)
        case _ => false

    private final case class Utf8Access(
        words: Array[Long],
        dictionary: Array[String],
        codes: Array[Int],
    ) extends CellAccess:
      def isValid(row: Int): Boolean = Validity.isSet(words, row)
      def hash(row: Int): Int = if isValid(row) then dictionary(codes(row)).hashCode else 0
      def sameCell(other: CellAccess, row: Int, otherRow: Int): Boolean = other match
        case Utf8Access(_, otherDictionary, otherCodes) =>
          if isValid(row) != other.isValid(otherRow) then false
          else if !isValid(row) then true
          else dictionary(codes(row)) == otherDictionary(otherCodes(otherRow))
        case _ => false

    private final case class DecimalAccess(words: Array[Long], values: Array[Long], scale: Int)
        extends CellAccess:
      def isValid(row: Int): Boolean = Validity.isSet(words, row)
      def hash(row: Int): Int =
        if isValid(row) then 31 * scale + java.lang.Long.hashCode(values(row)) else 0
      def sameCell(other: CellAccess, row: Int, otherRow: Int): Boolean = other match
        case DecimalAccess(_, otherValues, otherScale) =>
          if isValid(row) != other.isValid(otherRow) then false
          else if !isValid(row) then true
          else scale == otherScale && values(row) == otherValues(otherRow)
        case _ => false

    private final case class BinaryAccess(
        words: Array[Long],
        bytes: Array[Byte],
        offsets: Array[Int],
    ) extends CellAccess:
      def isValid(row: Int): Boolean = Validity.isSet(words, row)
      def hash(row: Int): Int =
        if isValid(row) then BinaryKey.hashBinary(bytes, offsets(row), offsets(row + 1)) else 0
      def sameCell(other: CellAccess, row: Int, otherRow: Int): Boolean = other match
        case BinaryAccess(_, otherBytes, otherOffsets) =>
          if isValid(row) != other.isValid(otherRow) then false
          else if !isValid(row) then true
          else
            java.util.Arrays.equals(
              bytes,
              offsets(row),
              offsets(row + 1),
              otherBytes,
              otherOffsets(otherRow),
              otherOffsets(otherRow + 1),
            )
        case _ => false

    private final case class UuidAccess(
        words: Array[Long],
        msbs: Array[Long],
        lssbs: Array[Long],
    ) extends CellAccess:
      def isValid(row: Int): Boolean = Validity.isSet(words, row)
      def hash(row: Int): Int =
        if isValid(row) then BinaryKey.hashUuid(msbs(row), lssbs(row)) else 0
      def sameCell(other: CellAccess, row: Int, otherRow: Int): Boolean = other match
        case UuidAccess(_, otherMsbs, otherLssbs) =>
          if isValid(row) != other.isValid(otherRow) then false
          else if !isValid(row) then true
          else msbs(row) == otherMsbs(otherRow) && lssbs(row) == otherLssbs(otherRow)
        case _ => false

  private def atBatch(batches: IndexedSeq[ColumnBatch], index: Int): ColumnBatch =
    if index < 0 || index >= batches.size then
      throw new IllegalArgumentException(s"batch $index outside ${batches.size}")
    batches(index)
