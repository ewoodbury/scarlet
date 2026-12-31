package com.ewoodbury.scarlet.columnar.internal

import scala.annotation.tailrec

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.core.internal.Check.require

/**
 * Scan, filter, and project of a wide row.
 *
 * Filter uses the existing per-column kernels. A null in the predicate column is dropped and the
 * predicate is not called, except the absence compare, which keeps that null. A null in another
 * column stays null. Project drops or reorders columns and does not compute. A Float32 literal
 * compare uses the same cell predicate as
 * [[com.ewoodbury.scarlet.core.internal.ColumnCompare.keep]]. String equality compares dictionary
 * codes. String order and `LIKE` read the dictionary string. A binary literal compare is equality
 * by content, and a uuid literal compare is equality of the two longs; both also accept a list of
 * their own kind.
 */
private[scarlet] object WideBatch:

  /**
   * The batch shares the table's value arrays: neither side writes them. The first encode of a
   * table is kept on it, so a later query over the same partition reads the same batch. The kept
   * batch adds a validity bitmap per column, a byte per bool row, and a code per string row plus
   * its dictionary. It lives as long as the table and, like the table, is outside the spill
   * budget.
   */
  def encode(table: WideColumns): ColumnBatch = table.encoded match
    case batch: ColumnBatch => batch
    case _ =>
      if table.read.exists(_.isEmpty) then encodeRead(table)
      else encodeAll(table)

  /** A scan's table. The columns it did not read share one array of zeros for each kind. */
  private def encodeRead(table: WideColumns): ColumnBatch =
    val zeros = AbsentColumns.atLeast(table.length)
    val columns = table.read.lazyZip(table.fields).map { (found, field) =>
      found.fold(zeros.ofKind(field.kind, table.length))(encodeColumn)
    }
    val batch = new ColumnBatch(columns.map(_.logicalType), columns, table.length)
    table.encoded = batch
    batch

  private def encodeAll(table: WideColumns): ColumnBatch =
    val source = table.columns.toArray
    val absent = absentFlags(source)
    val shared = new AbsentArrays(table.length)
    val columns = source.indices.map { index =>
      if absent(index) then encodeAbsent(source(index), shared)
      else encodeColumn(source(index))
    }
    val batch = new ColumnBatch(columns.map(_.logicalType), columns, table.length)
    table.encoded = batch
    batch

  /**
   * Columns that share one all-clear presence array encode straight to an all-null column. A
   * projected scan pads unprojected schema columns with one shared all-null presence array, so
   * this avoids packing the same empty bitmap and scanning the same rows once per column.
   */
  private def absentFlags(columns: Array[WideColumn]): Array[Boolean] =
    val flags = new Array[Boolean](columns.length)
    @tailrec def mark(present: Array[Boolean], index: Int): Unit =
      if index < columns.length then
        if presentOf(columns(index)) eq present then flags(index) = true
        mark(present, index + 1)
    @tailrec def scan(index: Int): Unit =
      if index < columns.length then
        val present = presentOf(columns(index))
        val first = !sharesWith(columns, present, 0, index)
        val shared = sharesWith(columns, present, index + 1, columns.length)
        if first && shared && !anyPresent(present, 0, columns(index).length) then mark(present, 0)
        scan(index + 1)
    scan(0)
    flags

  @tailrec private def sharesWith(
      columns: Array[WideColumn],
      present: Array[Boolean],
      from: Int,
      until: Int,
  ): Boolean =
    if from >= until then false
    else if presentOf(columns(from)) eq present then true
    else sharesWith(columns, present, from + 1, until)

  @tailrec private def anyPresent(present: Array[Boolean], row: Int, length: Int): Boolean =
    if row >= length then false
    else if present(row) then true
    else anyPresent(present, row + 1, length)

  private def presentOf(column: WideColumn): Array[Boolean] = column match
    case c: WideInt32 => c.present
    case c: WideInt64 => c.present
    case c: WideFloat64 => c.present
    case c: WideFloat32 => c.present
    case c: WideBool => c.present
    case c: WideUtf8 => c.present
    case c: WideDate => c.present
    case c: WideTimestamp => c.present
    case c: WideTime => c.present
    case c: WideBinary => c.present
    case c: WideUuid => c.present
    case c: WideNested => c.present
    case c: WideInt128 => c.present

  private final class AbsentArrays(length: Int):
    lazy val codes: Array[Int] = new Array[Int](length)
    lazy val boolBytes: Array[Byte] = new Array[Byte](length)
    lazy val offsets: Array[Int] = new Array[Int](length + 1)
    lazy val validity: Validity = Validity.fromWords(Validity.allocate(length), length)

  private def encodeAbsent(column: WideColumn, shared: AbsentArrays): Column =
    val validity = shared.validity
    column match
      case c: WideInt32 => Int32Column.of(c.values, validity, c.length)
      case c: WideInt64 =>
        c.field.kind match
          case ColumnKind.Decimal(precision, scale) =>
            DecimalColumn.trusted(precision, scale, c.values, validity, c.length)
          case _ => Int64Column.of(c.values, validity, c.length)
      case c: WideFloat64 => Float64Column.of(c.values, validity, c.length)
      case c: WideFloat32 => Float32Column.of(c.values, validity, c.length)
      case c: WideBool => BoolColumn.of(shared.boolBytes, validity, c.length)
      case c: WideUtf8 =>
        DictUtf8Column.of(Array.empty[String], shared.codes, validity, c.length)
      case c: WideDate => DateColumn.of(c.values, validity, c.length)
      case c: WideTimestamp => TimestampColumn.of(c.values, validity, c.length)
      case c: WideTime => TimeColumn.of(c.values, validity, c.length)
      case c: WideBinary =>
        BinaryColumn.of(shared.offsets, Array.emptyByteArray, validity, c.length)
      case c: WideUuid => UuidColumn.of(c.msbs, c.lssbs, validity, c.length)
      case c: WideNested => nestedColumn(c, validity)
      case c: WideInt128 => int128Column(c, validity)

  def filter(batch: ColumnBatch, ordinal: Int, compare: ColumnCompare): ColumnBatch =
    val kind = kindOf(batch, ordinal)
    require(
      compare.allows(kind),
      s"$compare does not apply to $kind column $ordinal",
    )
    if compare.keepsAbsent(kind) then AbsentFilter.keep(batch, ordinal)
    else predicate(batch, ordinal, kind, compare)

  private def predicate(
      batch: ColumnBatch,
      ordinal: Int,
      kind: ColumnKind,
      compare: ColumnCompare,
  ): ColumnBatch =
    def fused: ColumnBatch =
      val fields = batch.schema.map(logical => ColumnField("c", kindOfType(logical))).toVector
      NarrowPipeline.run(fields, batch, Vector(NarrowPipeline.Step.Filter(ordinal, compare)))._2
    (kind, compare.literal) match
      case (ColumnKind.Decimal(_, _), _: ColumnLiteral.WideDecimal) =>
        Decimal128Expr.filter(batch, ordinal, compare)
      case (_, _: ColumnLiteral.Decimal | _: ColumnLiteral.Decimals)
          if Decimal128Expr.long(kind) =>
        Decimal128Expr.filter(batch, ordinal, compare)
      case (ColumnKind.Int32, _: ColumnLiteral.Int32) |
          (ColumnKind.Int64, _: ColumnLiteral.Int64) |
          (ColumnKind.Float64, _: ColumnLiteral.Float64) |
          (ColumnKind.Bool, _: ColumnLiteral.Bool) =>
        fused
      case (ColumnKind.Utf8, _: ColumnLiteral.Utf8)
          if compare.op == CompareOp.Eq || compare.op == CompareOp.Ne =>
        fused
      case (ColumnKind.Utf8, _: ColumnLiteral.Utf8s) => fused
      case (ColumnKind.Utf8, ColumnLiteral.Utf8(constant)) =>
        ColumnKernel.filterUtf8(batch, ordinal, textPredicate(compare.op, constant))
      case (ColumnKind.Float32, _: ColumnLiteral.Float32) |
          (ColumnKind.Float32, _: ColumnLiteral.Float32s) =>
        fused
      case (ColumnKind.Date, _: ColumnLiteral.Date) | (ColumnKind.Date, _: ColumnLiteral.Dates) =>
        fused
      case (ColumnKind.Timestamp, _: ColumnLiteral.Timestamp) |
          (ColumnKind.Timestamp, _: ColumnLiteral.Timestamps) =>
        fused
      case (ColumnKind.Time, _: ColumnLiteral.Time) | (ColumnKind.Time, _: ColumnLiteral.Times) =>
        fused
      case (ColumnKind.Decimal(_, _), _: ColumnLiteral.Decimal) |
          (ColumnKind.Decimal(_, _), _: ColumnLiteral.Decimals) =>
        fused
      case (ColumnKind.Binary, _: ColumnLiteral.Binary) |
          (ColumnKind.Binary, _: ColumnLiteral.Binaries) =>
        fused
      case (ColumnKind.Uuid, _: ColumnLiteral.Uuid) | (ColumnKind.Uuid, _: ColumnLiteral.Uuids) =>
        fused
      case _ if WideMembers.accepts(compare.literal) =>
        WideMembers.filter(batch, ordinal, compare.literal)
      case _ =>
        throw new IllegalArgumentException(s"no columnar compare for $kind column $ordinal")

  /** Selects columns in `ordinals` order. Names stay with the caller. */
  def project(batch: ColumnBatch, ordinals: Vector[Int]): ColumnBatch =
    require(ordinals.nonEmpty, "project needs a column")
    require(ordinals.distinct.size == ordinals.size, "project ordinals must be unique")
    val columns = ordinals.map(columnAt(batch, _))
    new ColumnBatch(columns.map(_.logicalType), columns, batch.length)

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Var",
      "org.wartremover.warts.SeqApply",
      "org.wartremover.warts.MutableDataStructures",
    ),
  )
  def decode(batch: ColumnBatch, fields: Vector[ColumnField]): Vector[Row] =
    require(
      batch.columns.length == fields.size,
      s"batch width ${batch.columns.length} does not match ${fields.size} fields",
    )
    batch.schema.lazyZip(fields).zipWithIndex.foreach { case ((logicalType, field), ordinal) =>
      require(
        sameType(logicalType, field.kind),
        s"column $ordinal is $logicalType, field ${field.name} is ${field.kind}",
      )
    }
    val length = batch.length
    if length == 0 then Vector.empty
    else
      val width = fields.size
      val readersBuilder = Vector.newBuilder[CellReader]
      readersBuilder.sizeHint(width)
      var col = 0
      while col < width do
        readersBuilder += readerOf(batch.columns(col), fields(col).kind, col, length)
        col += 1
      val readers = readersBuilder.result()
      val out = Vector.newBuilder[Row]
      out.sizeHint(length)
      var row = 0
      while row < length do
        val at = row
        out += Row(fields, readers.map(_.read(at)))
        row += 1
      out.result()

  private val TrueCell: Cell = Cell.Bool(true)
  private val FalseCell: Cell = Cell.Bool(false)

  private abstract class CellReader:
    def read(row: Int): Cell

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def readerOf(
      column: Column,
      kind: ColumnKind,
      ordinal: Int,
      length: Int,
  ): CellReader =
    val words = column.validity.words
    val dense = Validity.countSet(words, length) == length
    (column, kind) match
      case (c: Int32Column, ColumnKind.Int32) =>
        val values = c.values
        if dense then
          new CellReader:
            def read(row: Int): Cell = Cell.Int32(values(row))
        else
          new CellReader:
            def read(row: Int): Cell =
              if Validity.isSet(words, row) then Cell.Int32(values(row)) else Cell.Null
      case (c: Int64Column, ColumnKind.Int64) =>
        val values = c.values
        if dense then
          new CellReader:
            def read(row: Int): Cell = Cell.Int64(values(row))
        else
          new CellReader:
            def read(row: Int): Cell =
              if Validity.isSet(words, row) then Cell.Int64(values(row)) else Cell.Null
      case (c: Float64Column, ColumnKind.Float64) =>
        val values = c.values
        if dense then
          new CellReader:
            def read(row: Int): Cell = Cell.Float64(values(row))
        else
          new CellReader:
            def read(row: Int): Cell =
              if Validity.isSet(words, row) then Cell.Float64(values(row)) else Cell.Null
      case (c: Float32Column, ColumnKind.Float32) =>
        val values = c.values
        if dense then
          new CellReader:
            def read(row: Int): Cell = Cell.Float32(values(row))
        else
          new CellReader:
            def read(row: Int): Cell =
              if Validity.isSet(words, row) then Cell.Float32(values(row)) else Cell.Null
      case (c: BoolColumn, ColumnKind.Bool) =>
        val values = c.values
        if dense then
          new CellReader:
            def read(row: Int): Cell = if boolBit(values(row)) then TrueCell else FalseCell
        else
          new CellReader:
            def read(row: Int): Cell =
              if Validity.isSet(words, row) then
                if boolBit(values(row)) then TrueCell else FalseCell
              else Cell.Null
      case (c: DictUtf8Column, ColumnKind.Utf8) =>
        val texts = c.texts
        val codes = c.codes
        if texts.length <= length && texts.length <= 65536 then
          val cached = new Array[Cell](texts.length)
          if dense then
            new CellReader:
              def read(row: Int): Cell =
                val code = codes(row)
                val existing = cached(code)
                if existing ne null then existing
                else
                  val created = Cell.Utf8(texts(code))
                  cached(code) = created
                  created
          else
            new CellReader:
              def read(row: Int): Cell =
                if Validity.isSet(words, row) then
                  val code = codes(row)
                  val existing = cached(code)
                  if existing ne null then existing
                  else
                    val created = Cell.Utf8(texts(code))
                    cached(code) = created
                    created
                else Cell.Null
        else if dense then
          new CellReader:
            def read(row: Int): Cell = Cell.Utf8(texts(codes(row)))
        else
          new CellReader:
            def read(row: Int): Cell =
              if Validity.isSet(words, row) then Cell.Utf8(texts(codes(row))) else Cell.Null
      case (c: DecimalColumn, ColumnKind.Decimal(precision, scale))
          if c.precision == precision && c.scale == scale =>
        if c.isWide then
          val highs = c.highs
          val lows = c.lows
          if dense then
            new CellReader:
              def read(row: Int): Cell = Decimal38.cell(precision, scale, highs(row), lows(row))
          else
            new CellReader:
              def read(row: Int): Cell =
                if Validity.isSet(words, row) then
                  Decimal38.cell(precision, scale, highs(row), lows(row))
                else Cell.Null
        else
          val values = c.values
          if dense then
            new CellReader:
              def read(row: Int): Cell = Cell.Decimal(precision, scale, values(row))
          else
            new CellReader:
              def read(row: Int): Cell =
                if Validity.isSet(words, row) then Cell.Decimal(precision, scale, values(row))
                else Cell.Null
      case (c: DateColumn, ColumnKind.Date) =>
        val values = c.values
        if dense then
          new CellReader:
            def read(row: Int): Cell = Cell.Date(values(row))
        else
          new CellReader:
            def read(row: Int): Cell =
              if Validity.isSet(words, row) then Cell.Date(values(row)) else Cell.Null
      case (c: TimestampColumn, ColumnKind.Timestamp) =>
        val values = c.values
        if dense then
          new CellReader:
            def read(row: Int): Cell = Cell.Timestamp(values(row))
        else
          new CellReader:
            def read(row: Int): Cell =
              if Validity.isSet(words, row) then Cell.Timestamp(values(row)) else Cell.Null
      case (c: TimeColumn, ColumnKind.Time) =>
        val values = c.values
        if dense then
          new CellReader:
            def read(row: Int): Cell = Cell.Time(values(row))
        else
          new CellReader:
            def read(row: Int): Cell =
              if Validity.isSet(words, row) then Cell.Time(values(row)) else Cell.Null
      case (c: BinaryColumn, ColumnKind.Binary) =>
        val offsets = c.offsets
        val bytes = c.bytes
        if dense then
          new CellReader:
            def read(row: Int): Cell =
              Cell.Binary(
                BinaryBytes.ofStored(
                  java.util.Arrays.copyOfRange(bytes, offsets(row), offsets(row + 1)),
                ),
              )
        else
          new CellReader:
            def read(row: Int): Cell =
              if Validity.isSet(words, row) then
                Cell.Binary(
                  BinaryBytes.ofStored(
                    java.util.Arrays.copyOfRange(bytes, offsets(row), offsets(row + 1)),
                  ),
                )
              else Cell.Null
      case (c: UuidColumn, ColumnKind.Uuid) =>
        val msbs = c.msbs
        val lssbs = c.lssbs
        if dense then
          new CellReader:
            def read(row: Int): Cell = Cell.Uuid(msbs(row), lssbs(row))
        else
          new CellReader:
            def read(row: Int): Cell =
              if Validity.isSet(words, row) then Cell.Uuid(msbs(row), lssbs(row)) else Cell.Null
      case (c: NestedColumn, declared: ColumnKind.Nested) if c.kind == declared =>
        new CellReader:
          def read(row: Int): Cell = cellOf(c, declared, ordinal, row)
      case _ =>
        throw new IllegalArgumentException(
          s"column $ordinal is ${column.logicalType}, field is $kind",
        )

  private def encodeColumn(column: WideColumn): Column = column match
    case int32: WideInt32 =>
      // A column the input marked fully present encodes the all-valid bitmap directly; packing
      // its presence flags row by row is the same bits with a closure call per row.
      val validity =
        if int32.fullyPresent then Validity.allValid(int32.length) else bits(int32)
      Int32Column.of(int32.values, validity, int32.length)
    case int64: WideInt64 =>
      int64.field.kind match
        case ColumnKind.Decimal(precision, scale) =>
          DecimalColumn.trusted(precision, scale, int64.values, bits(int64), int64.length)
        case _ =>
          Int64Column.of(int64.values, bits(int64), int64.length)
    case float64: WideFloat64 =>
      Float64Column.of(float64.values, bits(float64), float64.length)
    case float32: WideFloat32 =>
      Float32Column.of(float32.values, bits(float32), float32.length)
    case bool: WideBool =>
      BoolColumn.of(boolBytes(bool), bits(bool), bool.length)
    case utf8: WideUtf8 =>
      if hasAnyPresent(utf8.present, 0, utf8.length) then utf8Column(utf8)
      else emptyStrings(utf8.length)
    case date: WideDate =>
      DateColumn.of(date.values, bits(date), date.length)
    case timestamp: WideTimestamp =>
      TimestampColumn.of(timestamp.values, bits(timestamp), timestamp.length)
    case time: WideTime =>
      TimeColumn.of(time.values, bits(time), time.length)
    case binary: WideBinary =>
      binaryColumn(binary)
    case uuid: WideUuid =>
      UuidColumn.of(uuid.msbs, uuid.lssbs, bits(uuid), uuid.length)
    case wide: WideInt128 => int128Column(wide, bits(wide))
    case nested: WideNested => nestedColumn(nested, bits(nested))

  private def nestedColumn(column: WideNested, validity: Validity): Column =
    val children = column.children.map(encodeColumn)
    column.kind match
      case kind: ColumnKind.Struct =>
        NestedColumn.struct(kind, children, validity, column.length)
      case kind: (ColumnKind.List | ColumnKind.Map) =>
        NestedColumn.repeated(kind, column.offsets, children, validity, column.length)

  /** The stored arrays are shared, so they are copied before the column zeroes absent slots. */
  private def int128Column(column: WideInt128, validity: Validity): Column =
    column.field.kind match
      case ColumnKind.Decimal(precision, scale) =>
        Decimal128.column(
          precision,
          scale,
          column.highs.clone(),
          column.lows.clone(),
          validity,
          column.length,
        )
      case other => throw new IllegalArgumentException(s"$other has no 128-bit values")

  /**
   * A decoder's codes replace per-row hashing. A dictionary far longer than the batch would cost
   * more to index than the rows do to intern, so it takes the text path.
   */
  private def utf8Column(column: WideUtf8): DictUtf8Column =
    // What is made on the way is reserved. The caller reserves the column.
    val held = new Reservation(MemoryScope.current)
    val (length, whole) = (column.length, column.fullyPresent)
    try
      column.coded.filter(view => Utf8Codes.indexes(view.texts.length, length)) match
        case Some(view) =>
          held.add(view.hashes.unmade)
          DictCode
            .share(view, column.present, length, whole)
            .getOrElse(DictCode.recode(view, column.present, length, whole, held))
        case None => DictCode.encode(column.values, column.present, length, whole, held)
    finally held.close()

  // The encode walks the rows twice by index; while loops avoid iterator allocations.
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def binaryColumn(column: WideBinary): BinaryColumn =
    val length = column.length
    val offsets = new Array[Int](length + 1)
    var total = 0
    var row = 0
    while (row < length) {
      offsets(row) = total
      if (column.isPresent(row)) then total += column.values(row).length
      row += 1
    }
    offsets(length) = total
    val bytes = new Array[Byte](total)
    var write = 0
    row = 0
    while (row < length) {
      if (column.isPresent(row)) then
        val value = column.values(row)
        value.copyInto(bytes, write)
        write += value.length
      row += 1
    }
    BinaryColumn.of(offsets, bytes, bits(column), length)

  // Pack presence flags straight into validity words, without a per-row closure call.
  private def bits(column: WideColumn): Validity = column match
    case c: WideInt32 if c.fullyPresent => Validity.allValid(c.length)
    case c: WideInt64 if c.fullyPresent => Validity.allValid(c.length)
    case c: WideFloat64 if c.fullyPresent => Validity.allValid(c.length)
    case c: WideFloat32 if c.fullyPresent => Validity.allValid(c.length)
    case c: WideBool if c.fullyPresent => Validity.allValid(c.length)
    case c: WideUtf8 if c.fullyPresent => Validity.allValid(c.length)
    case c: WideDate if c.fullyPresent => Validity.allValid(c.length)
    case c: WideTimestamp if c.fullyPresent => Validity.allValid(c.length)
    case c: WideTime if c.fullyPresent => Validity.allValid(c.length)
    case c: WideBinary if c.fullyPresent => Validity.allValid(c.length)
    case c: WideUuid if c.fullyPresent => Validity.allValid(c.length)
    case c: WideInt128 if c.fullyPresent => Validity.allValid(c.length)
    case c: WideInt128 => pack(c.present, c.length)
    case c: WideInt32 => pack(c.present, c.length)
    case c: WideInt64 => pack(c.present, c.length)
    case c: WideFloat64 => pack(c.present, c.length)
    case c: WideFloat32 => pack(c.present, c.length)
    case c: WideBool => pack(c.present, c.length)
    case c: WideUtf8 => pack(c.present, c.length)
    case c: WideDate => pack(c.present, c.length)
    case c: WideTimestamp => pack(c.present, c.length)
    case c: WideTime => pack(c.present, c.length)
    case c: WideBinary => pack(c.present, c.length)
    case c: WideUuid => pack(c.present, c.length)
    case c: WideNested => pack(c.present, c.length)

  // Build one validity word per 64 rows from the column's presence flags.
  @tailrec private def hasAnyPresent(
      present: Array[Boolean],
      row: Int,
      length: Int,
  ): Boolean =
    if row >= length then false
    else if present(row) then true
    else hasAnyPresent(present, row + 1, length)

  private def emptyStrings(length: Int): DictUtf8Column =
    val validity = Validity.fromWords(Validity.allocate(length), length)
    DictUtf8Column.of(Array.empty[String], new Array[Int](length), validity, length)

  private def pack(present: Array[Boolean], length: Int): Validity =
    val words = Validity.allocate(length)
    @tailrec
    def loop(row: Int, bit: Int, word: Long): Unit =
      if row >= length then
        if bit != 0 then words(row >>> 6) = word
      else
        val next = if present(row) then word | (1L << bit) else word
        if bit == 63 then
          words(row >>> 6) = next
          loop(row + 1, 0, 0L)
        else loop(row + 1, bit + 1, next)
    loop(0, 0, 0L)
    Validity.fromWords(words, length)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def boolBytes(column: WideBool): Array[Byte] =
    val out = new Array[Byte](column.length)
    var row = 0
    while (row < column.length) {
      if (column.isPresent(row) && column.values(row)) then out(row) = 1.toByte
      row += 1
    }
    out

  private def columnAt(batch: ColumnBatch, ordinal: Int): Column =
    batch.columns
      .lift(ordinal)
      .getOrElse(
        throw new IllegalArgumentException(
          s"column $ordinal outside width ${batch.columns.length}",
        ),
      )

  private def kindOf(batch: ColumnBatch, ordinal: Int): ColumnKind =
    kindOfType(columnAt(batch, ordinal).logicalType)

  private[columnar] def kindOfType(logical: LogicalType): ColumnKind = logical match
    case LogicalType.Int32 => ColumnKind.Int32
    case LogicalType.Int64 => ColumnKind.Int64
    case LogicalType.Float64 => ColumnKind.Float64
    case LogicalType.Bool => ColumnKind.Bool
    case LogicalType.Utf8Dict => ColumnKind.Utf8
    case LogicalType.Float32 => ColumnKind.Float32
    case LogicalType.Date => ColumnKind.Date
    case LogicalType.Timestamp => ColumnKind.Timestamp
    case LogicalType.Time => ColumnKind.Time
    case LogicalType.Binary => ColumnKind.Binary
    case LogicalType.Uuid => ColumnKind.Uuid
    case LogicalType.Decimal(precision, scale) => ColumnKind.Decimal(precision, scale)
    case LogicalType.Nested(kind) => kind

  private def sameType(logical: LogicalType, kind: ColumnKind): Boolean =
    (logical, kind) match
      case (LogicalType.Int32, ColumnKind.Int32) => true
      case (LogicalType.Int64, ColumnKind.Int64) => true
      case (LogicalType.Float64, ColumnKind.Float64) => true
      case (LogicalType.Bool, ColumnKind.Bool) => true
      case (LogicalType.Utf8Dict, ColumnKind.Utf8) => true
      case (LogicalType.Float32, ColumnKind.Float32) => true
      case (LogicalType.Date, ColumnKind.Date) => true
      case (LogicalType.Timestamp, ColumnKind.Timestamp) => true
      case (LogicalType.Time, ColumnKind.Time) => true
      case (LogicalType.Binary, ColumnKind.Binary) => true
      case (LogicalType.Uuid, ColumnKind.Uuid) => true
      case (
            LogicalType.Decimal(leftPrecision, leftScale),
            ColumnKind.Decimal(rightPrecision, rightScale),
          ) =>
        leftPrecision == rightPrecision && leftScale == rightScale
      case (LogicalType.Nested(held), kind: ColumnKind.Nested) => held == kind
      case _ => false

  private[columnar] def cellAt(
      batch: ColumnBatch,
      fields: Vector[ColumnField],
      ordinal: Int,
      row: Int,
  ): Cell =
    val kind = fields
      .lift(ordinal)
      .map(_.kind)
      .getOrElse(
        throw new IllegalArgumentException(s"column $ordinal outside ${fields.size} fields"),
      )
    cellOf(columnAt(batch, ordinal), kind, ordinal, row)

  /** `ordinal` is the column of the batch, for the message. */
  private def cellOf(column: Column, kind: ColumnKind, ordinal: Int, row: Int): Cell =
    if (!column.isValid(row)) then Cell.Null
    else
      (column, kind) match
        case (int32: Int32Column, ColumnKind.Int32) => Cell.Int32(int32.values(row))
        case (int64: Int64Column, ColumnKind.Int64) => Cell.Int64(int64.values(row))
        case (float64: Float64Column, ColumnKind.Float64) => Cell.Float64(float64.values(row))
        case (float32: Float32Column, ColumnKind.Float32) => Cell.Float32(float32.values(row))
        case (bool: BoolColumn, ColumnKind.Bool) => Cell.Bool(boolBit(bool.values(row)))
        case (utf8: DictUtf8Column, ColumnKind.Utf8) =>
          Cell.Utf8(utf8.texts(utf8.codes(row)))
        case (decimal: DecimalColumn, ColumnKind.Decimal(precision, scale))
            if decimal.precision == precision && decimal.scale == scale =>
          if decimal.isWide then
            Decimal38.cell(precision, scale, decimal.highs(row), decimal.lows(row))
          else Cell.Decimal(precision, scale, decimal.values(row))
        case (date: DateColumn, ColumnKind.Date) => Cell.Date(date.values(row))
        case (timestamp: TimestampColumn, ColumnKind.Timestamp) =>
          Cell.Timestamp(timestamp.values(row))
        case (time: TimeColumn, ColumnKind.Time) => Cell.Time(time.values(row))
        case (binary: BinaryColumn, ColumnKind.Binary) =>
          Cell.Binary(BinaryBytes.ofStored(binary.value(row)))
        case (uuid: UuidColumn, ColumnKind.Uuid) => Cell.Uuid(uuid.msbs(row), uuid.lssbs(row))
        case (nested: NestedColumn, declared: ColumnKind.Nested) if nested.kind == declared =>
          nestedCell(nested, ordinal, row)
        case _ =>
          throw new IllegalArgumentException(
            s"column $ordinal is ${column.logicalType}, field is $kind",
          )

  private def nestedCell(column: NestedColumn, ordinal: Int, row: Int): Cell =
    def values(child: Column, kind: ColumnKind): Vector[Cell] =
      Vector
        .range(column.offsets(row), column.offsets(row + 1))
        .map(cellOf(child, kind, ordinal, _))
    column.kind match
      case ColumnKind.Struct(fields) =>
        val cells = fields
          .zip(column.children)
          .map((field, child) => cellOf(child, field.kind, ordinal, row))
        Cell.Struct(Row(fields, cells))
      case ColumnKind.List(element) => Cell.List(column.children.flatMap(values(_, element)))
      case ColumnKind.Map(key, value) =>
        column.children match
          case Vector(keys, found) => Cell.Map(values(keys, key).zip(values(found, value)))
          case other => throw new IllegalStateException(s"a map has ${other.size} children")

  private def boolBit(byte: Byte): Boolean = byte match
    case 1 => true
    case 0 => false
    case other => throw new IllegalArgumentException(s"bool byte $other is not 0 or 1")

  /**
   * A null string from an empty cell does not pass. The predicate is how [[filterUtf8]] reports
   * it.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.Equals"))
  private def textPredicate(op: CompareOp, constant: String): ColumnKernel.Utf8Predicate =
    op match
      case CompareOp.Like =>
        val matcher = LikeMatch.matcher(constant)
        (value: String) => value != null && matcher(value)
      case CompareOp.Unlike =>
        val matcher = LikeMatch.matcher(constant)
        (value: String) => value != null && !matcher(value)
      case _ =>
        (value: String) => if value eq null then false else CompareOp.text(op, value, constant)
