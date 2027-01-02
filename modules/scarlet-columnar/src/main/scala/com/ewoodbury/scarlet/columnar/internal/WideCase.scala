package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.ScarletFailure

/**
 * One searched case.
 *
 * A null condition writes null. The unchosen arm is not read. A null chosen arm writes null. The
 * arms already share one kind, and an int is not widened.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object WideCase:

  private val Miss: Byte = 0
  private val Then: Byte = 1
  private val Else: Byte = 2

  def column(
      batch: ColumnBatch,
      condition: Int,
      thenArm: Option[Int],
      elseArm: Option[Int],
      kind: ColumnKind,
      length: Int,
  ): Column =
    val choice = choices(at(batch, condition), length)
    kind match
      case ColumnKind.Int32 => ints(batch, choice, thenArm, elseArm, length)
      case ColumnKind.Date => dates(batch, choice, thenArm, elseArm, length)
      case ColumnKind.Timestamp => timestamps(batch, choice, thenArm, elseArm, length)
      case ColumnKind.Int64 => longs(batch, choice, thenArm, elseArm, length)
      case ColumnKind.Float32 => floats(batch, choice, thenArm, elseArm, length)
      case ColumnKind.Float64 => doubles(batch, choice, thenArm, elseArm, length)
      case ColumnKind.Bool => bools(batch, choice, thenArm, elseArm, length)
      case ColumnKind.Utf8 => texts(batch, choice, thenArm, elseArm, length)
      case ColumnKind.Decimal(precision, scale) =>
        decimals(batch, choice, thenArm, elseArm, precision, scale, length)
      case ColumnKind.Binary => binaries(batch, choice, thenArm, elseArm, length)
      case ColumnKind.Uuid => uuids(batch, choice, thenArm, elseArm, length)
      case list: ColumnKind.List => lists(batch, choice, thenArm, elseArm, list, length)
      case other =>
        throw ScarletFailure.unsupported(s"$other is not supported")

  /** 0 is a null condition, 1 takes the then arm, and 2 takes the else arm. */
  private def choices(column: Column, length: Int): Array[Byte] = column match
    case flags: BoolColumn =>
      val out = new Array[Byte](length)
      var row = 0
      while row < length do
        if flags.isValid(row) then
          flags.values(row) match
            case 1 => out(row) = Then
            case 0 => out(row) = Else
            case other =>
              throw new IllegalArgumentException(s"bool byte $other is not 0 or 1")
        row += 1
      out
    case other =>
      throw ScarletFailure.unsupported(s"expected a bool, found ${other.logicalType}")

  /** Picks then/else rows of one primitive-valued column kind, keeping only present cells. */
  private inline def prim[A: scala.reflect.ClassTag, C <: Column](
      batch: ColumnBatch,
      choice: Array[Byte],
      thenArm: Option[Int],
      elseArm: Option[Int],
      length: Int,
      inline arm: (ColumnBatch, Option[Int]) => Option[C],
      inline valueAt: (C, Int) => A,
      inline make: (Array[A], Validity, Int) => C,
  ): C =
    val thenColumn = arm(batch, thenArm)
    val elseColumn = arm(batch, elseArm)
    val out = new Array[A](length)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      picked(choice(row), thenColumn, elseColumn) match
        case Some(column) if column.isValid(row) =>
          present(row) = true
          out(row) = valueAt(column, row)
        case _ => ()
      row += 1
    make(out, Validity.packed(present), length)

  private def ints(
      batch: ColumnBatch,
      choice: Array[Byte],
      thenArm: Option[Int],
      elseArm: Option[Int],
      length: Int,
  ): Int32Column =
    prim(
      batch,
      choice,
      thenArm,
      elseArm,
      length,
      intArm,
      (column, row) => column.values(row),
      Int32Column.of,
    )

  private def dates(
      batch: ColumnBatch,
      choice: Array[Byte],
      thenArm: Option[Int],
      elseArm: Option[Int],
      length: Int,
  ): DateColumn =
    prim(
      batch,
      choice,
      thenArm,
      elseArm,
      length,
      dateArm,
      (column, row) => column.values(row),
      DateColumn.of,
    )

  private def timestamps(
      batch: ColumnBatch,
      choice: Array[Byte],
      thenArm: Option[Int],
      elseArm: Option[Int],
      length: Int,
  ): TimestampColumn =
    prim(
      batch,
      choice,
      thenArm,
      elseArm,
      length,
      timestampArm,
      (column, row) => column.values(row),
      TimestampColumn.of,
    )

  private def longs(
      batch: ColumnBatch,
      choice: Array[Byte],
      thenArm: Option[Int],
      elseArm: Option[Int],
      length: Int,
  ): Int64Column =
    prim(
      batch,
      choice,
      thenArm,
      elseArm,
      length,
      longArm,
      (column, row) => column.values(row),
      Int64Column.of,
    )

  private def floats(
      batch: ColumnBatch,
      choice: Array[Byte],
      thenArm: Option[Int],
      elseArm: Option[Int],
      length: Int,
  ): Float32Column =
    prim(
      batch,
      choice,
      thenArm,
      elseArm,
      length,
      floatArm,
      (column, row) => column.values(row),
      Float32Column.of,
    )

  private def doubles(
      batch: ColumnBatch,
      choice: Array[Byte],
      thenArm: Option[Int],
      elseArm: Option[Int],
      length: Int,
  ): Float64Column =
    prim(
      batch,
      choice,
      thenArm,
      elseArm,
      length,
      doubleArm,
      (column, row) => column.values(row),
      Float64Column.of,
    )

  private def bools(
      batch: ColumnBatch,
      choice: Array[Byte],
      thenArm: Option[Int],
      elseArm: Option[Int],
      length: Int,
  ): BoolColumn =
    prim(
      batch,
      choice,
      thenArm,
      elseArm,
      length,
      boolArm,
      (column, row) => column.values(row),
      BoolColumn.of,
    )

  private def texts(
      batch: ColumnBatch,
      choice: Array[Byte],
      thenArm: Option[Int],
      elseArm: Option[Int],
      length: Int,
  ): DictUtf8Column =
    val thenColumn = textArm(batch, thenArm)
    val elseColumn = textArm(batch, elseArm)
    TextRows.of(length) { rows =>
      // Each arm looks up an entry of its dictionary once, however many rows have it.
      def arm(column: Option[DictUtf8Column]): Option[(DictUtf8Column, rows.Source)] =
        column.map(found => (found, rows.source(found.texts)))
      val (thenRows, elseRows) = (arm(thenColumn), arm(elseColumn))
      var row = 0
      while row < length do
        picked(choice(row), thenRows, elseRows) match
          case Some((column, source)) if column.isValid(row) => source.add(row, column.codes(row))
          case _ => ()
        row += 1
    }

  private def decimals(
      batch: ColumnBatch,
      choice: Array[Byte],
      thenArm: Option[Int],
      elseArm: Option[Int],
      precision: Int,
      scale: Int,
      length: Int,
  ): DecimalColumn =
    prim(
      batch,
      choice,
      thenArm,
      elseArm,
      length,
      (b, a) => decimalArm(b, a, precision, scale),
      (column, row) => column.values(row),
      (out, packed, n) => DecimalColumn.of(precision, scale, out, packed, n),
    )

  private def binaries(
      batch: ColumnBatch,
      choice: Array[Byte],
      thenArm: Option[Int],
      elseArm: Option[Int],
      length: Int,
  ): BinaryColumn =
    val thenColumn = binaryArm(batch, thenArm)
    val elseColumn = binaryArm(batch, elseArm)
    val offsets = new Array[Int](length + 1)
    val present = new Array[Boolean](length)
    var total = 0
    var row = 0
    while row < length do
      val source = picked(choice(row), thenColumn, elseColumn)
      source match
        case Some(column) if column.isValid(row) =>
          present(row) = true
          total += column.offsets(row + 1) - column.offsets(row)
        case _ => ()
      row += 1
      offsets(row) = total
    val bytes = new Array[Byte](total)
    var write = 0
    row = 0
    while row < length do
      if present(row) then
        val source = picked(choice(row), thenColumn, elseColumn)
        source match
          case Some(column) =>
            val size = offsets(row + 1) - offsets(row)
            System.arraycopy(column.bytes, column.offsets(row), bytes, write, size)
            write += size
          case None => ()
      row += 1
    BinaryColumn.of(offsets, bytes, Validity.packed(present), length)

  private def uuids(
      batch: ColumnBatch,
      choice: Array[Byte],
      thenArm: Option[Int],
      elseArm: Option[Int],
      length: Int,
  ): UuidColumn =
    val thenColumn = uuidArm(batch, thenArm)
    val elseColumn = uuidArm(batch, elseArm)
    val msbs = new Array[Long](length)
    val lssbs = new Array[Long](length)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      val source = picked(choice(row), thenColumn, elseColumn)
      source match
        case Some(column) if column.isValid(row) =>
          present(row) = true
          msbs(row) = column.msbs(row)
          lssbs(row) = column.lssbs(row)
        case _ => ()
      row += 1
    UuidColumn.of(msbs, lssbs, Validity.packed(present), length)

  /**
   * A list arm is chosen row by row. A null chosen list, a missing arm, or an unmatched row is a
   * null list. The two arms and one null row are concatenated; gathering them by the chosen row
   * copies the selected list values without reading the other arm's rows.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def lists(
      batch: ColumnBatch,
      choice: Array[Byte],
      thenArm: Option[Int],
      elseArm: Option[Int],
      kind: ColumnKind.List,
      length: Int,
  ): NestedColumn =
    def listArm(arm: Option[Int]): Option[NestedColumn] = arm.map { ordinal =>
      at(batch, ordinal) match
        case nested: NestedColumn => nested
        case other =>
          throw ScarletFailure.unsupported(s"expected a list, found ${other.logicalType}")
    }
    val thenColumn = listArm(thenArm)
    val elseColumn = listArm(elseArm)
    val noRows = NestedColumn.absent(kind, Validity.packed(new Array[Boolean](0)), 0)
    val noRow = NestedColumn.absent(kind, Validity.packed(new Array[Boolean](1)), 1)
    val thenPart = thenColumn.getOrElse(noRows)
    val elsePart = elseColumn.getOrElse(noRows)
    val total = thenPart.length + elsePart.length + 1
    val combined = NestedColumn.concat(kind, Vector(thenPart, elsePart, noRow), total)
    val missing = thenPart.length + elsePart.length
    val index = new Array[Int](length)
    var row = 0
    while row < length do
      index(row) =
        if choice(row) == Then && thenColumn.exists(_.isValid(row)) then row
        else if choice(row) == Else && elseColumn.exists(_.isValid(row)) then thenPart.length + row
        else missing
      row += 1
    NestedColumn.gather(combined, index, length, length)

  private def picked[C](choice: Byte, thenColumn: Option[C], elseColumn: Option[C]): Option[C] =
    choice match
      case Then => thenColumn
      case Else => elseColumn
      case Miss => None
      case _ => None

  private def intArm(batch: ColumnBatch, arm: Option[Int]): Option[Int32Column] =
    arm.map(ordinal => intColumn(at(batch, ordinal)))

  private def timestampArm(batch: ColumnBatch, arm: Option[Int]): Option[TimestampColumn] =
    arm.map(ordinal => timestampColumn(at(batch, ordinal)))

  private def longArm(batch: ColumnBatch, arm: Option[Int]): Option[Int64Column] =
    arm.map(ordinal => longColumn(at(batch, ordinal)))

  private def dateArm(batch: ColumnBatch, arm: Option[Int]): Option[DateColumn] =
    arm.map(ordinal => dateColumn(at(batch, ordinal)))

  private def floatArm(batch: ColumnBatch, arm: Option[Int]): Option[Float32Column] =
    arm.map(ordinal => floatColumn(at(batch, ordinal)))

  private def doubleArm(batch: ColumnBatch, arm: Option[Int]): Option[Float64Column] =
    arm.map(ordinal => doubleColumn(at(batch, ordinal)))

  private def boolArm(batch: ColumnBatch, arm: Option[Int]): Option[BoolColumn] =
    arm.map(ordinal => boolColumn(at(batch, ordinal)))

  private def textArm(batch: ColumnBatch, arm: Option[Int]): Option[DictUtf8Column] =
    arm.map(ordinal => textColumn(at(batch, ordinal)))

  private def decimalArm(
      batch: ColumnBatch,
      arm: Option[Int],
      precision: Int,
      scale: Int,
  ): Option[DecimalColumn] =
    arm.map(ordinal => decimalColumn(at(batch, ordinal), precision, scale))

  private def binaryArm(batch: ColumnBatch, arm: Option[Int]): Option[BinaryColumn] =
    arm.map(ordinal => binaryColumn(at(batch, ordinal)))

  private def uuidArm(batch: ColumnBatch, arm: Option[Int]): Option[UuidColumn] =
    arm.map(ordinal => uuidColumn(at(batch, ordinal)))

  private def intColumn(column: Column): Int32Column = column match
    case values: Int32Column => values
    case other =>
      throw ScarletFailure.unsupported(s"expected an int, found ${other.logicalType}")

  private def dateColumn(column: Column): DateColumn = column match
    case values: DateColumn => values
    case other =>
      throw ScarletFailure.unsupported(s"expected a date, found ${other.logicalType}")

  private def timestampColumn(column: Column): TimestampColumn = column match
    case values: TimestampColumn => values
    case other =>
      throw ScarletFailure.unsupported(s"expected a timestamp, found ${other.logicalType}")

  private def longColumn(column: Column): Int64Column = column match
    case values: Int64Column => values
    case other =>
      throw ScarletFailure.unsupported(s"expected a long, found ${other.logicalType}")

  private def floatColumn(column: Column): Float32Column = column match
    case values: Float32Column => values
    case other =>
      throw ScarletFailure.unsupported(s"expected a float, found ${other.logicalType}")

  private def doubleColumn(column: Column): Float64Column = column match
    case values: Float64Column => values
    case other =>
      throw ScarletFailure.unsupported(s"expected a double, found ${other.logicalType}")

  private def boolColumn(column: Column): BoolColumn = column match
    case values: BoolColumn => values
    case other =>
      throw ScarletFailure.unsupported(s"expected a bool, found ${other.logicalType}")

  private def textColumn(column: Column): DictUtf8Column = column match
    case values: DictUtf8Column => values
    case other =>
      throw ScarletFailure.unsupported(s"expected a string, found ${other.logicalType}")

  private def binaryColumn(column: Column): BinaryColumn = column match
    case values: BinaryColumn => values
    case other =>
      throw ScarletFailure.unsupported(s"expected a binary, found ${other.logicalType}")

  private def uuidColumn(column: Column): UuidColumn = column match
    case values: UuidColumn => values
    case other =>
      throw ScarletFailure.unsupported(s"expected a uuid, found ${other.logicalType}")

  private def decimalColumn(column: Column, precision: Int, scale: Int): DecimalColumn =
    column match
      case values: DecimalColumn if values.precision == precision && values.scale == scale =>
        values
      case other =>
        throw ScarletFailure.unsupported(
          s"expected decimal($precision, $scale), found ${other.logicalType}",
        )

  private def at(batch: ColumnBatch, ordinal: Int): Column =
    batch.columns
      .lift(ordinal)
      .getOrElse(
        throw new IllegalArgumentException(s"column $ordinal outside width ${batch.columns.size}"),
      )
