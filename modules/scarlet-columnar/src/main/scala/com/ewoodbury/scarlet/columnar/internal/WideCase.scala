package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.ColumnKind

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
      case ColumnKind.Int64 => longs(batch, choice, thenArm, elseArm, length)
      case ColumnKind.Float32 => floats(batch, choice, thenArm, elseArm, length)
      case ColumnKind.Float64 => doubles(batch, choice, thenArm, elseArm, length)
      case ColumnKind.Bool => bools(batch, choice, thenArm, elseArm, length)
      case ColumnKind.Utf8 => texts(batch, choice, thenArm, elseArm, length)
      case ColumnKind.Decimal(precision, scale) =>
        decimals(batch, choice, thenArm, elseArm, precision, scale, length)
      case ColumnKind.Binary => binaries(batch, choice, thenArm, elseArm, length)
      case ColumnKind.Uuid => uuids(batch, choice, thenArm, elseArm, length)
      case other =>
        throw new IllegalArgumentException(s"$other is not supported")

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
      throw new IllegalArgumentException(s"expected a bool, found ${other.logicalType}")

  private def ints(
      batch: ColumnBatch,
      choice: Array[Byte],
      thenArm: Option[Int],
      elseArm: Option[Int],
      length: Int,
  ): Int32Column =
    val thenColumn = intArm(batch, thenArm)
    val elseColumn = intArm(batch, elseArm)
    val out = new Array[Int](length)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      val source = picked(choice(row), thenColumn, elseColumn)
      source match
        case Some(column) if column.isValid(row) =>
          present(row) = true
          out(row) = column.values(row)
        case _ => ()
      row += 1
    Int32Column.of(out, Validity.packed(present), length)

  private def longs(
      batch: ColumnBatch,
      choice: Array[Byte],
      thenArm: Option[Int],
      elseArm: Option[Int],
      length: Int,
  ): Int64Column =
    val thenColumn = longArm(batch, thenArm)
    val elseColumn = longArm(batch, elseArm)
    val out = new Array[Long](length)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      val source = picked(choice(row), thenColumn, elseColumn)
      source match
        case Some(column) if column.isValid(row) =>
          present(row) = true
          out(row) = column.values(row)
        case _ => ()
      row += 1
    Int64Column.of(out, Validity.packed(present), length)

  private def floats(
      batch: ColumnBatch,
      choice: Array[Byte],
      thenArm: Option[Int],
      elseArm: Option[Int],
      length: Int,
  ): Float32Column =
    val thenColumn = floatArm(batch, thenArm)
    val elseColumn = floatArm(batch, elseArm)
    val out = new Array[Float](length)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      val source = picked(choice(row), thenColumn, elseColumn)
      source match
        case Some(column) if column.isValid(row) =>
          present(row) = true
          out(row) = column.values(row)
        case _ => ()
      row += 1
    Float32Column.of(out, Validity.packed(present), length)

  private def doubles(
      batch: ColumnBatch,
      choice: Array[Byte],
      thenArm: Option[Int],
      elseArm: Option[Int],
      length: Int,
  ): Float64Column =
    val thenColumn = doubleArm(batch, thenArm)
    val elseColumn = doubleArm(batch, elseArm)
    val out = new Array[Double](length)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      val source = picked(choice(row), thenColumn, elseColumn)
      source match
        case Some(column) if column.isValid(row) =>
          present(row) = true
          out(row) = column.values(row)
        case _ => ()
      row += 1
    Float64Column.of(out, Validity.packed(present), length)

  private def bools(
      batch: ColumnBatch,
      choice: Array[Byte],
      thenArm: Option[Int],
      elseArm: Option[Int],
      length: Int,
  ): BoolColumn =
    val thenColumn = boolArm(batch, thenArm)
    val elseColumn = boolArm(batch, elseArm)
    val out = new Array[Byte](length)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      val source = picked(choice(row), thenColumn, elseColumn)
      source match
        case Some(column) if column.isValid(row) =>
          present(row) = true
          out(row) = column.values(row)
        case _ => ()
      row += 1
    BoolColumn.of(out, Validity.packed(present), length)

  private def texts(
      batch: ColumnBatch,
      choice: Array[Byte],
      thenArm: Option[Int],
      elseArm: Option[Int],
      length: Int,
  ): DictUtf8Column =
    val thenColumn = textArm(batch, thenArm)
    val elseColumn = textArm(batch, elseArm)
    val values = new Array[Option[String]](length)
    var row = 0
    while row < length do
      val source = picked(choice(row), thenColumn, elseColumn)
      values(row) = source match
        case Some(column) if column.isValid(row) =>
          Some(column.dictionary(column.codes(row)))
        case _ => None
      row += 1
    DictUtf8Column.fromNullable(values.toSeq)

  private def decimals(
      batch: ColumnBatch,
      choice: Array[Byte],
      thenArm: Option[Int],
      elseArm: Option[Int],
      precision: Int,
      scale: Int,
      length: Int,
  ): DecimalColumn =
    val thenColumn = decimalArm(batch, thenArm, precision, scale)
    val elseColumn = decimalArm(batch, elseArm, precision, scale)
    val out = new Array[Long](length)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      val source = picked(choice(row), thenColumn, elseColumn)
      source match
        case Some(column) if column.isValid(row) =>
          present(row) = true
          out(row) = column.values(row)
        case _ => ()
      row += 1
    DecimalColumn.of(precision, scale, out, Validity.packed(present), length)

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

  private def picked[C](choice: Byte, thenColumn: Option[C], elseColumn: Option[C]): Option[C] =
    choice match
      case Then => thenColumn
      case Else => elseColumn
      case Miss => None
      case _ => None

  private def intArm(batch: ColumnBatch, arm: Option[Int]): Option[Int32Column] =
    arm.map(ordinal => intColumn(at(batch, ordinal)))

  private def longArm(batch: ColumnBatch, arm: Option[Int]): Option[Int64Column] =
    arm.map(ordinal => longColumn(at(batch, ordinal)))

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
      throw new IllegalArgumentException(s"expected an int, found ${other.logicalType}")

  private def longColumn(column: Column): Int64Column = column match
    case values: Int64Column => values
    case other =>
      throw new IllegalArgumentException(s"expected a long, found ${other.logicalType}")

  private def floatColumn(column: Column): Float32Column = column match
    case values: Float32Column => values
    case other =>
      throw new IllegalArgumentException(s"expected a float, found ${other.logicalType}")

  private def doubleColumn(column: Column): Float64Column = column match
    case values: Float64Column => values
    case other =>
      throw new IllegalArgumentException(s"expected a double, found ${other.logicalType}")

  private def boolColumn(column: Column): BoolColumn = column match
    case values: BoolColumn => values
    case other =>
      throw new IllegalArgumentException(s"expected a bool, found ${other.logicalType}")

  private def textColumn(column: Column): DictUtf8Column = column match
    case values: DictUtf8Column => values
    case other =>
      throw new IllegalArgumentException(s"expected a string, found ${other.logicalType}")

  private def binaryColumn(column: Column): BinaryColumn = column match
    case values: BinaryColumn => values
    case other =>
      throw new IllegalArgumentException(s"expected a binary, found ${other.logicalType}")

  private def uuidColumn(column: Column): UuidColumn = column match
    case values: UuidColumn => values
    case other =>
      throw new IllegalArgumentException(s"expected a uuid, found ${other.logicalType}")

  private def decimalColumn(column: Column, precision: Int, scale: Int): DecimalColumn =
    column match
      case values: DecimalColumn if values.precision == precision && values.scale == scale =>
        values
      case other =>
        throw new IllegalArgumentException(
          s"expected decimal($precision, $scale), found ${other.logicalType}",
        )

  private def at(batch: ColumnBatch, ordinal: Int): Column =
    batch.columns
      .lift(ordinal)
      .getOrElse(
        throw new IllegalArgumentException(s"column $ordinal outside width ${batch.columns.size}"),
      )
