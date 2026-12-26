package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.ColumnKind

/**
 * One searched case.
 *
 * A null condition writes null. The unchosen arm is not read. A null chosen arm writes null. The
 * arms already share one kind, and an int is not widened. When the condition has no nulls and both
 * arms are present and all-valid, the result is all-valid and validity is not tested per row.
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
      case ColumnKind.Int32 =>
        numeric(
          choice,
          arm(batch, thenArm, intColumn),
          arm(batch, elseArm, intColumn),
          length,
          (column: Int32Column) => column.values,
          (values, validity, n) => Int32Column.of(values, validity, n),
        )
      case ColumnKind.Int64 =>
        numeric(
          choice,
          arm(batch, thenArm, longColumn),
          arm(batch, elseArm, longColumn),
          length,
          (column: Int64Column) => column.values,
          (values, validity, n) => Int64Column.of(values, validity, n),
        )
      case ColumnKind.Float32 =>
        numeric(
          choice,
          arm(batch, thenArm, floatColumn),
          arm(batch, elseArm, floatColumn),
          length,
          (column: Float32Column) => column.values,
          (values, validity, n) => Float32Column.of(values, validity, n),
        )
      case ColumnKind.Float64 =>
        numeric(
          choice,
          arm(batch, thenArm, doubleColumn),
          arm(batch, elseArm, doubleColumn),
          length,
          (column: Float64Column) => column.values,
          (values, validity, n) => Float64Column.of(values, validity, n),
        )
      case ColumnKind.Bool =>
        numeric(
          choice,
          arm(batch, thenArm, boolColumn),
          arm(batch, elseArm, boolColumn),
          length,
          (column: BoolColumn) => column.values,
          (values, validity, n) => BoolColumn.of(values, validity, n),
        )
      case ColumnKind.Utf8 => texts(batch, choice, thenArm, elseArm, length)
      case ColumnKind.Decimal(precision, scale) =>
        numeric(
          choice,
          arm(batch, thenArm, column => decimalColumn(column, precision, scale)),
          arm(batch, elseArm, column => decimalColumn(column, precision, scale)),
          length,
          (column: DecimalColumn) => column.values,
          (values, validity, n) => DecimalColumn.of(precision, scale, values, validity, n),
        )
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

  /** One loop for every kind whose values live in a single primitive array. */
  private inline def numeric[C <: Column, T: scala.reflect.ClassTag](
      choice: Array[Byte],
      thenColumn: Option[C],
      elseColumn: Option[C],
      length: Int,
      inline valuesOf: C => Array[T],
      inline make: (Array[T], Validity, Int) => Column,
  ): Column =
    val out = new Array[T](length)
    if (dense(choice, thenColumn, elseColumn, length)) then
      var row = 0
      while (row < length) {
        val column = if (choice(row) == Then) then thenColumn.get else elseColumn.get
        out(row) = valuesOf(column)(row)
        row += 1
      }
      make(out, Validity.allValid(length), length)
    else
      val present = new Array[Boolean](length)
      var row = 0
      while (row < length) {
        chosen(choice(row), thenColumn, elseColumn) match
          case Some(column) if column.isValid(row) =>
            present(row) = true
            out(row) = valuesOf(column)(row)
          case _ => ()
        row += 1
      }
      make(out, Validity.packed(present), length)

  /** No null condition, and both arms present and all-valid. */
  private def dense[C <: Column](
      choice: Array[Byte],
      thenColumn: Option[C],
      elseColumn: Option[C],
      length: Int,
  ): Boolean =
    !choice.contains(Miss) && thenColumn.isDefined && elseColumn.isDefined &&
      thenColumn.forall(column => Validity.livePresent(column.validity, length)) &&
      elseColumn.forall(column => Validity.livePresent(column.validity, length))

  private def chosen[C](choice: Byte, thenColumn: Option[C], elseColumn: Option[C]): Option[C] =
    choice match
      case Then => thenColumn
      case Else => elseColumn
      case _ => None

  private def texts(
      batch: ColumnBatch,
      choice: Array[Byte],
      thenArm: Option[Int],
      elseArm: Option[Int],
      length: Int,
  ): DictUtf8Column =
    val thenColumn = arm(batch, thenArm, textColumn)
    val elseColumn = arm(batch, elseArm, textColumn)
    if (dense(choice, thenColumn, elseColumn, length)) then
      val texts = new Array[String](length)
      var row = 0
      while (row < length) {
        val column = if (choice(row) == Then) then thenColumn.get else elseColumn.get
        texts(row) = column.dictionary(column.codes(row))
        row += 1
      }
      DictUtf8Column.allValid(texts)
    else
      val values = Array.fill(length)(Option.empty[String])
      var row = 0
      while (row < length) {
        chosen(choice(row), thenColumn, elseColumn) match
          case Some(column) if column.isValid(row) =>
            values(row) = Some(column.dictionary(column.codes(row)))
          case _ => ()
        row += 1
      }
      DictUtf8Column.fromNullable(scala.collection.immutable.ArraySeq.unsafeWrapArray(values))

  private def binaries(
      batch: ColumnBatch,
      choice: Array[Byte],
      thenArm: Option[Int],
      elseArm: Option[Int],
      length: Int,
  ): BinaryColumn =
    val thenColumn = arm(batch, thenArm, binaryColumn)
    val elseColumn = arm(batch, elseArm, binaryColumn)
    val offsets = new Array[Int](length + 1)
    val present = new Array[Boolean](length)
    var total = 0
    var row = 0
    while (row < length) {
      chosen(choice(row), thenColumn, elseColumn) match
        case Some(column) if column.isValid(row) =>
          present(row) = true
          total += column.offsets(row + 1) - column.offsets(row)
        case _ => ()
      row += 1
      offsets(row) = total
    }
    val bytes = new Array[Byte](total)
    var write = 0
    row = 0
    while (row < length) {
      if (present(row)) then
        chosen(choice(row), thenColumn, elseColumn) match
          case Some(column) =>
            val size = offsets(row + 1) - offsets(row)
            System.arraycopy(column.bytes, column.offsets(row), bytes, write, size)
            write += size
          case None => ()
      row += 1
    }
    BinaryColumn.of(offsets, bytes, Validity.packed(present), length)

  private def uuids(
      batch: ColumnBatch,
      choice: Array[Byte],
      thenArm: Option[Int],
      elseArm: Option[Int],
      length: Int,
  ): UuidColumn =
    val thenColumn = arm(batch, thenArm, uuidColumn)
    val elseColumn = arm(batch, elseArm, uuidColumn)
    val msbs = new Array[Long](length)
    val lssbs = new Array[Long](length)
    if (dense(choice, thenColumn, elseColumn, length)) then
      var row = 0
      while (row < length) {
        val column = if (choice(row) == Then) then thenColumn.get else elseColumn.get
        msbs(row) = column.msbs(row)
        lssbs(row) = column.lssbs(row)
        row += 1
      }
      UuidColumn.of(msbs, lssbs, Validity.allValid(length), length)
    else
      val present = new Array[Boolean](length)
      var row = 0
      while (row < length) {
        chosen(choice(row), thenColumn, elseColumn) match
          case Some(column) if column.isValid(row) =>
            present(row) = true
            msbs(row) = column.msbs(row)
            lssbs(row) = column.lssbs(row)
          case _ => ()
        row += 1
      }
      UuidColumn.of(msbs, lssbs, Validity.packed(present), length)

  private def arm[C](batch: ColumnBatch, arm: Option[Int], check: Column => C): Option[C] =
    arm.map(ordinal => check(at(batch, ordinal)))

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
