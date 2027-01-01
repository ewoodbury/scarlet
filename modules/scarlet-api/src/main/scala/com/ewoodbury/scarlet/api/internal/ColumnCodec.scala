package com.ewoodbury.scarlet.api.internal

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.ColumnPlans
import com.ewoodbury.scarlet.core.{BinaryBytes, Cell, ColumnField, ColumnKind, Row}

/**
 * One bridge field. Java boxed components and Scala `Option` are nullable; primitives are not.
 * Built by the inline case-class derivation and by Java record reflection.
 */
private[scarlet] final class ColumnCodec(
    val typeName: String,
    val nullable: Boolean,
    val supported: Boolean,
    val accepts: ColumnKind => Boolean,
    val kindFor: (String, Iterable[Object]) => ColumnKind,
    val cell: (String, Object, ColumnKind) => Cell,
    val read: (String, Cell) => Object,
)

private[scarlet] object ColumnCodec:

  def int32(nullable: Boolean): ColumnCodec =
    fixed("int", nullable, ColumnKind.Int32, _ == ColumnKind.Int32, writeInt, readInt)

  def int64(nullable: Boolean): ColumnCodec =
    fixed("long", nullable, ColumnKind.Int64, _ == ColumnKind.Int64, writeLong, readLong)

  def float32(nullable: Boolean): ColumnCodec =
    fixed("float", nullable, ColumnKind.Float32, _ == ColumnKind.Float32, writeFloat, readFloat)

  def float64(nullable: Boolean): ColumnCodec =
    fixed("double", nullable, ColumnKind.Float64, _ == ColumnKind.Float64, writeDouble, readDouble)

  def bool(nullable: Boolean): ColumnCodec =
    fixed("boolean", nullable, ColumnKind.Bool, _ == ColumnKind.Bool, writeBool, readBool)

  def utf8(nullable: Boolean): ColumnCodec =
    fixed("string", nullable, ColumnKind.Utf8, _ == ColumnKind.Utf8, writeString, readString)

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def decimal(nullable: Boolean): ColumnCodec =
    new ColumnCodec(
      "decimal",
      nullable,
      supported = true,
      {
        case ColumnKind.Decimal(_, _) => true
        case _ => false
      },
      (field, values) => RecordValues.decimalKind(field, decimals(field, values)),
      (field, value, kind) =>
        if value == null then nullCell(nullable, field)
        else RecordValues.decimalCell(field, requireDecimal(field, value), kind),
      (field, cell) =>
        cell match
          case Cell.Null => nullRead(nullable, field)
          case other => RecordValues.readDecimal(field, other),
    )

  def scalaDecimal: ColumnCodec =
    val inner = decimal(false)
    new ColumnCodec(
      "decimal",
      nullable = false,
      supported = true,
      inner.accepts,
      (field, values) => inner.kindFor(field, values.map(value => javaDecimal(field, value))),
      (field, value, kind) => inner.cell(field, javaDecimal(field, value), kind),
      (field, cell) =>
        cell match
          case Cell.Null => nullRead(false, field)
          case other => scala.math.BigDecimal(RecordValues.readDecimal(field, other)),
    )

  def date(nullable: Boolean): ColumnCodec =
    fixed("date", nullable, ColumnKind.Date, _ == ColumnKind.Date, writeDate, readDate)

  def instant(nullable: Boolean): ColumnCodec =
    fixed(
      "timestamp",
      nullable,
      ColumnKind.Timestamp,
      _ == ColumnKind.Timestamp,
      writeInstant,
      readInstant,
    )

  def localDateTime(nullable: Boolean): ColumnCodec =
    fixed(
      "timestamp",
      nullable,
      ColumnKind.Timestamp,
      _ == ColumnKind.Timestamp,
      writeLocalDateTime,
      readLocalDateTime,
    )

  def time(nullable: Boolean): ColumnCodec =
    fixed("time", nullable, ColumnKind.Time, _ == ColumnKind.Time, writeTime, readTime)

  def uuid(nullable: Boolean): ColumnCodec =
    fixed("uuid", nullable, ColumnKind.Uuid, _ == ColumnKind.Uuid, writeUuid, readUuid)

  def binary(nullable: Boolean): ColumnCodec =
    fixed("binary", nullable, ColumnKind.Binary, _ == ColumnKind.Binary, writeBinary, readBinary)

  def optional(inner: ColumnCodec): ColumnCodec =
    val shown = if inner.supported then s"Option[${inner.typeName}]" else inner.typeName
    new ColumnCodec(
      shown,
      nullable = true,
      inner.supported,
      inner.accepts,
      (field, values) => inner.kindFor(field, optionValues(values)),
      (field, value, kind) => optionCell(inner, field, value, kind),
      (field, cell) =>
        cell match
          case Cell.Null => None
          case other => Some(inner.read(field, other)),
    )

  def unsupported(typeName: String): ColumnCodec =
    new ColumnCodec(
      typeName,
      nullable = false,
      supported = false,
      _ => false,
      (field, _) => RecordValues.unsupportedType(field, typeName),
      (field, _, _) => RecordValues.unsupportedType(field, typeName),
      (field, _) => RecordValues.unsupportedType(field, typeName),
    )

  def dataset(
      names: Vector[String],
      codecs: Vector[ColumnCodec],
      extracted: Vector[Vector[Object]],
  ): (Vector[ColumnField], Dataset[Row]) =
    if names.isEmpty then RecordValues.needsField("a record")
    val built = names.zip(codecs).zipWithIndex.map { case ((name, codec), ordinal) =>
      if !codec.supported then RecordValues.unsupportedType(name, codec.typeName)
      val columnValues = extracted.map { row =>
        row.lift(ordinal).getOrElse(RecordValues.missing(name))
      }
      val kind = codec.kindFor(name, columnValues)
      val cells = columnValues.map(value => codec.cell(name, value, kind))
      val field = ColumnField(name, kind)
      (field, ColumnPlans.ofCells(field, cells))
    }
    val fields = built.map(_._1)
    val columns = built.map(_._2)
    (fields, Dataset.fromColumns(columns))

  def align(
      names: Vector[String],
      codecs: Vector[ColumnCodec],
      fields: Vector[ColumnField],
  ): Vector[Int] =
    if names.isEmpty then RecordValues.needsField("a record")
    names.zip(codecs).map { (name, codec) =>
      if !codec.supported then RecordValues.unsupportedType(name, codec.typeName)
      val hits = fields.zipWithIndex.filter((field, _) => field.name == name)
      if hits.isEmpty then RecordValues.missing(name)
      else if hits.sizeIs > 1 then RecordValues.duplicated(name)
      else
        val (field, index) = hits.lift(0).getOrElse(RecordValues.missing(name))
        if codec.accepts(field.kind) then index
        else RecordValues.kindMismatch(name, field.kind, codec.typeName)
    }

  /** The name, codec, and source index of one field, precomputed once per `read`. */
  def bindings(
      names: Vector[String],
      codecs: Vector[ColumnCodec],
      indexes: Vector[Int],
  ): Array[(String, ColumnCodec, Int)] =
    names
      .zip(codecs)
      .zip(indexes)
      .map { case ((name, codec), index) => (name, codec, index) }
      .toArray

  @SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.SeqApply"))
  def arguments(
      bindings: Array[(String, ColumnCodec, Int)],
      cells: Vector[Cell],
  ): Array[Object] =
    // Bound check once per row, outside the read loop: a short row names the first missing
    // field instead of throwing a bare index error.
    var maxIndex = -1
    var minIndex = 0
    var scan = 0
    while scan < bindings.length do
      val index = bindings(scan)._3
      if (index > maxIndex) then maxIndex = index
      if (index < minIndex) then minIndex = index
      scan += 1
    if (cells.length <= maxIndex || minIndex < 0) then
      var ordinal = 0
      while ordinal < bindings.length do
        val (name, _, index) = bindings(ordinal)
        if (index < 0 || index >= cells.length) then RecordValues.missing(name)
        ordinal += 1
    val args = new Array[Object](bindings.length)
    var ordinal = 0
    while ordinal < bindings.length do
      val (name, codec, index) = bindings(ordinal)
      args(ordinal) = codec.read(name, cells(index))
      ordinal += 1
    args

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def fixed(
      typeName: String,
      nullable: Boolean,
      kind: ColumnKind,
      accept: ColumnKind => Boolean,
      write: (String, Object) => Cell,
      present: (String, Cell) => Object,
  ): ColumnCodec =
    new ColumnCodec(
      typeName,
      nullable,
      supported = true,
      accept,
      (_, _) => kind,
      (field, value, _) =>
        if value == null then nullCell(nullable, field) else write(field, value),
      (field, cell) =>
        cell match
          case Cell.Null => nullRead(nullable, field)
          case other => present(field, other),
    )

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def nullCell(nullable: Boolean, field: String): Cell =
    if nullable then Cell.Null else RecordValues.nullField(field)

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def nullRead(nullable: Boolean, field: String): Object =
    if nullable then null else RecordValues.nullField(field)

  private def writeInt(field: String, value: Object): Cell = value match
    case number: java.lang.Integer => Cell.Int32(number.intValue())
    case _ => RecordValues.user(field, s"is ${value.getClass.getName}, expected int")

  private def readInt(field: String, cell: Cell): Object = cell match
    case Cell.Int32(value) => java.lang.Integer.valueOf(value)
    case _ => RecordValues.user(field, "is not an int")

  private def writeLong(field: String, value: Object): Cell = value match
    case number: java.lang.Long => Cell.Int64(number.longValue())
    case _ => RecordValues.user(field, s"is ${value.getClass.getName}, expected long")

  private def readLong(field: String, cell: Cell): Object = cell match
    case Cell.Int64(value) => java.lang.Long.valueOf(value)
    case _ => RecordValues.user(field, "is not a long")

  private def writeFloat(field: String, value: Object): Cell = value match
    case number: java.lang.Float => Cell.Float32(number.floatValue())
    case _ => RecordValues.user(field, s"is ${value.getClass.getName}, expected float")

  private def readFloat(field: String, cell: Cell): Object = cell match
    case Cell.Float32(value) => java.lang.Float.valueOf(value)
    case _ => RecordValues.user(field, "is not a float")

  private def writeDouble(field: String, value: Object): Cell = value match
    case number: java.lang.Double => Cell.Float64(number.doubleValue())
    case _ => RecordValues.user(field, s"is ${value.getClass.getName}, expected double")

  private def readDouble(field: String, cell: Cell): Object = cell match
    case Cell.Float64(value) => java.lang.Double.valueOf(value)
    case _ => RecordValues.user(field, "is not a double")

  private def writeBool(field: String, value: Object): Cell = value match
    case flag: java.lang.Boolean => Cell.Bool(flag.booleanValue())
    case _ => RecordValues.user(field, s"is ${value.getClass.getName}, expected boolean")

  private def readBool(field: String, cell: Cell): Object = cell match
    case Cell.Bool(value) => java.lang.Boolean.valueOf(value)
    case _ => RecordValues.user(field, "is not a boolean")

  private def writeString(field: String, value: Object): Cell = value match
    case text: String => Cell.Utf8(text)
    case _ => RecordValues.user(field, s"is ${value.getClass.getName}, expected string")

  private def readString(field: String, cell: Cell): Object = cell match
    case Cell.Utf8(value) => value
    case _ => RecordValues.user(field, "is not a string")

  private def writeDate(field: String, value: Object): Cell = value match
    case day: java.time.LocalDate => Cell.Date(RecordValues.dateDays(field, day))
    case _ => RecordValues.user(field, s"is ${value.getClass.getName}, expected date")

  private def readDate(field: String, cell: Cell): Object = RecordValues.readDate(field, cell)

  private def writeInstant(field: String, value: Object): Cell = value match
    case moment: java.time.Instant => Cell.Timestamp(RecordValues.fromInstant(field, moment))
    case _ => RecordValues.user(field, s"is ${value.getClass.getName}, expected timestamp")

  private def readInstant(field: String, cell: Cell): Object =
    RecordValues.readInstant(field, cell)

  private def writeLocalDateTime(field: String, value: Object): Cell = value match
    case moment: java.time.LocalDateTime =>
      Cell.Timestamp(RecordValues.fromLocalDateTime(field, moment))
    case _ => RecordValues.user(field, s"is ${value.getClass.getName}, expected timestamp")

  private def readLocalDateTime(field: String, cell: Cell): Object =
    RecordValues.readLocalDateTime(field, cell)

  private def writeTime(field: String, value: Object): Cell = value match
    case clock: java.time.LocalTime => Cell.Time(RecordValues.timeMicros(field, clock))
    case _ => RecordValues.user(field, s"is ${value.getClass.getName}, expected time")

  private def readTime(field: String, cell: Cell): Object = RecordValues.readTime(field, cell)

  private def writeUuid(field: String, value: Object): Cell = value match
    case id: java.util.UUID => Cell.Uuid(id.getMostSignificantBits, id.getLeastSignificantBits)
    case _ => RecordValues.user(field, s"is ${value.getClass.getName}, expected uuid")

  private def readUuid(field: String, cell: Cell): Object = cell match
    case Cell.Uuid(msb, lsb) => new java.util.UUID(msb, lsb)
    case _ => RecordValues.user(field, "is not a uuid")

  private def writeBinary(field: String, value: Object): Cell =
    if value.getClass != classOf[Array[Byte]] then
      RecordValues.user(field, s"is ${value.getClass.getName}, expected binary")
    else Cell.Binary(BinaryBytes(binaryBytes(value)))

  private def readBinary(field: String, cell: Cell): Object = cell match
    case Cell.Binary(value) => value.toArray
    case _ => RecordValues.user(field, "is not a binary")

  // `byte[]` is erased. The class test in [[writeBinary]] is the boundary.
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def binaryBytes(value: Object): Array[Byte] =
    value.asInstanceOf[Array[Byte]]

  private def requireDecimal(field: String, value: Object): java.math.BigDecimal =
    value match
      case number: java.math.BigDecimal => number
      case _ =>
        RecordValues.user(field, s"is ${value.getClass.getName}, expected decimal")

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def decimals(field: String, values: Iterable[Object]): Vector[java.math.BigDecimal] =
    values.iterator.flatMap { value =>
      if value == null then None
      else
        value match
          case number: java.math.BigDecimal => Some(number)
          case _ =>
            RecordValues.user(field, s"is ${value.getClass.getName}, expected decimal")
    }.toVector

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def javaDecimal(field: String, value: Object): Object =
    if value == null then null
    else
      value match
        case number: scala.math.BigDecimal => number.bigDecimal
        case _ =>
          RecordValues.user(field, s"is ${value.getClass.getName}, expected decimal")

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Any",
    ),
  )
  private def optionValues(values: Iterable[Object]): Iterable[Object] =
    // `Some` payloads are `Any` because that is what `Option` stores.
    values.flatMap {
      case null => None
      case None => None
      case Some(present) =>
        if present == null then None else Some(present.asInstanceOf[Object])
      case other => Some(other)
    }

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Any",
    ),
  )
  private def optionCell(
      inner: ColumnCodec,
      field: String,
      value: Object,
      kind: ColumnKind,
  ): Cell =
    // A case-class `Option` element arrives as `Some` or `None`.
    value match
      case null => RecordValues.nullField(field)
      case None => Cell.Null
      case Some(present) => inner.cell(field, present.asInstanceOf[Object], kind)
      case _ =>
        RecordValues.user(field, s"is ${value.getClass.getName}, expected ${inner.typeName}")
