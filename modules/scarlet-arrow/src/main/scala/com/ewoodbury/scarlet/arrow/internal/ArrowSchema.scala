package com.ewoodbury.scarlet.arrow.internal

/** One Arrow field: a name, a nullability flag, a type with its children, and its dictionary. */
private[arrow] final case class ArrowField(
    name: String,
    nullable: Boolean,
    typ: ArrowType,
    dictionary: Option[DictionaryEncoding] = None,
)

/** A dictionary encoding: the dictionary id, the index bit width, and whether it is ordered. */
private[arrow] final case class DictionaryEncoding(id: Long, indexBitWidth: Int, ordered: Boolean)

/** The Arrow types the reader understands, with the scalar detail a buffer needs. */
private[arrow] sealed trait ArrowType:
  def label: String

private[arrow] object ArrowType:
  case object Null extends ArrowType:
    def label: String = "Null"
  case class Int(bitWidth: scala.Int, signed: Boolean) extends ArrowType:
    def label: String = s"${if signed then "Int" else "Uint"}$bitWidth"
  case class FloatingPoint(precision: scala.Int) extends ArrowType:
    def label: String = precision match
      case 0 => "Float16"
      case 1 => "Float32"
      case 2 => "Float64"
      case other => s"FloatingPoint($other)"
  case object Binary extends ArrowType:
    def label: String = "Binary"
  case object Bool extends ArrowType:
    def label: String = "Bool"
  case object Utf8 extends ArrowType:
    def label: String = "Utf8"
  case object LargeBinary extends ArrowType:
    def label: String = "LargeBinary"
  case object LargeUtf8 extends ArrowType:
    def label: String = "LargeUtf8"
  case class FixedSizeBinary(byteWidth: scala.Int) extends ArrowType:
    def label: String = s"FixedSizeBinary($byteWidth)"
  case class Decimal(precision: scala.Int, scale: scala.Int, bitWidth: scala.Int)
      extends ArrowType:
    def label: String = s"Decimal${bitWidth / 8}($precision,$scale)"
  case class Date(unit: scala.Int) extends ArrowType:
    def label: String = unit match
      case 0 => "Date32"
      case 1 => "Date64"
      case other => s"Date($other)"
  case class Time(unit: scala.Int, bitWidth: scala.Int) extends ArrowType:
    def label: String = s"Time${bitWidth}(${TimeUnit.label(unit)})"
  case class Timestamp(unit: scala.Int, timezone: Option[String]) extends ArrowType:
    def label: String =
      val base = s"Timestamp(${TimeUnit.label(unit)})"
      timezone.fold(base)(zone => s"$base[$zone]")
  case object ListType extends ArrowType:
    def label: String = "List"
  case object LargeListType extends ArrowType:
    def label: String = "LargeList"
  case object StructType extends ArrowType:
    def label: String = "Struct"
  case class Duration(unit: scala.Int) extends ArrowType:
    def label: String = s"Duration(${TimeUnit.label(unit)})"
  case class Unsupported(name: String) extends ArrowType:
    def label: String = name

private[arrow] object TimeUnit:
  def label(unit: Int): String = unit match
    case 0 => "s"
    case 1 => "ms"
    case 2 => "us"
    case 3 => "ns"
    case other => s"unit($other)"

  def scale(unit: Int): Option[Long] = unit match
    case 0 => Some(1_000_000L)
    case 1 => Some(1_000L)
    case 2 => Some(1L)
    case _ => None

private[arrow] object ArrowSchema:

  /** The `fields` vector of a Schema table. */
  def fields(schema: Table): Vector[ArrowField] =
    schema
      .vectorLength(0)
      .fold(Vector.empty[ArrowField])(count =>
        (0 until count).map(index => field(schema.vectorTable(0, index))).toVector,
      )

  def field(table: Table): ArrowField =
    val name = table.string(0).getOrElse(throw new ArrowFailure("Arrow Field without a name"))
    val nullable = table.byte(1).fold(true)(_ != 0)
    val typ = table.ubyte(2).fold(ArrowType.Unsupported("NONE"))(typeOf(_, table.table(3)))
    ArrowField(name, nullable, typ, dictionaryOf(table))

  private def typeOf(tag: Int, typ: Option[Table]): ArrowType =
    typ match
      case None => ArrowType.Unsupported(s"Type tag $tag without a table")
      case Some(t) =>
        tag match
          case 1 => ArrowType.Null
          case 2 =>
            val width = t.int(0).getOrElse(throw new ArrowFailure("Int type without bitWidth"))
            val signed = t.byte(1).fold(true)(_ != 0)
            ArrowType.Int(width, signed)
          case 3 =>
            ArrowType.FloatingPoint(
              t.ubyte(0).getOrElse(throw new ArrowFailure("FloatingPoint without precision")),
            )
          case 4 => ArrowType.Binary
          case 5 => ArrowType.Utf8
          case 6 =>
            ArrowType.FixedSizeBinary(
              t.int(0).getOrElse(throw new ArrowFailure("FixedSizeBinary without byteWidth")),
            )
          case 7 =>
            ArrowType.Decimal(
              t.int(0).getOrElse(throw new ArrowFailure("Decimal without precision")),
              t.int(1).getOrElse(throw new ArrowFailure("Decimal without scale")),
              t.int(2).getOrElse(throw new ArrowFailure("Decimal without bitWidth")),
            )
          case 8 =>
            ArrowType.Date(t.ubyte(0).getOrElse(throw new ArrowFailure("Date without unit")))
          case 9 =>
            ArrowType.Time(
              t.ubyte(0).getOrElse(throw new ArrowFailure("Time without unit")),
              t.int(1).getOrElse(throw new ArrowFailure("Time without bitWidth")),
            )
          case 10 =>
            ArrowType.Timestamp(
              t.ubyte(0).getOrElse(throw new ArrowFailure("Timestamp without unit")),
              t.string(1),
            )
          case 11 => ArrowType.Unsupported("Interval")
          case 12 => ArrowType.ListType
          case 13 => ArrowType.StructType
          case 14 => ArrowType.Unsupported("Union")
          case 15 => ArrowType.Unsupported("FixedSizeList")
          case 16 => ArrowType.Unsupported("Map")
          case 17 =>
            ArrowType.Duration(
              t.ubyte(0).getOrElse(throw new ArrowFailure("Duration without unit")),
            )
          case 18 => ArrowType.LargeBinary
          case 19 => ArrowType.LargeUtf8
          case 20 => ArrowType.LargeListType
          case 21 => ArrowType.Unsupported("RunEndEncoded")
          case 22 => ArrowType.Unsupported("BinaryView")
          case 23 => ArrowType.Unsupported("Utf8View")
          case 24 => ArrowType.Bool
          case other => ArrowType.Unsupported(s"Type tag $other")

  /** The dictionary encoding of a field, when it is dictionary-encoded. */
  def dictionaryOf(field: Table): Option[DictionaryEncoding] =
    field.table(6).map { dict =>
      DictionaryEncoding(
        dict.long(0).getOrElse(throw new ArrowFailure("DictionaryEncoding without id")),
        dict
          .table(1)
          .flatMap(_.int(0))
          .getOrElse(throw new ArrowFailure("DictionaryEncoding without indexType bitWidth")),
        dict.byte(2).fold(false)(_ != 0),
      )
    }
