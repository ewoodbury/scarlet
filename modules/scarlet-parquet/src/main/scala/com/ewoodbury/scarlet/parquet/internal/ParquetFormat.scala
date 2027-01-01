package com.ewoodbury.scarlet.parquet.internal

import com.ewoodbury.scarlet.core.ColumnKind

import ParquetFormat.*

/**
 * The Parquet enum values this module reads and writes, and the mapping between [[ColumnKind]] and
 * the physical/logical type pair. The writer emits one data page per column per row group,
 * PLAIN-encoded and optionally compressed (Uncompressed, Snappy, or Zstd), with all columns
 * OPTIONAL so nulls ride definition levels.
 */
private[parquet] object ParquetFormat:

  // Physical types (the format's Type enum).
  final val TypeBoolean: Int = 0
  final val TypeInt32: Int = 1
  final val TypeInt64: Int = 2
  final val TypeInt96: Int = 3
  final val TypeFloat: Int = 4
  final val TypeDouble: Int = 5
  final val TypeByteArray: Int = 6
  final val TypeFixed: Int = 7

  // Encodings (the format's Encoding enum).
  final val Plain: Int = 0
  final val PlainDictionary: Int = 2
  final val Rle: Int = 3
  final val BitPacked: Int = 4
  final val DeltaBinaryPacked: Int = 5
  final val DeltaLengthByteArray: Int = 6
  final val DeltaByteArray: Int = 7
  final val RleDictionary: Int = 8
  final val ByteStreamSplit: Int = 9

  /** The Parquet Encoding name, for clear refusals. */
  def encodingName(encoding: Int): String = encoding match
    case Plain => "PLAIN"
    case PlainDictionary => "PLAIN_DICTIONARY"
    case Rle => "RLE"
    case BitPacked => "BIT_PACKED"
    case DeltaBinaryPacked => "DELTA_BINARY_PACKED"
    case DeltaLengthByteArray => "DELTA_LENGTH_BYTE_ARRAY"
    case DeltaByteArray => "DELTA_BYTE_ARRAY"
    case RleDictionary => "RLE_DICTIONARY"
    case ByteStreamSplit => "BYTE_STREAM_SPLIT"
    case other => s"encoding $other"

  // Compression codecs this module reads and writes.
  final val Uncompressed: Int = 0
  final val Snappy: Int = 1
  final val Gzip: Int = 2
  final val Zstd: Int = 6

  /** The Parquet CompressionCodec name, for clear refusals. */
  def codecName(codec: Int): String = codec match
    case Uncompressed => "UNCOMPRESSED"
    case Snappy => "SNAPPY"
    case Gzip => "GZIP"
    case 3 => "LZO"
    case 4 => "BROTLI"
    case 5 => "LZ4"
    case Zstd => "ZSTD"
    case 7 => "LZ4_RAW"
    case other => s"codec id $other"

  // Page types.
  final val DataPage: Int = 0
  final val IndexPage: Int = 1
  final val DictionaryPage: Int = 2
  final val DataPageV2: Int = 3

  // Converted types this module maps.
  final val ConvertedUtf8: Int = 0
  final val ConvertedMap: Int = 1
  final val ConvertedList: Int = 3
  final val ConvertedEnum: Int = 4
  final val ConvertedDecimal: Int = 5

  // Converted integer types: files from DuckDB and the Java writer annotate integer columns with
  // these; they agree with the physical type, so the kind mapping stays the same.
  final val ConvertedInt8: Int = 15
  final val ConvertedInt16: Int = 16
  final val ConvertedInt32: Int = 17
  final val ConvertedInt64: Int = 18

  // How often a schema element may appear.
  final val RepetitionRequired: Int = 0
  final val RepetitionOptional: Int = 1
  final val RepetitionRepeated: Int = 2

  // Converted types for the temporal kinds this module maps: DATE rides INT32 days and TIMESTAMP
  // rides INT64 micros, MILLIS an exact x1000 away from the micros the wide kind stores.
  final val ConvertedDate: Int = 6
  final val ConvertedTimeMillis: Int = 7
  final val ConvertedTimeMicros: Int = 8
  final val ConvertedTimestampMillis: Int = 9
  final val ConvertedTimestampMicros: Int = 10

  // LogicalType union member ids this module maps (field 10 of a SchemaElement). A flat ENUM
  // leaf carries UTF-8 bytes like STRING, so it maps to Utf8 as well.
  final val LogicalString: Int = 1
  final val LogicalMap: Int = 2
  final val LogicalList: Int = 3
  final val LogicalEnum: Int = 4
  final val LogicalDecimal: Int = 5
  final val LogicalDate: Int = 6
  final val LogicalTime: Int = 7
  final val LogicalTimestamp: Int = 8
  // The member of the format's TimeUnit union.
  final val TimeUnitMicros: Int = 2
  final val LogicalInteger: Int = 10
  final val LogicalUuid: Int = 14

  // The TIMESTAMP logical type's unit (the TimeUnit enum inside the logical annotation).
  final val UnitMillis: Int = 0
  final val UnitMicros: Int = 1
  final val UnitNanos: Int = 2

  /**
   * The physical type a decimal of the given precision rides on. The format allows INT64 up to 18
   * digits; a longer decimal is written as 16 bytes and read back as a wide decimal.
   */
  def decimalPhysical(precision: Int): Int =
    if precision <= 9 then TypeInt32 else if precision <= 18 then TypeInt64 else TypeFixed

  /** The FIXED byte length a two's-complement unscaled decimal of the precision needs. */
  def decimalBytes(precision: Int): Int =
    val limit = java.math.BigInteger.TEN.pow(precision).subtract(java.math.BigInteger.ONE)
    (limit.bitLength() + 8) / 8

/**
 * One leaf of a file's flattened schema, as far as this module maps it: the physical type, the
 * nullability, and the decimal, UTF8, or temporal annotations. [[kind]] is the declared-side check
 * the reader runs against the schema the caller passed; [[timestampMillis]] tells the buffer
 * whether an INT64 TIMESTAMP leaf needs the exact x1000 to micros.
 */
private[parquet] final case class LeafSchema(
    name: String,
    physical: Int,
    optional: Boolean,
    typeLength: Option[Int],
    converted: Option[Int],
    logical: Option[Int],
    decimalPrecision: Option[Int],
    decimalScale: Option[Int],
    timestampUnit: Option[Int],
    refused: Option[String] = None,
    stored: StoredForm = StoredForm.AsIs,
    shape: Option[NestedShape] = None,
):

  /** The wide kind this leaf carries. A leaf that cannot be read has the reason as its kind. */
  lazy val kind: ColumnKind =
    (shape, refused) match
      case (Some(nested), _) => nested.kind
      case (_, Some(reason)) => ColumnKind.Unsupported(reason)
      case _ =>
        try mapped
        catch case error: IllegalArgumentException => ColumnKind.Unsupported(error.getMessage)

  private def mapped: ColumnKind =
    (physical, converted, logical) match
      case (TypeBoolean, _, _) => ColumnKind.Bool
      case (TypeInt32, Some(ConvertedDate), _) | (TypeInt32, _, Some(LogicalDate)) =>
        ColumnKind.Date
      case (TypeInt32, Some(ConvertedTimeMillis), _) => ColumnKind.Time
      case (TypeInt64, Some(ConvertedTimeMicros), _) => ColumnKind.Time
      case (_, Some(ConvertedTimeMillis | ConvertedTimeMicros), _) =>
        throw refusal(
          s"column '$name' is a TIME on physical type $physical, which is not a TIME width",
        )
      case (_, _, Some(LogicalTime)) =>
        if timestampUnit.contains(UnitNanos) then
          throw refusal(s"column '$name' is a TIME(NANOS), which this reader does not map")
        else
          (physical, timestampUnit) match
            case (TypeInt32, Some(UnitMillis)) | (TypeInt64, Some(UnitMicros)) =>
              ColumnKind.Time
            case _ =>
              throw refusal(
                s"column '$name' is a TIME without a readable unit, which this reader does not map",
              )
      case (TypeInt64, Some(ConvertedTimestampMicros), _) |
          (TypeInt64, Some(ConvertedTimestampMillis), _) =>
        ColumnKind.Timestamp
      case (TypeInt64, _, Some(LogicalTimestamp)) =>
        timestampUnit match
          case Some(UnitMicros) | Some(UnitMillis) => ColumnKind.Timestamp
          case Some(UnitNanos) =>
            throw refusal(s"column '$name' is a TIMESTAMP(NANOS), which this reader does not map")
          case _ =>
            throw refusal(
              s"column '$name' is a TIMESTAMP without a readable unit, which this reader does not map",
            )
      case (
            TypeInt32,
            None | Some(ConvertedInt8 | ConvertedInt16 | ConvertedInt32),
            None | Some(LogicalInteger),
          ) =>
        ColumnKind.Int32
      case (TypeInt64, None | Some(ConvertedInt64), None | Some(LogicalInteger)) =>
        ColumnKind.Int64
      case (TypeFloat, _, _) => ColumnKind.Float32
      case (TypeDouble, _, _) => ColumnKind.Float64
      case (TypeByteArray, Some(ConvertedUtf8 | ConvertedEnum), _) => ColumnKind.Utf8
      case (TypeByteArray, _, Some(LogicalString | LogicalEnum)) => ColumnKind.Utf8
      case (TypeInt32, Some(ConvertedDecimal), _) | (TypeInt64, Some(ConvertedDecimal), _) |
          (TypeFixed, Some(ConvertedDecimal), _) =>
        decimal(name, physical, typeLength)
      case (TypeInt32, _, Some(LogicalDecimal)) | (TypeInt64, _, Some(LogicalDecimal)) |
          (TypeFixed, _, Some(LogicalDecimal)) =>
        decimal(name, physical, typeLength)
      case (TypeFixed, None, None) if typeLength.contains(16) => ColumnKind.Uuid
      case (TypeFixed, _, Some(LogicalUuid)) if typeLength.contains(16) => ColumnKind.Uuid
      case (TypeFixed, _, _) =>
        throw refusal(s"column '$name' is FIXED_LEN_BYTE_ARRAY without a decimal annotation")
      case (TypeByteArray, None, None) => ColumnKind.Binary
      case (TypeByteArray, _, _) =>
        throw refusal(s"column '$name' is BYTE_ARRAY without a UTF8 annotation")
      case (TypeInt96, _, _) =>
        throw refusal(s"column '$name' is the deprecated INT96 type")
      case _ => throw refusal(s"column '$name' has unsupported type $physical")

  /**
   * True when an INT64 TIMESTAMP leaf carries milliseconds and needs the exact x1000 to reach the
   * micros the wide kind stores. A converted annotation decides first; a logical one decides by
   * its unit. Only queried on a leaf whose [[kind]] is Timestamp.
   */
  def timestampMillis: Boolean = converted match
    case Some(ConvertedTimestampMillis) => true
    case Some(ConvertedTimestampMicros) => false
    case _ => logical.contains(LogicalTimestamp) && timestampUnit.contains(UnitMillis)

  /**
   * True when a TIME leaf carries milliseconds and needs the exact x1000 to reach the micros the
   * wide kind stores. Only queried on a leaf whose [[kind]] is Time.
   */
  def timeMillis: Boolean = converted match
    case Some(ConvertedTimeMillis) => true
    case Some(ConvertedTimeMicros) => false
    case _ => logical.contains(LogicalTime) && timestampUnit.contains(UnitMillis)

  private def decimal(column: String, physical: Int, length: Option[Int]): ColumnKind.Decimal =
    val precision = decimalPrecision.getOrElse(
      throw refusal(s"column '$column' is a decimal without a precision"),
    )
    val scale = decimalScale.getOrElse(
      throw refusal(s"column '$column' is a decimal without a scale"),
    )
    require(
      precision > 0 && scale >= 0 && scale <= precision,
      s"column '$column' has an invalid decimal precision $precision and scale $scale",
    )
    physical match
      case TypeInt32 =>
        require(precision <= 9, s"column '$column' is an INT32 decimal above precision 9")
      case TypeInt64 =>
        require(precision <= 18, s"column '$column' is an INT64 decimal above precision 18")
      case TypeFixed =>
        require(
          precision <= 38,
          s"column '$column' is a FIXED decimal of precision $precision, above the reader's " +
            "38-digit range",
        )
        val needed = ParquetFormat.decimalBytes(precision)
        val limit = if precision <= 18 then 8 else 16
        length.foreach { givenLength =>
          require(
            givenLength >= needed && givenLength <= limit,
            s"column '$column' is a FIXED decimal of length $givenLength, precision $precision needs $needed to $limit bytes",
          )
        }
      case _ =>
        throw refusal(s"column '$column' is a decimal on unsupported physical type $physical")
    ColumnKind.Decimal(precision, scale)

  private def refusal(reason: String): IllegalArgumentException =
    new IllegalArgumentException(reason)
