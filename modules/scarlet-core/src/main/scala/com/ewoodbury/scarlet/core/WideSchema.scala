package com.ewoodbury.scarlet.core

import com.ewoodbury.scarlet.core.internal.DecimalRules

/**
 * Schema of one wide row.
 *
 * A wide row is an ordered list of columns. Each column has a name and one kind that already
 * exists. The name is for the job and for error text. Kernels address columns by ordinal.
 *
 * A compare is a closed set: a numeric column against a constant of the same kind, equality on a
 * bool, a decimal against a decimal constant, or a string column against a string literal. String
 * order is by Unicode code point. `LIKE` uses `%` and `_` and is case sensitive. Scales align by
 * an exact power of ten. A null does not pass, except inequality with false on a non-bool column,
 * which keeps the null. A Float32 column compares with a Float32 literal, and equality also
 * accepts a list of them. A NaN does not pass an ordered compare or an equality compare. A null
 * string literal is refused. Equality against a list of the same kind keeps a present value that
 * the list contains. A null literal is omitted, and it does not change the other literals. `Date`
 * stores days since 1970-01-01. `Timestamp` stores microseconds since 1970-01-01T00:00:00 and has
 * no zone. `Time` stores microseconds since midnight. `Binary` stores an immutable run of bytes
 * and `Uuid` stores the two longs of a UUID; both only compare for equality and membership in a
 * list of their own kind. Ordering, sort, and group or join keys refuse both by name.
 *
 * `Unsupported` is a column of a file that Scarlet cannot read, with the reason. A query that does
 * not use the column runs. A query that uses it fails with the reason.
 *
 * `Struct`, `List` and `Map` are nested columns. Any value in them can be null, except a map key.
 * They can be read, filtered by other columns, and returned.
 */
enum ColumnKind:
  case Int32, Int64, Float64, Bool, Utf8, Float32, Date, Timestamp, Time, Binary, Uuid
  case Decimal(precision: Int, scale: Int)
  case Unsupported(reason: String)
  case Struct(fields: Vector[ColumnField])
  case List(element: ColumnKind)
  case Map(key: ColumnKind, value: ColumnKind)

  /**
   * Kind name for mismatch text. A decimal's precision and scale sit behind a comma and a space,
   * so a file and a schema name the same kind the same way.
   */
  private[scarlet] def label: String = this match
    case Int32 => "Int32"
    case Int64 => "Int64"
    case Float64 => "Float64"
    case Float32 => "Float32"
    case Bool => "Bool"
    case Utf8 => "Utf8"
    case Date => "Date"
    case Timestamp => "Timestamp"
    case Time => "Time"
    case Binary => "Binary"
    case Uuid => "Uuid"
    case Decimal(precision, scale) => s"Decimal($precision, $scale)"
    case Unsupported(_) => "Unsupported"
    case Struct(fields) =>
      fields.map(field => s"${field.name}: ${field.kind.label}").mkString("Struct(", ", ", ")")
    case List(element) => s"List(${element.label})"
    case Map(key, value) => s"Map(${key.label}, ${value.label})"

  // Messages show kinds, and the fields of a struct are unreadable in the generated text.
  override def toString: String = this match
    case Decimal(precision, scale) => s"Decimal($precision,$scale)"
    case Unsupported(reason) => s"Unsupported($reason)"
    case other => other.label

object ColumnKind:
  private[scarlet] type Nested = ColumnKind.Struct | ColumnKind.List | ColumnKind.Map

final case class ColumnField(name: String, kind: ColumnKind):
  require(name.nonEmpty, "column name must not be empty")
  kind match
    case ColumnKind.Decimal(precision, scale) => DecimalRules.check(precision, scale)
    case _ => ()

enum Cell:
  case Int32(value: Int)
  case Int64(value: Long)
  case Float64(value: Double)
  case Bool(value: Boolean)
  case Utf8(value: String)
  case Float32(value: Float)
  case Date(days: Int)
  case Timestamp(micros: Long)
  case Time(micros: Long)
  case Binary(value: BinaryBytes)
  case Uuid(msb: Long, lsb: Long)
  case Decimal(precision: Int, scale: Int, value: Long)

  /**
   * A decimal result whose unscaled `value` has 19 through 38 digits. Only a sum, and an
   * expression over one, has it. A value of at most 18 digits is always a [[Decimal]], also when
   * its column holds longer values, so each value has one form.
   */
  case WideDecimal(precision: Int, scale: Int, value: java.math.BigInteger)

  /** The fields of a struct, in their order. */
  case Struct(row: Row)

  /** The values of a list, in their order. */
  case List(values: Vector[Cell])

  /** The keys and values of a map, in the order of the file. A key is never [[Null]]. */
  case Map(entries: Vector[(Cell, Cell)])
  case Null

final case class Row(fields: Vector[ColumnField], cells: Vector[Cell])
