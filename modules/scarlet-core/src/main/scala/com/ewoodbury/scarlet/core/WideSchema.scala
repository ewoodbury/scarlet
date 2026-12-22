package com.ewoodbury.scarlet.core

/**
 * Schema of one wide row.
 *
 * A wide row is an ordered list of columns. Each column has a name and one kind that already
 * exists. The name is for the job and for error text. Kernels address columns by ordinal. There is
 * no nested row and no array column.
 *
 * A compare is a closed set: a numeric column against a constant of the same kind, equality on a
 * bool, a decimal against a decimal constant, or a string column against a string literal. String
 * order is JVM `compareTo`. `LIKE` uses `%` and `_` and is case sensitive. Scales align by an
 * exact power of ten. A null does not pass, except inequality with false on a non-bool column,
 * which keeps the null. A Float32 column compares with a Float32 literal, and equality also
 * accepts a list of them. A NaN does not pass an ordered compare or an equality compare. A null
 * string literal is refused. Equality against a list of the same kind keeps a present value that
 * the list contains. A null literal is omitted, and it does not change the other literals. `Date`
 * stores days since 1970-01-01. `Timestamp` stores microseconds since 1970-01-01T00:00:00 and has
 * no zone. `Time` stores microseconds since midnight. `Binary` stores an immutable run of bytes
 * and `Uuid` stores the two longs of a UUID; both only compare for equality and membership in a
 * list of their own kind. Ordering, sort, and group or join keys refuse both by name.
 */
enum ColumnKind:
  case Int32, Int64, Float64, Bool, Utf8, Float32, Date, Timestamp, Time, Binary, Uuid
  case Decimal(precision: Int, scale: Int)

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

final case class ColumnField(name: String, kind: ColumnKind):
  require(name.nonEmpty, "column name must not be empty")
  kind match
    case ColumnKind.Decimal(precision, scale) => DecimalRules.check(precision, scale)
    case _ => ()

private[scarlet] enum CompareOp:
  case Gt, Ge, Lt, Le, Eq, Ne, Like, Unlike

private[scarlet] object CompareOp:

  /** True when `order` is a numeric comparison. A pattern has no order. */
  def signed(op: CompareOp, order: Int): Boolean = op match
    case Gt => order > 0
    case Ge => order >= 0
    case Lt => order < 0
    case Le => order <= 0
    case Eq => order == 0
    case Ne => order != 0
    case Like | Unlike =>
      throw new IllegalArgumentException("a pattern is not ordered")

  /** [[TextRule]] order, or a [[LikeMatch]]. `"é"` and `"e\u0301"` stay different. */
  def text(op: CompareOp, value: String, constant: String): Boolean = op match
    case Gt => TextRule.compare(value, constant) > 0
    case Ge => TextRule.compare(value, constant) >= 0
    case Lt => TextRule.compare(value, constant) < 0
    case Le => TextRule.compare(value, constant) <= 0
    case Eq => value == constant
    case Ne => value != constant
    case Like => LikeMatch.matches(value, constant)
    case Unlike => !LikeMatch.matches(value, constant)

private[scarlet] enum ColumnLiteral:
  case Int32(value: Int)
  case Int64(value: Long)
  case Float64(value: Double)
  case Float32(value: Float)
  case Bool(value: Boolean)
  case Decimal(precision: Int, scale: Int, value: Long)
  case Utf8(value: String)
  case Date(days: Int)
  case Timestamp(micros: Long)
  case Time(micros: Long)
  case Int32s(values: Vector[Int])
  case Int64s(values: Vector[Long])
  case Float64s(values: Vector[Double])
  case Float32s(values: Vector[Float])
  case Bools(values: Vector[Boolean])
  case Utf8s(values: Vector[String])
  case Dates(values: Vector[Int])
  case Timestamps(values: Vector[Long])
  case Times(values: Vector[Long])
  case Binary(value: BinaryBytes)
  case Uuid(msb: Long, lsb: Long)
  case Binaries(values: Vector[BinaryBytes])
  case Uuids(msbs: Vector[Long], lssbs: Vector[Long])
  case Decimals(precision: Int, scale: Int, values: Vector[Long])

  def kind: ColumnKind = this match
    case _: Int32 | _: Int32s => ColumnKind.Int32
    case _: Int64 | _: Int64s => ColumnKind.Int64
    case _: Float64 | _: Float64s => ColumnKind.Float64
    case _: Float32 | _: Float32s => ColumnKind.Float32
    case _: Bool | _: Bools => ColumnKind.Bool
    case _: Date | _: Dates => ColumnKind.Date
    case _: Timestamp | _: Timestamps => ColumnKind.Timestamp
    case Time(micros) =>
      DateRule.requireTime(micros)
      ColumnKind.Time
    case Times(values) =>
      values.foreach(DateRule.requireTime)
      ColumnKind.Time
    case Utf8(value) =>
      require(value != null, "a string literal must not be null")
      ColumnKind.Utf8
    case Utf8s(values) =>
      require(values.forall(value => value != null), "a string literal must not be null")
      ColumnKind.Utf8
    case _: Binary | _: Binaries => ColumnKind.Binary
    case _: Uuid => ColumnKind.Uuid
    case Uuids(msbs, lssbs) =>
      require(msbs.length == lssbs.length, "a uuid list must pair msb and lsb values")
      ColumnKind.Uuid
    case Decimal(precision, scale, value) =>
      decimalKind(precision, scale, Vector(value))
    case Decimals(precision, scale, values) =>
      decimalKind(precision, scale, values)

  private def decimalKind(precision: Int, scale: Int, values: Vector[Long]): ColumnKind =
    DecimalRules.check(precision, scale)
    if (values.exists(value => !DecimalRules.fits(value, precision))) then
      throw new IllegalArgumentException(s"decimal value does not fit precision $precision")
    ColumnKind.Decimal(precision, scale)

private[scarlet] final case class ColumnCompare(op: CompareOp, literal: ColumnLiteral):
  literal match
    case ColumnLiteral.Utf8(value) =>
      require(value != null, "a string literal must not be null")
    case ColumnLiteral.Utf8s(values) =>
      require(values.forall(value => value != null), "a string literal must not be null")
    case ColumnLiteral.Decimals(precision, scale, values) =>
      DecimalRules.check(precision, scale)
      if (values.exists(value => !DecimalRules.fits(value, precision))) then
        throw new IllegalArgumentException(s"decimal value does not fit precision $precision")
    case ColumnLiteral.Time(micros) => DateRule.requireTime(micros)
    case ColumnLiteral.Times(values) => values.foreach(DateRule.requireTime)
    case _ => ()

  /** True when this compare is legal for a column of `kind`. */
  def allows(kind: ColumnKind): Boolean = (kind, literal, op) match
    case (ColumnKind.Int32, _: ColumnLiteral.Int32, operator) if numeric(operator) => true
    case (ColumnKind.Int64, _: ColumnLiteral.Int64, operator) if numeric(operator) => true
    case (ColumnKind.Float64, _: ColumnLiteral.Float64, operator) if numeric(operator) => true
    case (ColumnKind.Float32, _: ColumnLiteral.Float32, operator) if numeric(operator) => true
    case (ColumnKind.Bool, _: ColumnLiteral.Bool, CompareOp.Eq | CompareOp.Ne) => true
    case (ColumnKind.Decimal(_, _), _: ColumnLiteral.Decimal, operator) if numeric(operator) =>
      true
    case (ColumnKind.Utf8, _: ColumnLiteral.Utf8, _) => true
    case (ColumnKind.Int32, _: ColumnLiteral.Int32s, CompareOp.Eq) => true
    case (ColumnKind.Int64, _: ColumnLiteral.Int64s, CompareOp.Eq) => true
    case (ColumnKind.Float64, _: ColumnLiteral.Float64s, CompareOp.Eq) => true
    case (ColumnKind.Float32, _: ColumnLiteral.Float32s, CompareOp.Eq) => true
    case (ColumnKind.Bool, _: ColumnLiteral.Bools, CompareOp.Eq) => true
    case (ColumnKind.Utf8, _: ColumnLiteral.Utf8s, CompareOp.Eq) => true
    case (ColumnKind.Decimal(_, _), _: ColumnLiteral.Decimals, CompareOp.Eq) => true
    case (ColumnKind.Date, _: ColumnLiteral.Date, operator) if numeric(operator) => true
    case (ColumnKind.Timestamp, _: ColumnLiteral.Timestamp, operator) if numeric(operator) =>
      true
    case (ColumnKind.Time, _: ColumnLiteral.Time, operator) if numeric(operator) => true
    case (ColumnKind.Date, _: ColumnLiteral.Dates, CompareOp.Eq) => true
    case (ColumnKind.Timestamp, _: ColumnLiteral.Timestamps, CompareOp.Eq) => true
    case (ColumnKind.Time, _: ColumnLiteral.Times, CompareOp.Eq) => true
    case (ColumnKind.Binary, _: ColumnLiteral.Binary, CompareOp.Eq | CompareOp.Ne) => true
    case (ColumnKind.Uuid, _: ColumnLiteral.Uuid, CompareOp.Eq | CompareOp.Ne) => true
    case (ColumnKind.Binary, _: ColumnLiteral.Binaries, CompareOp.Eq) => true
    case (ColumnKind.Uuid, _: ColumnLiteral.Uuids, CompareOp.Eq) => true
    case (column, ColumnLiteral.Bool(false), CompareOp.Ne) if column != ColumnKind.Bool => true
    case _ => false

  /**
   * Inequality with false on a non-bool column is the absence compare: a null passes and a present
   * value does not.
   */
  def keepsAbsent(kind: ColumnKind): Boolean =
    kind != ColumnKind.Bool && (literal match
      case ColumnLiteral.Bool(false) => op == CompareOp.Ne
      case _ => false)

  /**
   * True when a present `cell` passes. A null does not pass, and the comparison is not applied.
   * The caller has already checked [[allows]] for the column kind.
   */
  def keep(cell: Cell): Boolean = cell match
    case Cell.Null => false
    case other => apply(other)

  /**
   * [[keep]] for a cell this compare may not name. A null does not pass. A cell of another kind
   * does not pass. [[keep]] still throws for that cell, so a direct filter can refuse it.
   */
  def matches(cell: Cell): Boolean = cell match
    case Cell.Null => false
    case other =>
      try apply(other)
      catch case _: IllegalArgumentException => false

  private def apply(cell: Cell): Boolean = (op, literal, cell) match
    case (CompareOp.Gt, ColumnLiteral.Int32(constant), Cell.Int32(value)) => value > constant
    case (CompareOp.Ge, ColumnLiteral.Int32(constant), Cell.Int32(value)) => value >= constant
    case (CompareOp.Lt, ColumnLiteral.Int32(constant), Cell.Int32(value)) => value < constant
    case (CompareOp.Le, ColumnLiteral.Int32(constant), Cell.Int32(value)) => value <= constant
    case (CompareOp.Eq, ColumnLiteral.Int32(constant), Cell.Int32(value)) => value == constant
    case (CompareOp.Ne, ColumnLiteral.Int32(constant), Cell.Int32(value)) => value != constant
    case (CompareOp.Gt, ColumnLiteral.Int64(constant), Cell.Int64(value)) => value > constant
    case (CompareOp.Ge, ColumnLiteral.Int64(constant), Cell.Int64(value)) => value >= constant
    case (CompareOp.Lt, ColumnLiteral.Int64(constant), Cell.Int64(value)) => value < constant
    case (CompareOp.Le, ColumnLiteral.Int64(constant), Cell.Int64(value)) => value <= constant
    case (CompareOp.Eq, ColumnLiteral.Int64(constant), Cell.Int64(value)) => value == constant
    case (CompareOp.Ne, ColumnLiteral.Int64(constant), Cell.Int64(value)) => value != constant
    case (CompareOp.Gt, ColumnLiteral.Float64(constant), Cell.Float64(value)) => value > constant
    case (CompareOp.Ge, ColumnLiteral.Float64(constant), Cell.Float64(value)) =>
      value >= constant
    case (CompareOp.Lt, ColumnLiteral.Float64(constant), Cell.Float64(value)) => value < constant
    case (CompareOp.Le, ColumnLiteral.Float64(constant), Cell.Float64(value)) =>
      value <= constant
    case (CompareOp.Eq, ColumnLiteral.Float64(constant), Cell.Float64(value)) =>
      value == constant
    case (CompareOp.Ne, ColumnLiteral.Float64(constant), Cell.Float64(value)) =>
      value != constant
    case (operator, ColumnLiteral.Float32(constant), Cell.Float32(value)) if numeric(operator) =>
      relateFloat32(operator, constant, value)
    case (CompareOp.Eq, ColumnLiteral.Bool(constant), Cell.Bool(value)) =>
      sameBool(constant, value)
    case (CompareOp.Ne, ColumnLiteral.Bool(constant), Cell.Bool(value)) =>
      !sameBool(constant, value)
    case (_, ColumnLiteral.Utf8(constant), Cell.Utf8(value)) =>
      CompareOp.text(op, value, constant)
    case (_, ColumnLiteral.Decimal(_, scale, constant), Cell.Decimal(_, valueScale, value)) =>
      val order = DecimalRules.compare(value, valueScale, constant, scale)
      CompareOp.signed(op, order)
    case (CompareOp.Eq, ColumnLiteral.Int32s(constants), Cell.Int32(value)) =>
      constants.contains(value)
    case (CompareOp.Eq, ColumnLiteral.Int64s(constants), Cell.Int64(value)) =>
      constants.contains(value)
    case (CompareOp.Eq, ColumnLiteral.Float64s(constants), Cell.Float64(value)) =>
      constants.contains(value)
    case (CompareOp.Eq, ColumnLiteral.Float32s(constants), Cell.Float32(value)) =>
      !java.lang.Float.isNaN(value) && constants.contains(value)
    case (CompareOp.Eq, ColumnLiteral.Bools(constants), Cell.Bool(value)) =>
      constants.contains(value)
    case (CompareOp.Eq, ColumnLiteral.Utf8s(constants), Cell.Utf8(value)) =>
      constants.contains(value)
    case (
          CompareOp.Eq,
          ColumnLiteral.Decimals(_, scale, constants),
          Cell.Decimal(_, valueScale, value),
        ) =>
      constants.exists { constant =>
        DecimalRules.compare(value, valueScale, constant, scale) == 0
      }
    case (operator, ColumnLiteral.Date(constant), Cell.Date(value)) if numeric(operator) =>
      relateSigned(operator, java.lang.Integer.compare(value, constant))
    case (operator, ColumnLiteral.Timestamp(constant), Cell.Timestamp(value))
        if numeric(operator) =>
      relateSigned(operator, java.lang.Long.compare(value, constant))
    case (operator, ColumnLiteral.Time(constant), Cell.Time(value)) if numeric(operator) =>
      relateSigned(operator, java.lang.Long.compare(value, constant))
    case (CompareOp.Eq, ColumnLiteral.Dates(constants), Cell.Date(value)) =>
      constants.contains(value)
    case (CompareOp.Eq, ColumnLiteral.Timestamps(constants), Cell.Timestamp(value)) =>
      constants.contains(value)
    case (CompareOp.Eq, ColumnLiteral.Times(constants), Cell.Time(value)) =>
      constants.contains(value)
    case (CompareOp.Eq, ColumnLiteral.Binary(constant), Cell.Binary(value)) =>
      value == constant
    case (CompareOp.Ne, ColumnLiteral.Binary(constant), Cell.Binary(value)) =>
      value != constant
    case (CompareOp.Eq, ColumnLiteral.Uuid(cMsb, cLsb), Cell.Uuid(valueMsb, valueLsb)) =>
      valueMsb == cMsb && valueLsb == cLsb
    case (CompareOp.Ne, ColumnLiteral.Uuid(cMsb, cLsb), Cell.Uuid(valueMsb, valueLsb)) =>
      valueMsb != cMsb || valueLsb != cLsb
    case (CompareOp.Eq, ColumnLiteral.Binaries(constants), Cell.Binary(value)) =>
      constants.contains(value)
    case (CompareOp.Eq, ColumnLiteral.Uuids(msbs, lssbs), Cell.Uuid(valueMsb, valueLsb)) =>
      msbs.zip(lssbs).contains((valueMsb, valueLsb))
    case _ =>
      throw new IllegalArgumentException(s"$this does not apply to $cell")

  /** A NaN on either side does not pass, including inequality. */
  private def relateFloat32(op: CompareOp, constant: Float, value: Float): Boolean =
    if (java.lang.Float.isNaN(value) || java.lang.Float.isNaN(constant)) then false
    else
      op match
        case CompareOp.Gt => value > constant
        case CompareOp.Ge => value >= constant
        case CompareOp.Lt => value < constant
        case CompareOp.Le => value <= constant
        case CompareOp.Eq => value == constant
        case CompareOp.Ne => value != constant
        case CompareOp.Like | CompareOp.Unlike =>
          throw new IllegalArgumentException("a pattern is not ordered")

  private def numeric(operator: CompareOp): Boolean = operator match
    case CompareOp.Like | CompareOp.Unlike => false
    case CompareOp.Gt | CompareOp.Ge | CompareOp.Lt | CompareOp.Le | CompareOp.Eq | CompareOp.Ne =>
      true

  /** `order` is `Integer.compare` or `Long.compare`. Like and unlike are not ordered. */
  private def relateSigned(op: CompareOp, order: Int): Boolean = op match
    case CompareOp.Gt => order > 0
    case CompareOp.Ge => order >= 0
    case CompareOp.Lt => order < 0
    case CompareOp.Le => order <= 0
    case CompareOp.Eq => order == 0
    case CompareOp.Ne => order != 0
    case CompareOp.Like | CompareOp.Unlike =>
      throw new IllegalArgumentException("a pattern is not ordered")

  private def sameBool(left: Boolean, right: Boolean): Boolean = (left, right) match
    case (true, true) | (false, false) => true
    case _ => false

/** One cell of a wide row. [[Cell.Null]] is a clear validity bit, not a stored zero. */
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
  case Null

final case class Row(fields: Vector[ColumnField], cells: Vector[Cell])
