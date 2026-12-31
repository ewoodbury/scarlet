package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * Output schema of a group over one wide-row column.
 *
 * A key is an int, a long, a string, a date, a timestamp, a time, a binary, or a uuid. A numeric
 * measure emits count, sum, min, and max. Count is a long. Sum is a long for an int or long
 * measure, and a double for a float or double measure. Min and max keep the measure's kind. A
 * string, date, timestamp, or time measure emits count, min, and max, and has no sum. A date is
 * days, a timestamp is microseconds, and a time is microseconds since midnight; none is summed.
 * Those strings compare by Unicode code point. `textMin` appends the min of one other string
 * column after max. A bool measure is not in this set. A null key is dropped for other key kinds;
 * a binary or uuid key keeps one null group. A null measure is counted and is not a sum, min, or
 * max. A binary or uuid measure emits count only. `distinct` appends one long column when that
 * source column is an int, a long, a string, a date, a timestamp, a time, a binary, or a uuid.
 */
private[scarlet] object WideAggregate:

  def output(
      fields: Vector[ColumnField],
      key: Int,
      measure: Int,
      key2: Option[Int] = None,
      distinct: Option[Int] = None,
      textMin: Option[Int] = None,
  ): Option[Vector[ColumnField]] =
    fieldAt(fields, key).flatMap { keyField =>
      secondField(fields, key, key2).flatMap { extra =>
        fieldAt(fields, measure).flatMap { measureField =>
          addedMin(fields, measure, measureField.kind, textMin).flatMap { second =>
            if (groupKey(keyField.kind) && extra.forall(field => groupKey(field.kind))) then
              counted(fields, distinct).flatMap { extraCount =>
                body(measureField, second).map { middle =>
                  Vector(keyField) ++ extra.toVector ++ middle ++ extraCount
                }
              }
            else None
          }
        }
      }
    }

  /** True when the extra string min is emitted. None refuses the group. */
  private def addedMin(
      fields: Vector[ColumnField],
      measure: Int,
      measureKind: ColumnKind,
      textMin: Option[Int],
  ): Option[Boolean] = textMin match
    case None => Some(false)
    case Some(ordinal) if ordinal != measure =>
      fieldAt(fields, ordinal).flatMap { field =>
        if (measureKind == ColumnKind.Utf8 && field.kind == ColumnKind.Utf8) then Some(true)
        else None
      }
    case Some(_) => None

  /** The appended distinct column, or an empty vector when the group does not ask for one. */
  private def counted(
      fields: Vector[ColumnField],
      distinct: Option[Int],
  ): Option[Vector[ColumnField]] = distinct match
    case None => Some(Vector.empty[ColumnField])
    case Some(ordinal) =>
      fieldAt(fields, ordinal).flatMap { field =>
        if (distinctKind(field.kind)) then Some(Vector(ColumnField("distinct", ColumnKind.Int64)))
        else None
      }

  private def distinctKind(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Unsupported(_) | _: ColumnKind.Nested => false
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Date |
        ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
      true
    case ColumnKind.Float64 | ColumnKind.Bool | ColumnKind.Float32 => false
    case ColumnKind.Decimal(_, _) => false

  private def secondField(
      fields: Vector[ColumnField],
      key: Int,
      key2: Option[Int],
  ): Option[Option[ColumnField]] = key2 match
    case None => Some(None)
    case Some(ordinal) if ordinal != key => fieldAt(fields, ordinal).map(Some(_))
    case Some(_) => None

  private def fieldAt(fields: Vector[ColumnField], ordinal: Int): Option[ColumnField] =
    fields.lift(ordinal)

  private def groupKey(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Unsupported(_) | _: ColumnKind.Nested => false
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Date |
        ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
      true
    case ColumnKind.Float64 | ColumnKind.Bool | ColumnKind.Float32 => false
    case ColumnKind.Decimal(_, _) => false

  private def body(
      measure: ColumnField,
      second: Boolean,
  ): Option[Vector[ColumnField]] =
    summed(measure.kind) match
      case Some(sumKind) if !second =>
        Some(
          Vector(
            ColumnField("count", ColumnKind.Int64),
            ColumnField("sum", sumKind),
            ColumnField("min", measure.kind),
            ColumnField("max", measure.kind),
          ),
        )
      case Some(_) => None
      case None =>
        measure.kind match
          case ColumnKind.Utf8 =>
            val columns = Vector(
              ColumnField("count", ColumnKind.Int64),
              ColumnField("min", ColumnKind.Utf8),
              ColumnField("max", ColumnKind.Utf8),
            )
            Some(if (second) then columns :+ ColumnField("min2", ColumnKind.Utf8) else columns)
          case ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time if !second =>
            Some(
              Vector(
                ColumnField("count", ColumnKind.Int64),
                ColumnField("min", measure.kind),
                ColumnField("max", measure.kind),
              ),
            )
          case ColumnKind.Binary | ColumnKind.Uuid if !second =>
            Some(Vector(ColumnField("count", ColumnKind.Int64)))
          case _ => None

  private def summed(kind: ColumnKind): Option[ColumnKind] = kind match
    case ColumnKind.Unsupported(_) | _: ColumnKind.Nested => None
    case ColumnKind.Int32 | ColumnKind.Int64 => Some(ColumnKind.Int64)
    case ColumnKind.Float64 | ColumnKind.Float32 => Some(ColumnKind.Float64)
    case ColumnKind.Bool | ColumnKind.Utf8 | ColumnKind.Decimal(_, _) | ColumnKind.Date |
        ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
      None
