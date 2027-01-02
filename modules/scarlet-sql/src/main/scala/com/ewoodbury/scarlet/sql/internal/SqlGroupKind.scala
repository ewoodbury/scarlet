package com.ewoodbury.scarlet.sql.internal

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.ScarletFailure

/** Kind checks for each aggregate before a group kernel runs. */
private[sql] object SqlGroupKind:

  def pickKind(frame: SqlConvert.Frame, source: Option[Int], name: String): Unit =
    SqlConvert.kindAt(frame, source.getOrElse(SqlGroup.refused())) match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
          ColumnKind.Utf8 | ColumnKind.Decimal(_, _) | ColumnKind.Date | ColumnKind.Timestamp |
          ColumnKind.Time =>
        ()
      case other => throw ScarletFailure.unsupported(s"$name of ${other.label} is not supported")

  def stringAggKind(frame: SqlConvert.Frame, source: Option[Int]): Unit =
    SqlConvert.kindAt(frame, source.getOrElse(SqlGroup.refused())) match
      case ColumnKind.Utf8 => ()
      case other =>
        throw ScarletFailure.unsupported(s"string_agg of ${other.label} is not supported")

  def orderKind(frame: SqlConvert.Frame, ordinal: Int): Unit =
    SqlConvert.kindAt(frame, ordinal) match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
          ColumnKind.Utf8 | ColumnKind.Decimal(_, _) | ColumnKind.Bool | ColumnKind.Date |
          ColumnKind.Timestamp | ColumnKind.Time =>
        ()
      case other =>
        throw ScarletFailure.unsupported(s"string_agg order of ${other.label} is not supported")

  def quantileKind(frame: SqlConvert.Frame, source: Option[Int], name: String): Unit =
    SqlConvert.kindAt(frame, source.getOrElse(SqlGroup.refused())) match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
          ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time =>
        ()
      case ColumnKind.Decimal(precision, _) if precision <= 18 => ()
      case other =>
        throw ScarletFailure.unsupported(s"$name of ${other.label} is not supported")

  def sumKind(frame: SqlConvert.Frame, source: Option[Int]): Unit =
    SqlConvert.kindAt(frame, source.getOrElse(SqlGroup.refused())) match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
          ColumnKind.Decimal(_, _) =>
        ()
      case ColumnKind.Utf8 =>
        throw ScarletFailure.unsupported("sum of a string is not supported")
      case other => throw ScarletFailure.unsupported(s"sum of ${other.label} is not supported")

  def spreadKind(
      frame: SqlConvert.Frame,
      source: Option[Int],
      which: String,
  ): Unit =
    SqlConvert.kindAt(frame, source.getOrElse(SqlGroup.refused())) match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
          ColumnKind.Decimal(_, _) =>
        ()
      case other => throw ScarletFailure.unsupported(s"$which of ${other.label} is not supported")

  def extremeKind(frame: SqlConvert.Frame, source: Option[Int], which: String): Unit =
    SqlConvert.kindAt(frame, source.getOrElse(SqlGroup.refused())) match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
          ColumnKind.Utf8 | ColumnKind.Decimal(_, _) | ColumnKind.Date | ColumnKind.Timestamp |
          ColumnKind.Time =>
        ()
      case other => throw ScarletFailure.unsupported(s"$which of ${other.label} is not supported")

  def distinctKind(frame: SqlConvert.Frame, source: Option[Int]): Unit =
    SqlConvert.kindAt(frame, source.getOrElse(SqlGroup.refused())) match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Decimal(_, _) |
          ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary |
          ColumnKind.Uuid =>
        ()
      case other =>
        throw ScarletFailure.unsupported(s"distinct of ${other.label} is not supported")

  def presentKind(frame: SqlConvert.Frame, source: Option[Int]): Unit =
    SqlConvert.kindAt(frame, source.getOrElse(SqlGroup.refused())) match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
          ColumnKind.Utf8 | ColumnKind.Decimal(_, _) | ColumnKind.Date | ColumnKind.Timestamp |
          ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
        ()
      case other => throw ScarletFailure.unsupported(s"count of ${other.label} is not supported")
