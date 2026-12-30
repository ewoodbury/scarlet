package com.ewoodbury.scarlet.io

import java.sql.ResultSet

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.ScarletFailure
import com.ewoodbury.scarlet.io.internal.{Closeables, JdbcPlan, JdbcResultSetSource}

/**
 * JDBC `ResultSet` adapter: a lazy [[com.ewoodbury.scarlet.core.TableSource]] over an open result
 * set, with no dependency beyond `java.sql`.
 *
 * `source` takes ownership of the `ResultSet`. It closes the result set when the scan finishes,
 * when the cursor is closed early, and when metadata validation or a row read fails. The
 * `ResultSet` is forward-only, so a source can be scanned once; a second scan is refused with a
 * user failure. `chunkRows` bounds the rows pulled into one batch; projection is honored by
 * reading only the projected columns, and `limit` stops pulling after that many rows.
 *
 * The schema is derived from `ResultSetMetaData`: BOOLEAN/BIT -> Bool; TINYINT/SMALLINT/INTEGER ->
 * Int32; BIGINT -> Int64; REAL/FLOAT -> Float32; DOUBLE -> Float64; VARCHAR/CHAR/LONGVARCHAR and
 * their N variants -> Utf8; DECIMAL/NUMERIC -> Decimal(precision, scale); DATE -> Date; TIME ->
 * Time; TIMESTAMP and TIMESTAMP_WITH_TIMEZONE -> Timestamp (UTC microseconds); BINARY/VARBINARY/
 * LONGVARBINARY -> Binary; and OTHER -> Uuid when `getObject` yields a `java.util.UUID` (or the
 * column type name is UUID, including canonical text). DATE and TIME prefer the JDBC 4.2
 * `LocalDate`/`LocalTime` object views and otherwise use `Date.toLocalDate`/`Time.toLocalTime`
 * (civil wall-clock); `TIMESTAMP` prefers `LocalDateTime` and otherwise uses
 * `Timestamp.toLocalDateTime` (civil wall-clock); `TIMESTAMP_WITH_TIMEZONE` prefers
 * `OffsetDateTime`/`Instant` and otherwise uses `Timestamp.toInstant` (UTC instant), so no value
 * shifts by the JVM default timezone. SQL NULL is an absent cell. Unmapped SQL types, including
 * decimals outside precision 1..18, are refused with
 * [[com.ewoodbury.scarlet.core.internal.ScarletFailure.unsupported]] naming the column and SQL
 * type.
 */
object Jdbc:

  /**
   * A lazy table source over `resultSet`, pulling at most `chunkRows` rows per batch. Takes
   * ownership of `resultSet`; see the class comment for its close and type-mapping contract.
   */
  def source(resultSet: ResultSet, chunkRows: Int = 4096): TableSource =
    val rs = Option(resultSet).getOrElse {
      throw ScarletFailure.user("a JDBC result set must not be null")
    }
    try
      if chunkRows < 1 then
        throw ScarletFailure.user(s"requirement failed: chunkRows $chunkRows must be positive")
      val meta = Option(rs.getMetaData).getOrElse {
        throw ScarletFailure.user("a JDBC result set has no metadata")
      }
      val plan = JdbcPlan.of(meta)
      new JdbcResultSetSource(rs, plan.schema, plan.columns, chunkRows)
    catch case error => Closeables.closeAfterFailure(rs, error)
