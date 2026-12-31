package com.ewoodbury.scarlet.execution

import java.nio.file.Path
import java.sql.{DriverManager, Types}

import scala.util.Using

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.parquet.ParquetReader

/**
 * Parquet sources for [[CorrectnessGen]] cases (assignment 1279).
 *
 * The generated table is written once with DuckDB `COPY ... TO ... (FORMAT PARQUET, ROW_GROUP_SIZE
 * n)` and read back through both engines on the same file: Scarlet through `ParquetReader.source`
 * registered as `t`, DuckDB through `read_parquet`. The row group size and dictionary setting come
 * from the seed, so the file shape is part of the case. Temporary files are created and deleted by
 * `CorrectnessSearch` around each seed.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.SeqApply",
  ),
)
object CorrectnessParquet:

  def schema(generated: CorrectnessGen.Generated): Vector[ColumnField] =
    generated.columns.map { column =>
      val kind = column.kind match
        case CorrectnessGen.GenKind.Int32 => ColumnKind.Int32
        case CorrectnessGen.GenKind.Int64 => ColumnKind.Int64
        case other => unsupported(other)
      ColumnField(column.name, kind)
    }

  /** Scarlet's table for the case: a lazy scan of the written file. */
  def dataset(generated: CorrectnessGen.Generated, path: Path): Dataset[Row] =
    Dataset.fromSource(ParquetReader.source(path, schema(generated)))

  /**
   * DuckDB's form of the generated SQL. `read_parquet` takes no table alias, so the `t.`
   * qualifiers the generator draws are dropped and `from t` becomes `from read_parquet(...)`.
   */
  def duckSql(generated: CorrectnessGen.Generated, path: Path): String =
    generated.sql.replace("t.", "").replace("from t", s"from read_parquet('${path.toString}')")

  /** Writes the generated table to `path` with DuckDB, then `COPY`s it to Parquet. */
  def write(generated: CorrectnessGen.Generated, path: Path): Unit =
    val _ = Class.forName("org.duckdb.DuckDBDriver")
    Using.resource(DriverManager.getConnection("jdbc:duckdb:")) { connection =>
      Using.resource(connection.createStatement()) { statement =>
        val _ = statement.execute(ddl(generated))
      }
      insert(connection, generated)
      Using.resource(connection.createStatement()) { statement =>
        val _ = statement.execute(copySql(generated, path))
      }
    }

  private def copySql(generated: CorrectnessGen.Generated, path: Path): String =
    val dictionary = if generated.dictionary then "" else ", DICTIONARY_SIZE_LIMIT 0"
    s"COPY t TO '${path.toString}' (FORMAT PARQUET, ROW_GROUP_SIZE ${generated.rowGroupSize}$dictionary)"

  private def ddl(generated: CorrectnessGen.Generated): String =
    val columns = generated.columns
      .map { column =>
        val sqlType = column.kind match
          case CorrectnessGen.GenKind.Int32 => "INTEGER"
          case CorrectnessGen.GenKind.Int64 => "BIGINT"
          case other => unsupported(other)
        s"${column.name} $sqlType"
      }
      .mkString(", ")
    s"create table t ($columns)"

  private def insert(connection: java.sql.Connection, generated: CorrectnessGen.Generated): Unit =
    val columns = generated.columns
    if columns.nonEmpty && generated.rows > 0 then
      val marks = columns.map(_ => "?").mkString(", ")
      Using.resource(connection.prepareStatement(s"insert into t values ($marks)")) { insert =>
        var row = 0
        while row < generated.rows do
          var ordinal = 0
          while ordinal < columns.length do
            bind(insert, ordinal + 1, columns(ordinal), row)
            ordinal += 1
          insert.addBatch()
          if row % 2048 == 2047 then
            val _ = insert.executeBatch()
          row += 1
        val _ = insert.executeBatch()
      }

  private def bind(
      insert: java.sql.PreparedStatement,
      index: Int,
      column: CorrectnessGen.ColumnData,
      row: Int,
  ): Unit =
    if !column.present(row) then
      val sqlType = column.kind match
        case CorrectnessGen.GenKind.Int32 => Types.INTEGER
        case CorrectnessGen.GenKind.Int64 => Types.BIGINT
        case other => unsupported(other)
      insert.setNull(index, sqlType)
    else
      column.kind match
        case CorrectnessGen.GenKind.Int32 => insert.setInt(index, column.values(row).toInt)
        case CorrectnessGen.GenKind.Int64 => insert.setLong(index, column.values(row))
        case other => unsupported(other)

  /** Text, decimal, date and float columns are not written as Parquet cases. */
  private def unsupported(kind: CorrectnessGen.GenKind): Nothing =
    throw new IllegalStateException(s"parquet is not drawn for $kind")
