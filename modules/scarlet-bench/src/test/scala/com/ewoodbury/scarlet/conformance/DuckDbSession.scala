package com.ewoodbury.scarlet.conformance

import java.sql.Connection
import java.util.Locale

import scala.collection.mutable
import scala.util.control.NonFatal

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.{Cell, ColumnField, Row}
import com.ewoodbury.scarlet.core.internal.WideInput

/** The mutable DuckDB connection and its catalog mirrored into Scarlet tables. */
@SuppressWarnings(Array("org.wartremover.warts.All"))
final class DuckDbSession(val connection: Connection):

  var tables: Map[String, Dataset[Row]] = Map.empty
  var syncErrors: Map[String, String] = Map.empty
  private var dirty = true

  def markDirty(): Unit = dirty = true

  def ensureSynced(): Unit =
    if dirty then sync()

  def sync(): Unit =
    val entries = catalogEntries()
    val collations = collatedTables()
    val nextTables = mutable.LinkedHashMap.empty[String, Dataset[Row]]
    val errors = mutable.LinkedHashMap.empty[String, String]
    entries.foreach { (schema, name, tableType) =>
      try
        if collations.contains(
            (schema.toLowerCase(Locale.ROOT), name.toLowerCase(Locale.ROOT)),
          )
        then
          throw new IllegalArgumentException(
            "the table uses COLLATE, which Scarlet does not represent",
          )
        val dataset = readTable(schema, name)
        val lowerSchema = schema.toLowerCase(Locale.ROOT)
        val lowerName = name.toLowerCase(Locale.ROOT)
        if lowerSchema == "main" || lowerSchema == "temp" then
          nextTables(lowerName) = dataset
          nextTables(name) = dataset
          nextTables(lowerSchema + "." + lowerName) = dataset
          nextTables(lowerSchema + "." + name) = dataset
        else
          nextTables(lowerSchema + "." + lowerName) = dataset
          nextTables(lowerSchema + "." + name) = dataset
        val _ = tableType
      catch
        case NonFatal(error) =>
          errors(s"$schema.$name") = cleanError(error)
    }
    tables = nextTables.toMap
    syncErrors = errors.toMap
    dirty = false

  private def readTable(schema: String, name: String): Dataset[Row] =
    val statement = connection.createStatement()
    try
      val query = s"SELECT * FROM ${quoteIdent(schema)}.${quoteIdent(name)}"
      val rs = statement.executeQuery(query)
      try
        val md = rs.getMetaData
        val width = md.getColumnCount
        val names = (1 to width).map(index => md.getColumnLabel(index)).toVector
        val typeNames = (1 to width).map(index => md.getColumnTypeName(index)).toVector
        val kinds = typeNames.zipWithIndex.map { (typeName, index) =>
          DuckDbSchema.parseKind(typeName).getOrElse {
            throw new IllegalArgumentException(
              s"column '${names(index)}' has unsupported DuckDB type $typeName",
            )
          }
        }
        val buffers = Array.fill(width)(mutable.ArrayBuffer.empty[Cell])
        while rs.next() do
          var column = 0
          while column < width do
            val raw = rs.getObject(column + 1)
            val cell = DuckDbSchema.toCell(raw, kinds(column))
            buffers(column) += cell
            column += 1
        val inputs = Vector.tabulate(width) { column =>
          val field = ColumnField(names(column), kinds(column))
          WideInput.ofCells(field, buffers(column).toVector)
        }
        DatasetPlans.ofColumns(inputs)
      finally rs.close()
    finally statement.close()

  private def collatedTables(): Set[(String, String)] =
    val statement = connection.createStatement()
    try
      val found = mutable.LinkedHashSet.empty[(String, String)]
      val rs = statement.executeQuery(
        "SELECT schema_name, table_name FROM duckdb_tables() WHERE sql ILIKE '%collate%'",
      )
      try
        while rs.next() do
          found += (rs.getString(1).toLowerCase(Locale.ROOT) -> rs
            .getString(2)
            .toLowerCase(Locale.ROOT))
        rs.close()
        val views = statement.executeQuery(
          """SELECT table_schema, table_name FROM information_schema.views
            |WHERE view_definition ILIKE '%collate%'""".stripMargin,
        )
        try
          while views.next() do
            found += (views.getString(1).toLowerCase(Locale.ROOT) -> views
              .getString(2)
              .toLowerCase(Locale.ROOT))
        finally views.close()
      catch case _: Throwable => ()
      found.toSet
    finally statement.close()

  private def catalogEntries(): Vector[(String, String, String)] =
    val statement = connection.createStatement()
    try
      val rs = statement.executeQuery(
        """SELECT table_schema, table_name, table_type
          |FROM information_schema.tables
          |WHERE table_schema NOT IN ('information_schema', 'pg_catalog')
          |  AND table_type IN ('BASE TABLE', 'VIEW')
          |ORDER BY table_schema, table_name""".stripMargin,
      )
      val out = Vector.newBuilder[(String, String, String)]
      try
        while rs.next() do out += ((rs.getString(1), rs.getString(2), rs.getString(3)))
      finally rs.close()
      out.result()
    finally statement.close()

  private def quoteIdent(value: String): String =
    "\"" + value.replace("\"", "\"\"") + "\""

  /**
   * Runs one SQL string in DuckDB, consumes any rows, and returns the error text when it fails.
   */
  def execute(sql: String): Option[String] =
    val statement = connection.createStatement()
    try
      val hasResult = statement.execute(sql)
      if hasResult then
        val rs = statement.getResultSet
        try while rs.next() do ()
        finally rs.close()
      None
    catch case NonFatal(error) => Some(cleanError(error))
    finally statement.close()

  private def cleanError(error: Throwable): String =
    val message = String.valueOf(error.getMessage).replace("\n", " ").replace("\t", " ")
    val name = error.getClass.getSimpleName
    if message.startsWith(name + ":") then message else s"$name: $message"

end DuckDbSession
