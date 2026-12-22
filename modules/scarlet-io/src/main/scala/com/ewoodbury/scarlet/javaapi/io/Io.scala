package com.ewoodbury.scarlet.javaapi.io

import java.nio.file.Path

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.Row as CoreRow
import com.ewoodbury.scarlet.io.{CsvReader, CsvWriter, NdjsonReader, NdjsonWriter}
import com.ewoodbury.scarlet.javaapi.{Columns, Table}

/**
 * CSV and NDJSON for Java hosts. A read uses one partition, and a path read closes nothing the
 * caller still holds. `readCsv` expects a header row and a comma delimiter unless an overload says
 * otherwise. A null field is an empty CSV field or a JSON null.
 */
object Io:

  /** Reads a CSV file with a header row and a comma delimiter. */
  def readCsv(path: Path, columns: Columns): Table =
    table(CsvReader.read(path, Columns.Access.fields(columns)), columns)

  /** Like [[readCsv]], with `delimiter` instead of a comma. The file still has a header row. */
  def readCsv(path: Path, columns: Columns, delimiter: Char): Table =
    table(CsvReader.read(path, Columns.Access.fields(columns), delimiter = delimiter), columns)

  /** Reads an NDJSON file. The schema is `columns`; there is no header. */
  def readNdjson(path: Path, columns: Columns): Table =
    table(NdjsonReader.read(path, Columns.Access.fields(columns)), columns)

  /** Writes `table` as CSV with a header row and a comma delimiter. */
  def writeCsv(table: Table, path: Path): Unit =
    CsvWriter.write(Table.Access.collection(table), path)

  /** Like [[writeCsv]], with `delimiter` instead of a comma. */
  def writeCsv(table: Table, path: Path, delimiter: Char): Unit =
    CsvWriter.write(Table.Access.collection(table), path, delimiter)

  /** Writes `table` as NDJSON, one object per line. */
  def writeNdjson(table: Table, path: Path): Unit =
    NdjsonWriter.write(Table.Access.collection(table), path)

  private def table(rows: Dataset[CoreRow], columns: Columns): Table =
    new Table(rows, Columns.Access.fields(columns))
