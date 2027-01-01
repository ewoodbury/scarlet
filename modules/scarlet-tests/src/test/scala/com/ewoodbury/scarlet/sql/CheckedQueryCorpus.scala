package com.ewoodbury.scarlet.sql

import java.math.BigDecimal
import java.sql.{Connection, DriverManager, Timestamp}
import java.time.{LocalDate, LocalDateTime, ZoneOffset}

import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}

/** One table of a corpus case: a name, its fields, and its rows. */
final case class CorpusTable(name: String, fields: Vector[ColumnField], rows: Vector[Vector[Cell]])

/** One checked query. The case is deterministic: it ends with `ORDER BY`, or returns one row. */
final case class CorpusCase(
    area: String,
    name: String,
    tables: Vector[CorpusTable],
    query: String,
    fast: Boolean = true,
)

/** Runs corpus cases against DuckDB, computing the expected rows with DuckDB itself. */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.IterableOps",
  ),
)
abstract class CheckedQueryCorpusBase extends AnyFunSuite with Matchers with BeforeAndAfterAll:

  def cases: Vector[CorpusCase]

  protected var connection: Connection = null

  override def beforeAll(): Unit =
    super.beforeAll()
    connection = DriverManager.getConnection("jdbc:duckdb:")
    ()

  override def afterAll(): Unit =
    try connection.close()
    finally super.afterAll()

  cases.foreach { found =>
    test(s"${found.area}: ${found.name}") { check(found) }
  }

  private def check(found: CorpusCase): Unit =
    val expected = duck(found)
    val actual = scarlet(found)
    withClue(s"${found.area} / ${found.name}: ${found.query}\n") { actual shouldBe expected }

  private def duck(found: CorpusCase): Vector[String] =
    val statement = connection.createStatement()
    try
      found.tables.foreach { table =>
        statement.execute(s"drop table if exists ${table.name}")
        statement.execute(
          s"create table ${table.name} (${table.fields.map(field => s"${field.name} ${duckType(field.kind)}").mkString(", ")})",
        )
        table.rows.foreach { row =>
          statement.execute(
            s"insert into ${table.name} values (${row.map(literal).mkString(", ")})",
          )
        }
      }
      val rows = statement.executeQuery(found.query)
      val width = rows.getMetaData.getColumnCount
      Iterator
        .continually(rows)
        .takeWhile(_.next())
        .map(row => (1 to width).map(at => duckText(row.getObject(at))).mkString("|"))
        .toVector
    finally statement.close()

  private def scarlet(found: CorpusCase): Vector[String] =
    val tables = found.tables.map { table =>
      table.name -> Dataset.fromColumns(
        table.fields.zipWithIndex.map { (field, place) =>
          columnOf(
            field,
            table.rows.flatMap(row =>
              row.zipWithIndex.collect { case (cell, at) if at == place => cell },
            ),
          )
        },
      )
    }.toMap
    Sql.run(found.query, tables) match
      case QueryResult.Rows(rows) =>
        rows.collect().map(_.cells.map(cellText).mkString("|")).toVector
      case QueryResult.Value(value, _) => Vector(value.fold("null")(found => found.toString))

  /** A column for a field, with the nullable factory when any row holds NULL. */
  private def columnOf(field: ColumnField, cells: Vector[Cell]): Column =
    val present = cells.map(_ != Cell.Null).toArray
    val allPresent = !present.contains(false)
    field.kind match
      case ColumnKind.Int32 =>
        val values = cells.map { case Cell.Int32(value) => value; case _ => 0 }.toArray
        if allPresent then Column.int32(field.name, values)
        else Column.nullableInt32(field.name, values, present)
      case ColumnKind.Int64 =>
        val values = cells.map { case Cell.Int64(value) => value; case _ => 0L }.toArray
        if allPresent then Column.int64(field.name, values)
        else Column.nullableInt64(field.name, values, present)
      case ColumnKind.Float64 =>
        val values = cells.map { case Cell.Float64(value) => value; case _ => 0.0 }.toArray
        if allPresent then Column.float64(field.name, values)
        else Column.nullableFloat64(field.name, values, present)
      case ColumnKind.Float32 =>
        val values = cells.map { case Cell.Float32(value) => value; case _ => 0f }.toArray
        if allPresent then Column.float32(field.name, values)
        else Column.nullableFloat32(field.name, values, present)
      case ColumnKind.Bool =>
        val values = cells.map { case Cell.Bool(value) => value; case _ => false }.toArray
        if allPresent then Column.bool(field.name, values)
        else Column.nullableBool(field.name, values, present)
      case ColumnKind.Utf8 =>
        val values = cells.map { case Cell.Utf8(value) => value; case _ => "" }.toArray
        if allPresent then Column.utf8(field.name, values)
        else Column.nullableUtf8(field.name, values, present)
      case ColumnKind.Date =>
        val values = cells.map { case Cell.Date(value) => value; case _ => 0 }.toArray
        if allPresent then Column.date(field.name, values)
        else Column.nullableDate(field.name, values, present)
      case ColumnKind.Timestamp =>
        val values = cells.map { case Cell.Timestamp(value) => value; case _ => 0L }.toArray
        if allPresent then Column.timestamp(field.name, values)
        else Column.nullableTimestamp(field.name, values, present)
      case ColumnKind.Decimal(precision, scale) =>
        val values = cells.map { case Cell.Decimal(_, _, value) => value; case _ => 0L }.toArray
        if allPresent then Column.decimal(field.name, precision, scale, values)
        else Column.nullableDecimal(field.name, precision, scale, values, present)
      case other => fail(s"corpus has no column for $other")

  private def duckType(kind: ColumnKind): String =
    kind match
      case ColumnKind.Int32 => "INTEGER"
      case ColumnKind.Int64 => "BIGINT"
      case ColumnKind.Float64 => "DOUBLE"
      case ColumnKind.Float32 => "REAL"
      case ColumnKind.Bool => "BOOLEAN"
      case ColumnKind.Utf8 => "VARCHAR"
      case ColumnKind.Date => "DATE"
      case ColumnKind.Timestamp => "TIMESTAMP"
      case ColumnKind.Decimal(precision, scale) => s"DECIMAL($precision, $scale)"
      case other => fail(s"corpus has no DuckDB type for $other")

  private def literal(cell: Cell): String =
    cell match
      case Cell.Null => "NULL"
      case Cell.Int32(value) => value.toString
      case Cell.Int64(value) => value.toString
      case Cell.Float64(value) => value.toString
      case Cell.Float32(value) => value.toString
      case Cell.Bool(value) => if value then "TRUE" else "FALSE"
      case Cell.Utf8(value) => s"'${value.replace("'", "''")}'"
      case Cell.Date(days) => s"DATE '${LocalDate.ofEpochDay(days.toLong)}'"
      case Cell.Timestamp(micros) =>
        s"TIMESTAMP '${LocalDateTime.ofEpochSecond(
            Math.floorDiv(micros, 1000000L),
            (Math.floorMod(micros, 1000000L) * 1000L).toInt,
            ZoneOffset.UTC,
          )}'"
      case Cell.Decimal(precision, scale, value) =>
        s"${new BigDecimal(java.math.BigInteger.valueOf(value), scale).toPlainString}::DECIMAL($precision, $scale)"
      case other => fail(s"corpus has no literal for $other")

  private def duckText(value: Any): String =
    value match
      case null => "null"
      case found: java.sql.Date => found.toLocalDate.toString
      case found: Timestamp => found.toLocalDateTime.toString
      case found: BigDecimal => found.stripTrailingZeros.toPlainString
      case found: String => s"'$found'"
      case other => String.valueOf(other)

  private def cellText(cell: Cell): String =
    cell match
      case Cell.Null => "null"
      case Cell.Int32(value) => value.toString
      case Cell.Int64(value) => value.toString
      case Cell.Float64(value) => value.toString
      case Cell.Float32(value) => value.toString
      case Cell.Bool(value) => value.toString
      case Cell.Utf8(value) => s"'$value'"
      case Cell.Date(days) => LocalDate.ofEpochDay(days.toLong).toString
      case Cell.Timestamp(micros) =>
        LocalDateTime
          .ofEpochSecond(
            Math.floorDiv(micros, 1000000L),
            (Math.floorMod(micros, 1000000L) * 1000L).toInt,
            ZoneOffset.UTC,
          )
          .toString
      case Cell.Decimal(_, scale, value) =>
        new BigDecimal(java.math.BigInteger.valueOf(value), scale).stripTrailingZeros.toPlainString
      case other => fail(s"corpus has no text for $other")
