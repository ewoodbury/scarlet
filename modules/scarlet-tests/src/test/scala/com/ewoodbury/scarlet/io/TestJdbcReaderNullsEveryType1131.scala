package com.ewoodbury.scarlet.io

import java.sql.{Connection, DriverManager}
import java.time.{LocalDateTime, OffsetDateTime, ZoneOffset}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.Cell
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Assignment 1131: every type the JDBC reader supports, filled with min/max values, an all-`NULL`
 * row and mixed `NULL`s, read through a real DuckDB JDBC connection and compared cell for cell.
 * `Jdbc.source` takes ownership of the `ResultSet`; the connection stays open while the dataset is
 * collected.
 */
final class TestJdbcReaderNullsEveryType1131
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private def microsOf(local: LocalDateTime): Long =
    local.toEpochSecond(ZoneOffset.UTC) * 1_000_000L + local.getNano / 1000L

  private def microsOf(offset: OffsetDateTime): Long =
    offset.toEpochSecond * 1_000_000L + offset.getNano / 1000L

  private val moment4 = LocalDateTime.of(2024, 2, 29, 12, 34, 56, 123_456_000)
  private val tz4 = OffsetDateTime.of(2024, 2, 29, 12, 34, 56, 123_456_000, ZoneOffset.ofHours(2))

  private val expected: Vector[Vector[Cell]] = Vector(
    Vector(
      Cell.Int32(1),
      Cell.Bool(false),
      Cell.Int32(-128),
      Cell.Int32(-32768),
      Cell.Int32(Int.MinValue),
      Cell.Int64(Long.MinValue),
      Cell.Float32(-0.0f),
      Cell.Float64(-1.5),
      Cell.Utf8("a"),
      Cell.Decimal(9, 2, -999999999L),
      Cell.Decimal(18, 4, -999999999999999999L),
      Cell.Date(-1),
      Cell.Time(1L),
      Cell.Timestamp(-1L),
      Cell.Timestamp(0L),
    ),
    Vector(
      Cell.Int32(2),
      Cell.Bool(true),
      Cell.Int32(127),
      Cell.Int32(32767),
      Cell.Int32(Int.MaxValue),
      Cell.Int64(Long.MaxValue),
      Cell.Float32(1.5f),
      Cell.Float64(2.5),
      Cell.Utf8(""),
      Cell.Decimal(9, 2, 999999999L),
      Cell.Decimal(18, 4, 999999999999999999L),
      Cell.Date(0),
      Cell.Time(86399999999L),
      Cell.Timestamp(0L),
      Cell.Timestamp(0L),
    ),
    Vector(Cell.Int32(3)) ++ Vector.fill(14)(Cell.Null: Cell),
    Vector(
      Cell.Int32(4),
      Cell.Bool(true),
      Cell.Int32(5),
      Cell.Int32(-1),
      Cell.Int32(42),
      Cell.Int64(0L),
      Cell.Float32(-2.5f),
      Cell.Float64(0.0),
      Cell.Utf8("éclair"),
      Cell.Decimal(9, 2, 125L),
      Cell.Decimal(18, 4, 1L),
      Cell.Date(19782),
      Cell.Time(43200000000L),
      Cell.Timestamp(microsOf(moment4)),
      Cell.Timestamp(microsOf(tz4)),
    ),
  )

  private def seed(connection: Connection): Unit =
    val statement = connection.createStatement()
    try
      val _ = statement.execute(
        """CREATE TABLE all_types (
          |  id INTEGER NOT NULL,
          |  flag BOOLEAN,
          |  tiny TINYINT,
          |  small SMALLINT,
          |  i INTEGER,
          |  big BIGINT,
          |  ratio REAL,
          |  score DOUBLE,
          |  txt VARCHAR,
          |  d9 DECIMAL(9, 2),
          |  d18 DECIMAL(18, 4),
          |  day DATE,
          |  tm TIME,
          |  moment TIMESTAMP,
          |  tz TIMESTAMP WITH TIME ZONE
          |)""".stripMargin,
      )
      val _ = statement.execute(
        """INSERT INTO all_types VALUES
          |  (1, false, -128, -32768, -2147483648, -9223372036854775808, -0.0, -1.5, 'a',
          |   -9999999.99, -99999999999999.9999, DATE '1969-12-31', TIME '00:00:00.000001',
          |   TIMESTAMP '1969-12-31 23:59:59.999999', '1970-01-01 02:00:00+02:00'),
          |  (2, true, 127, 32767, 2147483647, 9223372036854775807, 1.5, 2.5, '',
          |   9999999.99, 99999999999999.9999, DATE '1970-01-01', TIME '23:59:59.999999',
          |   TIMESTAMP '1970-01-01 00:00:00', '1970-01-01 02:00:00+02:00'),
          |  (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
          |  (4, true, 5, -1, 42, 0, -2.5, 0.0, 'éclair', 1.25, 0.0001, DATE '2024-02-29',
          |   TIME '12:00:00', TIMESTAMP '2024-02-29 12:34:56.123456',
          |   '2024-02-29 12:34:56.123456+02:00')""".stripMargin,
      )
    finally statement.close()

  private def readAll(sql: String, chunkRows: Int = 4096): Vector[Vector[Cell]] =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      seed(connection)
      val statement = connection.createStatement()
      val resultSet = statement.executeQuery(sql)
      val dataset = Dataset.fromSource(Jdbc.source(resultSet, chunkRows))
      val rows = dataset.collect().map(_.cells).toVector
      rows
    finally connection.close()

  "the JDBC reader" should "read every supported type, min/max and NULLs cell for cell" in {
    readAll("SELECT * FROM all_types ORDER BY id") shouldBe expected
  }

  it should "return an all-NULL row as absent cells" in {
    readAll("SELECT * FROM all_types WHERE id = 3") shouldBe Vector(
      Vector(Cell.Int32(3)) ++ Vector.fill(14)(Cell.Null: Cell),
    )
  }

  it should "honor a projection over a mixed row" in {
    readAll("SELECT txt, score, d9, flag FROM all_types WHERE id = 4") shouldBe Vector(
      Vector(Cell.Utf8("éclair"), Cell.Float64(0.0), Cell.Decimal(9, 2, 125L), Cell.Bool(true)),
    )
  }

  it should "stop at a limit" in {
    readAll("SELECT * FROM all_types ORDER BY id LIMIT 2") shouldBe expected.take(2)
  }

  it should "read the same rows in small chunks" in {
    readAll("SELECT * FROM all_types ORDER BY id", chunkRows = 2) shouldBe expected
  }

  it should "read the small integer types at their bounds" in {
    readAll("SELECT flag, tiny, small FROM all_types ORDER BY id") shouldBe Vector(
      Vector(Cell.Bool(false), Cell.Int32(-128), Cell.Int32(-32768)),
      Vector(Cell.Bool(true), Cell.Int32(127), Cell.Int32(32767)),
      Vector(Cell.Null, Cell.Null, Cell.Null),
      Vector(Cell.Bool(true), Cell.Int32(5), Cell.Int32(-1)),
    )
  }
