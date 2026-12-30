package com.ewoodbury.scarlet.io

import java.sql.{Connection, DriverManager}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{Cell, Row}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1089: the JDBC reader over empty result sets, one-row result sets, wide tables,
 * duplicate column names and projections, with filtering and aggregating through `Sql.run`. The
 * data comes from a real DuckDB JDBC connection, so every value checked here is DuckDB's.
 * `Jdbc.source` takes ownership of the `ResultSet`, so each test scans it synchronously before the
 * connection closes.
 */
final class TestJdbcReaderEmptyAndWide1089
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private def withJdbc(body: Connection => Unit): Unit =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      statement.execute(
        """CREATE TABLE t (id INTEGER, name VARCHAR, score DOUBLE, day DATE, ok BOOLEAN,
          | amt DECIMAL(9, 2))""".stripMargin,
      )
      statement.execute(
        """INSERT INTO t VALUES
          |(1, 'one', 1.5, DATE '2024-01-01', true, 12.50),
          |(2, 'two', 2.5, DATE '2024-01-02', false, -3.25),
          |(3, NULL, NULL, NULL, NULL, NULL)""".stripMargin,
      )
      body(connection)
    finally connection.close()

  private def dataset(connection: Connection, sql: String, chunkRows: Int = 4096): Dataset[Row] =
    val statement = connection.createStatement()
    Dataset.fromSource(Jdbc.source(statement.executeQuery(sql), chunkRows))

  private def collect(
      connection: Connection,
      sql: String,
      chunkRows: Int = 4096,
  ): Vector[Vector[Cell]] =
    dataset(connection, sql, chunkRows).collect().map(_.cells).toVector

  private def rowsOf(result: QueryResult): Vector[Vector[Cell]] = result match
    case QueryResult.Rows(rows) => rows.collect().map(_.cells).toVector
    case other => fail(s"expected rows, got $other")

  private def scalarLong(result: QueryResult): Long = result match
    case QueryResult.Value(Some(value: Number), _) => value.longValue()
    case other => fail(s"expected a scalar value, got $other")

  "an empty result set" should "collect to no rows with the schema intact" in {
    withJdbc { connection =>
      collect(connection, "SELECT id, name FROM t WHERE id > 1000") shouldBe Vector
        .empty[Vector[Cell]]
      val filtered = rowsOf(
        Sql.run(
          "select id, name from t where id > 1000",
          Map("t" -> dataset(connection, "SELECT * FROM t")),
        ),
      )
      filtered shouldBe Vector.empty[Vector[Cell]]
    }
  }

  "a one-row result set" should "collect every typed cell" in {
    withJdbc { connection =>
      collect(
        connection,
        "SELECT id, name, score, day, ok, amt FROM t WHERE id = 1",
      ) shouldBe Vector(
        Vector(
          Cell.Int32(1),
          Cell.Utf8("one"),
          Cell.Float64(1.5),
          Cell.Date(19723),
          Cell.Bool(true),
          Cell.Decimal(9, 2, 1250L),
        ),
      )
      collect(
        connection,
        "SELECT id, name, score, day, ok, amt FROM t WHERE id = 2",
      ) shouldBe Vector(
        Vector(
          Cell.Int32(2),
          Cell.Utf8("two"),
          Cell.Float64(2.5),
          Cell.Date(19724),
          Cell.Bool(false),
          Cell.Decimal(9, 2, -325L),
        ),
      )
    }
  }

  "a null row" should "collect all null cells" in {
    withJdbc { connection =>
      collect(
        connection,
        "SELECT id, name, score, day, ok, amt FROM t WHERE id = 3",
      ) shouldBe Vector(
        Vector(Cell.Int32(3), Cell.Null, Cell.Null, Cell.Null, Cell.Null, Cell.Null),
      )
    }
  }

  "filtering through Sql" should "keep only the matching rows" in {
    withJdbc { connection =>
      rowsOf(
        Sql.run(
          "select id, name from t where id > 1 order by id",
          Map("t" -> dataset(connection, "SELECT * FROM t")),
        ),
      ) shouldBe Vector(
        Vector(Cell.Int32(2), Cell.Utf8("two")),
        Vector(Cell.Int32(3), Cell.Null),
      )
      rowsOf(
        Sql.run(
          "select id from t where name = 'two'",
          Map("t" -> dataset(connection, "SELECT * FROM t")),
        ),
      ) shouldBe Vector(Vector(Cell.Int32(2)))
    }
  }

  "aggregating through Sql" should "count and sum over the JDBC source" in {
    withJdbc { connection =>
      scalarLong(
        Sql.run("select count(*) from t", Map("t" -> dataset(connection, "SELECT * FROM t"))),
      ) shouldBe 3L
      scalarLong(
        Sql.run("select sum(id) from t", Map("t" -> dataset(connection, "SELECT * FROM t"))),
      ) shouldBe 6L
    }
  }

  "a one-row limit" should "stop after the first row" in {
    withJdbc { connection =>
      rowsOf(
        Sql.run(
          "select id from t order by id limit 1",
          Map("t" -> dataset(connection, "SELECT * FROM t")),
        ),
      ) shouldBe Vector(Vector(Cell.Int32(1)))
    }
  }

  "a wide table" should "collect 120 columns" in {
    withJdbc { connection =>
      val columns = (0 until 120).map(index => s"($index + 100) AS c$index").mkString(", ")
      val rows = collect(connection, s"SELECT $columns")
      rows should have length 1
      rows match
        case Vector(row) =>
          row should have length 120
          row.headOption shouldBe Some(Cell.Int32(100))
          row.lastOption shouldBe Some(Cell.Int32(219))
        case other => fail(s"expected one row, got $other")
      rowsOf(
        Sql.run("select c0, c119 from w", Map("w" -> dataset(connection, s"SELECT $columns"))),
      ) shouldBe
        Vector(Vector(Cell.Int32(100), Cell.Int32(219)))
    }
  }

  "duplicate column names" should "be refused by name" in {
    withJdbc { connection =>
      val error = intercept[IllegalArgumentException] {
        dataset(connection, "SELECT 1 AS a, 2 AS a")
      }
      error.getMessage should include("duplicate column name 'a'")
    }
  }

  "a small chunk size" should "still collect every row" in {
    withJdbc { connection =>
      collect(connection, "SELECT id FROM t", chunkRows = 1) shouldBe Vector(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
      )
    }
  }

  "a second scan" should "be refused" in {
    withJdbc { connection =>
      val data = dataset(connection, "SELECT id FROM t")
      data.collect().toVector should have length 3
      intercept[IllegalArgumentException] {
        data.collect().toVector
      }
    }
  }
