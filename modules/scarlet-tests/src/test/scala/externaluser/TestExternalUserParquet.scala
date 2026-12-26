package externaluser

import java.nio.file.{Files, Path}

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * The Parquet surface from a package outside `com.ewoodbury.scarlet`: write a wide collection to a
 * path, read it back cell for cell with its nulls, and stream the same file one row group at a
 * time through the batch iterator.
 */
class TestExternalUserParquet extends AnyFunSuite with Matchers:

  ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("name", ColumnKind.Utf8),
  )

  test("ParquetWriter and ParquetReader round-trip a wide collection with nulls") {
    withFile { path =>
      val collection = Dataset.fromColumns(
        Vector(
          Column.nullableInt32("id", Array(1, 2, 3), Array(true, false, true)),
          Column.nullableUtf8("name", Array("ada", "bob", "ca\"ry"), Array(true, true, false)),
        ),
      )
      ParquetWriter.write(collection, path)
      ParquetReader.read(path, schema).collect().map(_.cells).toList shouldBe List(
        List(Cell.Int32(1), Cell.Utf8("ada")),
        List(Cell.Null, Cell.Utf8("bob")),
        List(Cell.Int32(3), Cell.Null),
      )
    }
  }

  test("dates and timestamps round-trip through Parquet") {
    val temporalSchema = Vector(
      ColumnField("day", ColumnKind.Date),
      ColumnField("moment", ColumnKind.Timestamp),
    )
    withFile { path =>
      val collection = Dataset.fromColumns(
        Vector(
          Column.nullableDate("day", Array(19789, -25442, 0), Array(true, false, true)),
          Column.nullableTimestamp(
            "moment",
            Array(1709807400_000000L, -500_000L, 0L),
            Array(true, true, false),
          ),
        ),
      )
      ParquetWriter.write(collection, path)
      ParquetReader.read(path, temporalSchema).collect().map(_.cells).toList shouldBe List(
        List(Cell.Date(19789), Cell.Timestamp(1709807400_000000L)),
        List(Cell.Null, Cell.Timestamp(-500_000L)),
        List(Cell.Date(0), Cell.Null),
      )
    }
  }

  test("ParquetReader.batches streams one row group at a time") {
    withFile { path =>
      val ids = (1 to 10).toArray
      val collection = Dataset.fromColumns(Vector(Column.int32("id", ids)))
      ParquetWriter.write(collection, path, rowGroupRows = 4)
      val iterator = ParquetReader.batches(
        path,
        Vector(ColumnField("id", ColumnKind.Int32)),
      )
      try
        val sizes = iterator.toList.map(batch => Dataset.fromColumns(batch).collect().size)
        sizes shouldBe List(4, 4, 2)
      finally iterator.close()
    }
  }

  test("a Parquet table source prunes row groups soundly and keeps nulls") {
    val ids = Vector[Int](1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12)
    val present = ids.map(_ % 4 != 0).toArray
    withFile { path =>
      val collection = Dataset.fromColumns(
        Vector(Column.nullableInt32("id", ids.toArray, present)),
      )
      ParquetWriter.write(collection, path, rowGroupRows = 4)
      val source = ParquetReader.source(path, Vector(ColumnField("id", ColumnKind.Int32)))
      val explained =
        Sql.explain("select id from t where id > 8", Map("t" -> Dataset.fromSource(source)))
      explained should include("predicates: id > 8")
      Sql.run("select id from t where id > 8", Map("t" -> Dataset.fromSource(source))) match
        case QueryResult.Rows(rows) =>
          rows.collect().map(_.cells).toList shouldBe List(
            List(Cell.Int32(9)),
            List(Cell.Int32(10)),
            List(Cell.Int32(11)),
          )
        case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")
        case QueryResult.Value(None, _) => fail("expected a scalar value")
      Sql.run(
        "select id from t where id >= 5 and id <= 8",
        Map("t" -> Dataset.fromSource(source)),
      ) match
        case QueryResult.Value(None, _) => fail("expected a scalar value")
        case QueryResult.Rows(rows) =>
          rows.collect().map(_.cells).toList shouldBe List(
            List(Cell.Int32(5)),
            List(Cell.Int32(6)),
            List(Cell.Int32(7)),
          )
        case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")
      Sql.run("select id from t where id > 100", Map("t" -> Dataset.fromSource(source))) match
        case QueryResult.Value(None, _) => fail("expected a scalar value")
        case QueryResult.Rows(rows) => rows.collect().isEmpty shouldBe true
        case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")
    }
  }

  test("a Parquet source whose predicate prunes every group keeps an empty schema") {
    withFile { path =>
      val collection = Dataset.fromColumns(
        Vector(Column.int32("id", (1 to 8).toArray)),
      )
      ParquetWriter.write(collection, path, rowGroupRows = 4)
      val source = ParquetReader.source(path, Vector(ColumnField("id", ColumnKind.Int32)))
      def rowsOfSql(sql: String): List[com.ewoodbury.scarlet.core.Row] =
        Sql.run(sql, Map("t" -> Dataset.fromSource(source))) match
          case QueryResult.Rows(rows) => rows.collect().toList
          case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")
          case QueryResult.Value(None, _) => fail("expected a scalar value")
      rowsOfSql("select id from t where id > 100").isEmpty shouldBe true
      rowsOfSql("select id, count(*) from t where id > 100 group by id").isEmpty shouldBe true
      rowsOfSql("select id from t where id > 100 order by id").isEmpty shouldBe true
    }
  }

  private def withFile(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-external-parquet")
    val file = dir.resolve("data.parquet")
    try body(file)
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)
