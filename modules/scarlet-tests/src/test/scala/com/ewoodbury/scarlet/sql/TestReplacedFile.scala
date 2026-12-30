package com.ewoodbury.scarlet.sql

import java.nio.file.{Files, Path, StandardCopyOption}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.execution.SqlBatch
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}

/**
 * A table over a file follows the file. Between two runs of one statement over one table the file
 * is replaced, and the second run gives the rows that are there now, or says what is wrong.
 */
class TestReplacedFile extends AnyFlatSpec with Matchers with SqlBatch:

  private val schema =
    Vector(ColumnField("k", ColumnKind.Int32), ColumnField("v", ColumnKind.Int64))

  private val statements = Vector(
    "select count(*) from t",
    "select count(v) from t",
    "select sum(v) from t",
    "select max(v) from t",
    "select min(v) as a, max(v) as b, count(v) as c from t",
    "select k, count(*) as c, sum(v) as s, max(v) as m from t group by k order by k",
    "select k, v from t where v >= 90 order by v, k",
    "select a.k, b.v from t a join t b on a.v = b.v where a.k = 1 order by b.v",
    "select k, v from t where v = (select max(v) from t) order by k",
    "select k, v from t where k in (select k from t where v < 3) order by v",
    "with big as (select k, v from t where v > 5) " +
      "select x.k, x.v from big x join big y on x.v = y.v order by x.v",
    "select distinct k from t order by k",
  )

  /** Rows of a file: keys below `keys`, values from `from`, and every ninth value is null. */
  private final case class Content(rows: Int, keys: Int, from: Long, groupRows: Int):
    def write(path: Path): Unit =
      val columns = Vector(
        Column.int32("k", Array.tabulate(rows)(_ % keys)),
        Column.nullableInt64(
          "v",
          Array.tabulate(rows)(_ + from),
          Array.tabulate(rows)(row => row % 9 != 4),
        ),
      )
      ParquetWriter.write(Dataset.fromColumns(columns), path, groupRows)

  private def replace(path: Path)(write: Path => Unit): Unit =
    val next = Files.createTempFile("scarlet-replaced", ".parquet")
    write(next)
    val _ = Files.move(next, path, StandardCopyOption.REPLACE_EXISTING)

  private def answer(result: QueryResult): List[Vector[Cell]] = result match
    case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
    case QueryResult.Value(value, _) =>
      List(Vector(value.fold(Cell.Null: Cell)(found => Cell.Int64(found))))

  private def tableOf(path: Path): Dataset[Row] =
    Dataset.fromSource(ParquetReader.source(path, schema))

  private def withFile(body: Path => Unit): Unit =
    val path = Files.createTempFile("scarlet-replaced", ".parquet")
    try body(path)
    finally
      val _ = Files.deleteIfExists(path)

  private val contents = Vector(
    Content(100, 5, 0L, 1000),
    Content(100, 5, 7L, 1000),
    Content(12, 700, 3L, 1000),
    Content(300, 3, -20L, 64),
    Content(1, 1, 0L, 1000),
    Content(9000, 11, 5L, 1000),
    Content(100, 5, 0L, 1000),
  )

  private def follows(run: String => Map[String, Dataset[Row]] => QueryResult): Unit =
    withFile { path =>
      statements.foreach { statement =>
        contents.headOption.foreach(_.write(path))
        val held = Map("t" -> tableOf(path))
        val again = run(statement)
        contents.foreach { content =>
          replace(path)(content.write)
          val wanted = answer(Sql.run(statement, Map("t" -> tableOf(path))))
          withClue(s"$statement over $content: ") {
            answer(again(held)) shouldBe wanted
            answer(again(held)) shouldBe wanted
          }
        }
      }
    }

  Vector(true, false).foreach { optimize =>
    s"a table whose file is replaced, optimize=$optimize" should "give the new rows" in {
      EngineConfig.set(base.copy(optimize = optimize))
      follows(statement => tables => Sql.run(statement, tables))
    }

    it should "give the new rows to a prepared statement" in {
      EngineConfig.set(base.copy(optimize = optimize))
      follows { statement =>
        val prepared = Sql.prepare(statement)
        tables => prepared.run(tables)
      }
    }
  }

  it should "say so when the new file has other columns" in {
    withFile { path =>
      statements.foreach { statement =>
        Content(100, 5, 0L, 1000).write(path)
        val held = Map("t" -> tableOf(path))
        val prepared = Sql.prepare(statement)
        val before = answer(prepared.run(held))
        replace(path) { next =>
          ParquetWriter.write(
            Dataset.fromColumns(
              Vector(Column.int64("k", Array(1L)), Column.int64("v", Array(1L))),
            ),
            next,
          )
        }
        withClue(s"$statement: ") {
          val refused = the[IllegalArgumentException] thrownBy answer(prepared.run(held))
          refused.getMessage should include("column 'k' is")
        }
        replace(path)(Content(100, 5, 0L, 1000).write)
        withClue(s"$statement: ")(answer(prepared.run(held)) shouldBe before)
      }
    }
  }
