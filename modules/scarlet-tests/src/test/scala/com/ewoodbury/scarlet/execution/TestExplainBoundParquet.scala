package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * `explain` on a Parquet table binds the scan first: it reports the columnar path execution takes,
 * never trips the one-shot streamed cursor, and leaves the scan readable for a later action.
 * Cardinality estimates print where a source knows one.
 */
class TestExplainBoundParquet extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = EngineConfig.get
  private val schema = Vector(
    ColumnField("k", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int32),
  )
  private val keys = Array.tabulate(100)(row => row % 10)
  private val values = Array.tabulate(100)(row => row)

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(
      original.copy(optimize = true, spillEnabled = false, columnarExecution = true),
    )

  override def afterEach(): Unit =
    EngineConfig.set(original)
    ()

  private def memory: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", keys), WideInput.ints("v", values)),
      1,
    )

  private def parquet(path: Path): Dataset[Row] =
    ParquetWriter.write(memory, path, rowGroupRows = 32)
    Dataset.fromSource(ParquetReader.source(path, schema))

  private def withTempPath(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-explain-parquet")
    body(dir.resolve("data.parquet"))

  "Sql.explain on a Parquet table" should "report the columnar path, not row fallback" in {
    withTempPath { path =>
      val explained = Sql.explain("select k, sum(v) from t group by k", Map("t" -> parquet(path)))
      explained should include("path: columnar")
      explained should not include ("path: row fallback")
    }
  }

  it should "not consume the streamed scan, so the same query still runs" in {
    withTempPath { path =>
      val table = parquet(path)
      val explained = Sql.explain("select k, v from t where v >= 0", Map("t" -> table))
      explained should include("path: columnar")
      Sql.run("select k, v from t where v >= 0", Map("t" -> table)) match
        case QueryResult.Rows(rows) => rows.collect().size shouldBe 100
        case other => fail(s"expected rows, got $other")
    }
  }

  "Dataset.explain on a Parquet source" should "report the columnar path" in {
    withTempPath { path =>
      parquet(path).explain() should include("path: columnar")
    }
  }

  "explain" should "print a ~rows estimate when the source knows one" in {
    val source = new TableSource:
      val schema: Vector[ColumnField] = TestExplainBoundParquet.this.schema
      override def estimatedRows: Option[Long] = Some(42L)

      def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
        val names = projection.map(_.toVector).getOrElse(schema.map(_.name))
        val columns = names.map {
          case "k" => Column.int32("k", keys)
          case "v" => Column.int32("v", values)
          case other => throw new IllegalArgumentException(s"column $other is not in the table")
        }
        ColumnarCursor.of(Vector(Column.batch(columns)))
    val explained = Dataset.fromSource(source).explain()
    explained should include("path: columnar")
    explained should include("TableScan: ~42 rows")
  }
