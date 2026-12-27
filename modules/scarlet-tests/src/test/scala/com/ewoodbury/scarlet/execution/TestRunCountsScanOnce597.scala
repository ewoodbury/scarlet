package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Fast-path counts over one-shot streamed scans must not drain the scan and then return `None`,
 * which forced the fallback to read it again. BIGINT join keys and distinct over a union take the
 * fallback, so they must still succeed from a Parquet scan.
 */
class TestRunCountsScanOnce597 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = EngineConfig.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(
      original.copy(optimize = true, spillEnabled = false, columnarExecution = true),
    )

  override def afterEach(): Unit =
    EngineConfig.set(original)
    ()

  private def cells(result: QueryResult): Vector[Vector[Cell]] = result match
    case QueryResult.Rows(found) => found.collect().map(_.cells).toVector
    case QueryResult.Value(Some(value), _) => Vector(Vector(Cell.Int64(value)))
    case QueryResult.Value(None, _) => Vector(Vector(Cell.Null))

  private def run(sql: String, tables: Map[String, Dataset[Row]]): Vector[Vector[Cell]] =
    cells(Sql.run(sql, tables))

  private def parquetOf(
      path: Path,
      schema: Vector[ColumnField],
      columns: Vector[WideInput],
      rowGroupRows: Int = 128,
  ): Dataset[Row] =
    ParquetWriter.write(DatasetPlans.ofColumns(columns, 1), path, rowGroupRows)
    Dataset.fromSource(ParquetReader.source(path, schema))

  "an IN count over BIGINT keys" should "read a streamed scan once" in {
    withTempPath { dir =>
      val ordersSchema = Vector(ColumnField("o_custkey", ColumnKind.Int64))
      val customerSchema = Vector(
        ColumnField("c_custkey", ColumnKind.Int64),
        ColumnField("c_mktsegment", ColumnKind.Utf8),
      )
      val ordersColumns = Vector(WideInput.longs("o_custkey", Array(1L, 2L, 3L, 2L, 4L)))
      val customerColumns = Vector(
        WideInput.longs("c_custkey", Array(2L, 4L, 5L)),
        WideInput.strings(
          "c_mktsegment",
          Array("BUILDING", "FURNITURE", "BUILDING"),
        ),
      )
      val sql =
        "select count(*) from orders where o_custkey in " +
          "(select c_custkey from customer where c_mktsegment = 'BUILDING')"
      val fromParquet = run(
        sql,
        Map(
          "orders" -> parquetOf(dir.resolve("orders.parquet"), ordersSchema, ordersColumns),
          "customer" -> parquetOf(dir.resolve("customer.parquet"), customerSchema, customerColumns),
        ),
      )
      val fromMemory = run(
        sql,
        Map(
          "orders" -> DatasetPlans.ofColumns(ordersColumns, 1),
          "customer" -> DatasetPlans.ofColumns(customerColumns, 1),
        ),
      )
      fromParquet shouldBe fromMemory
      fromParquet shouldBe Vector(Vector(Cell.Int64(2L)))
    }
  }

  "an EXISTS count over BIGINT keys" should "read a streamed scan once" in {
    withTempPath { dir =>
      val ordersSchema = Vector(ColumnField("o_orderkey", ColumnKind.Int64))
      val lineitemSchema = Vector(
        ColumnField("l_orderkey", ColumnKind.Int64),
        ColumnField("l_quantity", ColumnKind.Int32),
      )
      val ordersColumns = Vector(WideInput.longs("o_orderkey", Array(1L, 2L, 3L, 4L)))
      val lineitemColumns = Vector(
        WideInput.longs("l_orderkey", Array(1L, 1L, 3L)),
        WideInput.ints("l_quantity", Array(50, 10, 49)),
      )
      val sql =
        "select count(*) from orders where exists " +
          "(select * from lineitem where l_orderkey = o_orderkey and l_quantity > 49)"
      val fromParquet = run(
        sql,
        Map(
          "orders" -> parquetOf(dir.resolve("orders.parquet"), ordersSchema, ordersColumns),
          "lineitem" -> parquetOf(dir.resolve("lineitem.parquet"), lineitemSchema, lineitemColumns),
        ),
      )
      val fromMemory = run(
        sql,
        Map(
          "orders" -> DatasetPlans.ofColumns(ordersColumns, 1),
          "lineitem" -> DatasetPlans.ofColumns(lineitemColumns, 1),
        ),
      )
      fromParquet shouldBe fromMemory
      fromParquet shouldBe Vector(Vector(Cell.Int64(1L)))
    }
  }

  "a distinct count over a UNION of BIGINT keys" should "read streamed scans once" in {
    withTempPath { dir =>
      val schema = Vector(ColumnField("k", ColumnKind.Int64))
      val aColumns = Vector(WideInput.longs("k", Array(1L, 2L, 2L)))
      val bColumns = Vector(WideInput.longs("k", Array(2L, 3L)))
      val sql = "select count(distinct k) from (select k from a union select k from b) t"
      val fromParquet = run(
        sql,
        Map(
          "a" -> parquetOf(dir.resolve("a.parquet"), schema, aColumns),
          "b" -> parquetOf(dir.resolve("b.parquet"), schema, bColumns),
        ),
      )
      val fromMemory = run(
        sql,
        Map(
          "a" -> DatasetPlans.ofColumns(aColumns, 1),
          "b" -> DatasetPlans.ofColumns(bColumns, 1),
        ),
      )
      fromParquet shouldBe fromMemory
      fromParquet shouldBe Vector(Vector(Cell.Int64(3L)))
    }
  }

  private def withTempPath(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-scan-once")
    body(dir)
