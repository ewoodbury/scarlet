package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.execution.SuiteFixtures.dayOf
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Verifies Audit 3 item 2: fused scan, filter, compute, and partial aggregation inside the
 * parallel Parquet decode workers across multi-row-group, multi-chunk Parquet files.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
class TestFusedScanGroup extends AnyFlatSpec with Matchers with BeforeAndAfterEach with SqlBatch:

  private val lineitemSchema = Vector(
    ColumnField("l_orderkey", ColumnKind.Int32),
    ColumnField("l_quantity", ColumnKind.Decimal(15, 2)),
    ColumnField("l_extendedprice", ColumnKind.Decimal(15, 2)),
    ColumnField("l_discount", ColumnKind.Decimal(15, 2)),
    ColumnField("l_tax", ColumnKind.Decimal(15, 2)),
    ColumnField("l_returnflag", ColumnKind.Utf8),
    ColumnField("l_linestatus", ColumnKind.Utf8),
    ColumnField("l_shipdate", ColumnKind.Date),
    ColumnField("l_commitdate", ColumnKind.Date),
    ColumnField("l_receiptdate", ColumnKind.Date),
  )

  private def withTempPath[A](prefix: String)(body: Path => A): A =
    val path = Files.createTempFile(prefix, ".parquet")
    try body(path)
    finally Files.deleteIfExists(path)

  private def writeLineitemParquet(path: Path, totalRows: Int, rowsPerGroup: Int): Unit =
    val baseDay = dayOf("1994-01-01")
    val flags = Array("A", "N", "R")
    val statuses = Array("F", "O")
    val orderKeys = new Array[Int](totalRows)
    val qty = new Array[Long](totalRows)
    val price = new Array[Long](totalRows)
    val disc = new Array[Long](totalRows)
    val tax = new Array[Long](totalRows)
    val flag = new Array[String](totalRows)
    val status = new Array[String](totalRows)
    val ship = new Array[Int](totalRows)
    val commit = new Array[Int](totalRows)
    val receipt = new Array[Int](totalRows)
    var r = 0
    while r < totalRows do
      orderKeys(r) = r / 4 + 1
      qty(r) = ((r % 50) + 1).toLong * 100L
      price(r) = ((r % 1000) + 100).toLong * 100L
      disc(r) = (r % 11).toLong
      tax(r) = (r % 9).toLong
      flag(r) = flags(r % 3)
      status(r) = statuses(r % 2)
      ship(r) = baseDay + (r % 1800)
      commit(r) = ship(r) + (r % 5)
      receipt(r) = ship(r) + ((r + 2) % 5)
      r += 1
    val data = Dataset.fromColumns(
      Vector(
        Column.int32("l_orderkey", orderKeys),
        Column.decimal("l_quantity", 15, 2, qty),
        Column.decimal("l_extendedprice", 15, 2, price),
        Column.decimal("l_discount", 15, 2, disc),
        Column.decimal("l_tax", 15, 2, tax),
        Column.utf8("l_returnflag", flag),
        Column.utf8("l_linestatus", status),
        Column.date("l_shipdate", ship),
        Column.date("l_commitdate", commit),
        Column.date("l_receiptdate", receipt),
      ),
    )
    ParquetWriter.write(data, path, rowGroupRows = rowsPerGroup)

  private def runSql(sql: String, path: Path, columnar: Boolean): List[Vector[Cell]] =
    EngineConfig.set(base.copy(columnarExecution = columnar, threadPoolSize = 4))
    val tables = Map("lineitem" -> Dataset.fromSource(ParquetReader.source(path, lineitemSchema)))
    Sql.run(sql, tables) match
      case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
      case QueryResult.Value(Some(v), _) => List(Vector(Cell.Int64(v)))
      case QueryResult.Value(None, _) => List.empty[Vector[Cell]]

  "FusedScanGroup" should "fuse TPC-H Q1 shape (filter + decimal compute + 2-key Utf8 group) in decode workers" in {
    withTempPath("scarlet-fused-q1") { path =>
      writeLineitemParquet(path, totalRows = 12000, rowsPerGroup = 5000)
      val q1 =
        """SELECT
          |  l_returnflag,
          |  l_linestatus,
          |  SUM(l_quantity) AS sum_qty,
          |  SUM(l_extendedprice) AS sum_base_price,
          |  SUM(l_extendedprice * (1 - l_discount)) AS sum_disc_price,
          |  SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge,
          |  AVG(l_quantity) AS avg_qty,
          |  AVG(l_extendedprice) AS avg_price,
          |  AVG(l_discount) AS avg_disc,
          |  COUNT(*) AS count_order
          |FROM lineitem
          |WHERE l_shipdate <= DATE '1998-09-02'
          |GROUP BY l_returnflag, l_linestatus
          |ORDER BY l_returnflag, l_linestatus""".stripMargin

      FusedScanGroup.resetFusedRunsForTest()
      val columnar = runSql(q1, path, columnar = true)
      FusedScanGroup.fusedRunsForTest should be > 0
      val plain = runSql(q1, path, columnar = false)
      columnar shouldBe plain
      columnar.size shouldBe 6
    }
  }

  it should "fuse TPC-H Q6 shape (filter + decimal multiply + ungrouped sum) in decode workers" in {
    withTempPath("scarlet-fused-q6") { path =>
      writeLineitemParquet(path, totalRows = 12000, rowsPerGroup = 4500)
      val q6 =
        """SELECT SUM(l_extendedprice * l_discount) AS revenue
          |FROM lineitem
          |WHERE l_shipdate >= DATE '1994-01-01'
          |  AND l_shipdate < DATE '1995-01-01'
          |  AND l_discount BETWEEN 0.05 AND 0.07
          |  AND l_quantity < 24""".stripMargin

      FusedScanGroup.resetFusedRunsForTest()
      val columnar = runSql(q6, path, columnar = true)
      FusedScanGroup.fusedRunsForTest should be > 0
      val plain = runSql(q6, path, columnar = false)
      columnar shouldBe plain
    }
  }

  it should "fuse TPC-H Q18 inner shape (unfiltered chunked scan + high-cardinality group + HAVING)" in {
    withTempPath("scarlet-fused-q18") { path =>
      writeLineitemParquet(path, totalRows = 12000, rowsPerGroup = 4096)
      val q18Inner =
        """SELECT l_orderkey, SUM(l_quantity) AS total_qty
          |FROM lineitem
          |GROUP BY l_orderkey
          |HAVING SUM(l_quantity) > 150
          |ORDER BY l_orderkey""".stripMargin

      FusedScanGroup.resetFusedRunsForTest()
      val columnar = runSql(q18Inner, path, columnar = true)
      FusedScanGroup.fusedRunsForTest should be > 0
      val plain = runSql(q18Inner, path, columnar = false)
      columnar shouldBe plain
      columnar.nonEmpty shouldBe true
    }
  }

  it should "fuse column-to-column compare + group and match plain execution" in {
    withTempPath("scarlet-fused-cmp") { path =>
      writeLineitemParquet(path, totalRows = 10000, rowsPerGroup = 3500)
      val sql =
        """SELECT l_returnflag, COUNT(*) AS cnt, MIN(l_quantity) AS min_q, MAX(l_quantity) AS max_q
          |FROM lineitem
          |WHERE l_commitdate < l_receiptdate
          |GROUP BY l_returnflag
          |ORDER BY l_returnflag""".stripMargin

      FusedScanGroup.resetFusedRunsForTest()
      val columnar = runSql(sql, path, columnar = true)
      FusedScanGroup.fusedRunsForTest should be > 0
      val plain = runSql(sql, path, columnar = false)
      columnar shouldBe plain
    }
  }

  it should "handle empty survivor sets for both ungrouped and keyed fused aggregates" in {
    withTempPath("scarlet-fused-empty") { path =>
      writeLineitemParquet(path, totalRows = 6000, rowsPerGroup = 3000)
      val ungrouped =
        """SELECT COUNT(*) AS c, SUM(l_quantity) AS s
          |FROM lineitem
          |WHERE l_shipdate < DATE '1990-01-01'""".stripMargin
      val keyed =
        """SELECT l_returnflag, COUNT(*) AS c, SUM(l_quantity) AS s
          |FROM lineitem
          |WHERE l_shipdate < DATE '1990-01-01'
          |GROUP BY l_returnflag""".stripMargin

      FusedScanGroup.resetFusedRunsForTest()
      val uCol = runSql(ungrouped, path, columnar = true)
      FusedScanGroup.fusedRunsForTest should be > 0
      uCol shouldBe runSql(ungrouped, path, columnar = false)

      FusedScanGroup.resetFusedRunsForTest()
      val kCol = runSql(keyed, path, columnar = true)
      FusedScanGroup.fusedRunsForTest should be > 0
      kCol shouldBe runSql(keyed, path, columnar = false)
      kCol shouldBe empty
    }
  }

  it should "preserve null keys, null measures, and checked Int64 sum overflow errors" in {
    val schema = Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("v", ColumnKind.Int64),
    )
    withTempPath("scarlet-fused-nulls") { path =>
      val n = 9000
      val ks = Array.tabulate(n)(i => i % 5)
      val kPres = Array.tabulate(n)(i => i % 7 != 0)
      val vs = Array.tabulate(n)(i => (i % 100).toLong)
      val vPres = Array.tabulate(n)(i => i % 11 != 0)
      ParquetWriter.write(
        Dataset.fromColumns(
          Vector(
            Column.nullableInt32("k", ks, kPres),
            Column.nullableInt64("v", vs, vPres),
          ),
        ),
        path,
        rowGroupRows = 4500,
      )
      val sql =
        """SELECT k, COUNT(*) AS c, COUNT(v) AS cv, SUM(v) AS sv, MIN(v) AS mn, MAX(v) AS mx
          |FROM t
          |GROUP BY k
          |ORDER BY k""".stripMargin
      def runNulls(columnar: Boolean): List[Vector[Cell]] =
        EngineConfig.set(base.copy(columnarExecution = columnar, threadPoolSize = 4))
        Sql.run(sql, Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema)))) match
          case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
          case _ => fail("expected rows")

      FusedScanGroup.resetFusedRunsForTest()
      val col = runNulls(columnar = true)
      FusedScanGroup.fusedRunsForTest should be > 0
      col shouldBe runNulls(columnar = false)
    }

    withTempPath("scarlet-fused-overflow") { ovPath =>
      ParquetWriter.write(
        Dataset.fromColumns(
          Vector(
            Column.int32("k", Array(1, 1)),
            Column.int64("v", Array(Long.MaxValue, 1L)),
          ),
        ),
        ovPath,
        rowGroupRows = 2,
      )
      EngineConfig.set(base.copy(columnarExecution = true, threadPoolSize = 2))
      val thrown = intercept[Exception] {
        Sql.run(
          "SELECT k, SUM(v) FROM t GROUP BY k",
          Map("t" -> Dataset.fromSource(ParquetReader.source(ovPath, schema))),
        ) match
          case QueryResult.Rows(ds) =>
            val _ = ds.collect()
          case _ => ()
      }
      thrown.getMessage.toLowerCase(java.util.Locale.ROOT) should include("overflow")
    }
  }

  it should "respect query memory limits and throw MemoryLimitExceededException" in {
    withTempPath("scarlet-fused-memlimit") { path =>
      writeLineitemParquet(path, totalRows = 12000, rowsPerGroup = 4096)
      val sql =
        """SELECT l_orderkey, SUM(l_quantity) AS total_qty
          |FROM lineitem
          |GROUP BY l_orderkey""".stripMargin
      EngineConfig.set(base.copy(columnarExecution = true, threadPoolSize = 2))
      intercept[MemoryLimitExceededException] {
        Sql.run(
          sql,
          Map("lineitem" -> Dataset.fromSource(ParquetReader.source(path, lineitemSchema))),
        ) match
          case QueryResult.Rows(ds) =>
            val _ = ds.collect(QueryOptions(memoryLimitBytes = Some(1024L)))
          case _ => ()
      }
    }
  }

  it should "bypass local pre-aggregation on high-cardinality integer keys (Q18 shape)" in {
    val schema = Vector(
      ColumnField("l_orderkey", ColumnKind.Int64),
      ColumnField("l_quantity", ColumnKind.Int64),
    )
    withTempPath("scarlet-fused-q18-hicard") { path =>
      val n = 40000
      // Four rows of each key, spread over the file. Keys in file order group without an exchange.
      val keys = Array.tabulate(n)(i => (i.toLong * 7919L % n) / 4L)
      val keyPres = Array.tabulate(n)(i => i % 997 != 0)
      val qty = Array.tabulate(n)(i => ((i % 50) + 1).toLong)
      ParquetWriter.write(
        Dataset.fromColumns(
          Vector(
            Column.nullableInt64("l_orderkey", keys, keyPres),
            Column.int64("l_quantity", qty),
          ),
        ),
        path,
        rowGroupRows = 10000,
      )
      val sql =
        """SELECT l_orderkey, SUM(l_quantity) AS total_qty
          |FROM lineitem
          |GROUP BY l_orderkey
          |HAVING SUM(l_quantity) > 120
          |ORDER BY l_orderkey""".stripMargin
      def runQ18(columnar: Boolean): List[Vector[Cell]] =
        EngineConfig.set(base.copy(columnarExecution = columnar, threadPoolSize = 4))
        Sql.run(
          sql,
          Map("lineitem" -> Dataset.fromSource(ParquetReader.source(path, schema))),
        ) match
          case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
          case _ => fail("expected rows")

      FusedScanGroup.resetFusedRunsForTest()
      val col = runQ18(columnar = true)
      FusedScanGroup.fusedRunsForTest should be > 0
      FusedScanGroup.directExchangeRunsForTest should be > 0
      col shouldBe runQ18(columnar = false)
      col.nonEmpty shouldBe true
    }
  }

  it should "bypass local pre-aggregation on high-cardinality string keys (ClickBench Q39 shape)" in {
    val schema = Vector(
      ColumnField("url", ColumnKind.Utf8),
      ColumnField("c", ColumnKind.Int32),
    )
    withTempPath("scarlet-fused-q39-hicard") { path =>
      val n = 36000
      val urls = Array.tabulate(n)(i => s"https://example.org/page/${i / 3}")
      val urlPres = Array.tabulate(n)(i => i % 1009 != 0)
      val cs = Array.tabulate(n)(i => i % 7)
      ParquetWriter.write(
        Dataset.fromColumns(
          Vector(
            Column.nullableUtf8("url", urls, urlPres),
            Column.int32("c", cs),
          ),
        ),
        path,
        rowGroupRows = 9000,
      )
      val sql =
        """SELECT url, COUNT(*) AS cnt
          |FROM hits
          |WHERE c > 0
          |GROUP BY url
          |ORDER BY cnt DESC, url
          |LIMIT 20""".stripMargin
      def runQ39(columnar: Boolean): List[Vector[Cell]] =
        EngineConfig.set(base.copy(columnarExecution = columnar, threadPoolSize = 4))
        Sql.run(sql, Map("hits" -> Dataset.fromSource(ParquetReader.source(path, schema)))) match
          case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
          case _ => fail("expected rows")

      FusedScanGroup.resetFusedRunsForTest()
      val col = runQ39(columnar = true)
      FusedScanGroup.fusedRunsForTest should be > 0
      FusedScanGroup.directExchangeRunsForTest should be > 0
      col shouldBe runQ39(columnar = false)
      col.size shouldBe 20
    }
  }
