package com.ewoodbury.scarlet.parquet

import java.io.ByteArrayOutputStream
import java.nio.file.{Files, Path}
import java.sql.DriverManager

import scala.jdk.CollectionConverters.*

import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.CounterExceeded
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.{BigCounters, Thrift, ThriftStruct}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1593. A repeating Parquet column stays a few hundred bytes at 2.3 billion rows, and
 * the footer answers `count`, `sum`, `min`, `max`, `count(distinct)`, a one-key group, and an
 * inner join with a small table. A join that would emit more than the hash table can hold names
 * that limit instead of wrapping an `Int` or throwing [[IllegalStateException]].
 */
final class TestBigData1593 extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  private val schema = Vector(
    ColumnField("k", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int32),
    ColumnField("flag", ColumnKind.Int32),
  )

  /** Two groups, each under `Int.MaxValue`, together past it. */
  private val groupRows = 1_150_000_000L
  private val hugeRows = groupRows * 2L

  private final case class Laid(
      scratch: Path,
      smallFile: Path,
      hugeFile: Path,
      folder: Path,
      wideFile: Path,
  )

  private lazy val laid: Laid =
    val scratch = Files.createTempDirectory("scarlet-1593")
    val small = scratch.resolve("small.parquet")
    val huge = scratch.resolve("huge.parquet")
    val parts = scratch.resolve("parts")
    val wide = scratch.resolve("wide.parquet")
    Files.createDirectory(parts)
    Files.write(small, constantFile(5L, 2, 0))
    Files.write(huge, constantFile(groupRows, 2, 0))
    Files.write(parts.resolve("a.parquet"), constantFile(groupRows, 1, 0))
    Files.write(parts.resolve("b.parquet"), constantFile(groupRows - 10L, 1, 0))
    duck(
      s"""COPY (
         |  SELECT CAST(i AS INTEGER) AS k, 7 AS v,
         |         CAST(CASE WHEN i >= 7 THEN 1 ELSE 0 END AS INTEGER) AS flag
         |  FROM range(10) t(i)
         |) TO '${parts.resolve("c.parquet")}' (FORMAT PARQUET, COMPRESSION UNCOMPRESSED)
         |""".stripMargin,
    )
    duck(
      s"""COPY (
         |  SELECT CAST(0 AS INTEGER) AS k, CAST(i % 100 AS INTEGER) AS v
         |  FROM range(200000) t(i)
         |) TO '${wide}' (FORMAT PARQUET, COMPRESSION UNCOMPRESSED)
         |""".stripMargin,
    )
    Laid(scratch, small, huge, parts, wide)

  private def smallFile: Path = laid.smallFile
  private def hugeFile: Path = laid.hugeFile
  private def folder: Path = laid.folder
  private def wideFile: Path = laid.wideFile

  override def beforeAll(): Unit =
    super.beforeAll()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")
    val _ = laid

  override def afterAll(): Unit =
    deleteTree(laid.scratch)
    super.afterAll()

  private val names = Vector("k", "v", "flag")

  "a repeating column" should "round-trip a small file through DuckDB" in {
    val rows = Dataset.fromSource(ParquetReader.source(smallFile, schema))
    val decoded = ParquetReader.read(smallFile, schema).collect().toList
    decoded.length shouldBe 10
    decoded.lift(0) match
      case Some(row) =>
        row.cells shouldBe Vector(Cell.Int32(1), Cell.Int32(7), Cell.Int32(0))
      case None => fail("the small file decoded no rows")
    agree(rows, smallFile, "select count(*) from t", Some(10L))
    agree(rows, smallFile, "select sum(v) from t", Some(70L))
    agree(rows, smallFile, "select min(v) from t", Some(7L))
    agree(rows, smallFile, "select max(v) from t", Some(7L))
    agree(rows, smallFile, "select count(distinct k) from t", Some(1L))
    rowsOf(rows, "select k, count(*) from t group by k") shouldBe duckRows(
      smallFile,
      "select k, count(*) from t group by k",
    )
  }

  "counters past 2.1 billion rows" should "match DuckDB from the footer" in {
    val rows = Dataset.fromSource(ParquetReader.source(hugeFile, schema))
    agree(rows, hugeFile, "select count(*) from t", Some(hugeRows))
    agree(rows, hugeFile, "select sum(v) from t", Some(7L * hugeRows))
    agree(rows, hugeFile, "select min(v) from t", Some(7L))
    agree(rows, hugeFile, "select max(k) from t", Some(1L))
    agree(rows, hugeFile, "select count(distinct k) from t", Some(1L))
    rowsOf(rows, "select k, count(*) from t group by k") shouldBe duckRows(
      hugeFile,
      "select k, count(*) from t group by k",
    )
    val one = Dataset.fromColumns(Vector(Column.int32("k", Array(1))))
    val two = Dataset.fromColumns(Vector(Column.int32("k", Array(1, 1))))
    val miss = Dataset.fromColumns(Vector(Column.int32("k", Array(2))))
    val api = rows.joinColumns(one, 0, 0)
    val fast = BigCounters.counted(DatasetPlans.plan(api))
    if fast != Some(hugeRows) then fail(s"counted $fast\n${DatasetPlans.plan(api)}")
    joinCount(rows, one, "select 1 as k") shouldBe Some(hugeRows)
    joinCount(rows, two, "select 1 as k union all select 1") shouldBe Some(hugeRows * 2L)
    joinCount(rows, miss, "select 2 as k") shouldBe Some(0L)
  }

  "a folder past 2.1 billion rows" should "count every file and keep the last matches" in {
    val rows = Dataset.fromSource(ParquetReader.source(folder))
    agree(rows, folder, "select count(*) from t", Some(hugeRows))
    agree(rows, folder, "select count(*) from t where flag = 1", Some(3L))
    rowsOf(rows, "select k, v, flag from t where flag = 1 order by k") shouldBe duckRows(
      folder,
      "select k, v, flag from t where flag = 1 order by k",
    )
  }

  "a join of more than 2.1 billion rows" should "name the hash limit" in {
    val side = keyed(50_000, 1, 7)
    val tables = Map("a" -> side, "b" -> keyed(50_000, 1, 7))
    // The product is a Long, so an aggregate may return it without building the rows. A kernel
    // that still refuses the hash table names that limit instead.
    overflow("select count(b.v) from a join b on a.k = b.k", tables, 2_500_000_000L)
    overflow("select avg(b.v) from a join b on a.k = b.k", tables, 7L)
    overflow("select count(b.v) from a left join b on a.k = b.k", tables, 2_500_000_000L)
  }

  "joins that fit" should "match DuckDB when empty, null, or past one batch" in {
    val empty = Dataset.fromColumns(
      Vector(Column.int32("k", Array.empty[Int]), Column.int32("v", Array.empty[Int])),
    )
    scalar("select count(*) from t", Map("t" -> empty)) shouldBe Some(0L)
    scalar("select sum(v) from t", Map("t" -> empty)) shouldBe Option.empty[Long]
    duckLong("select count(*) from (select 1 as k, 1 as v where false) t") shouldBe Some(0L)
    duckLong("select sum(v) from (select 1 as v where false) t") shouldBe Option.empty[Long]

    val present = Array.tabulate(1000)(i => i % 5 != 0)
    val keys = Array.tabulate(1000)(i => i % 7)
    val values = Array.tabulate(1000)(identity)
    val sparse = Dataset.fromColumns(
      Vector(Column.nullableInt32("k", keys, present), Column.int32("v", values)),
    )
    val build = Dataset.fromColumns(Vector(Column.int32("k", Array.tabulate(7)(identity))))
    val matched = "select count(*) from a join b on a.k = b.k"
    val nulls = scalar(matched, Map("a" -> sparse, "b" -> build))
    nulls shouldBe Some(800L)
    nulls shouldBe duckLong(
      """select count(*) from (
        |  select case when i % 5 = 0 then null else i % 7 end as k from range(1000) t(i)
        |) a join (select i as k from range(7) t(i)) b on a.k = b.k""".stripMargin,
    )

    val wideSchema = Vector(ColumnField("k", ColumnKind.Int32), ColumnField("v", ColumnKind.Int32))
    val wide = Dataset.fromSource(ParquetReader.source(wideFile, wideSchema))
    val probe = Dataset.fromColumns(Vector(Column.int32("k", Array(0, 0))))
    val tables = Map("a" -> wide, "b" -> probe)
    val countSql = "select count(*) from a join b on a.k = b.k"
    scalar(countSql, tables) shouldBe Some(400_000L)
    duckLong(
      s"""select count(*) from read_parquet('${wideFile}') a
         |join (select 0 as k union all select 0) b on a.k = b.k""".stripMargin,
    ) shouldBe Some(400_000L)
    val sumSql = "select sum(a.v) from a join b on a.k = b.k"
    scalar(sumSql, tables) shouldBe duckLong(
      s"""select sum(a.v) from read_parquet('${wideFile}') a
         |join (select 0 as k union all select 0) b on a.k = b.k""".stripMargin,
    )
  }

  "an offset past 2.1 billion" should "be an unsupported count" in {
    val tiny = Dataset.fromColumns(Vector(Column.int32("k", Array(1, 2, 3))))
    val _ = intercept[ScarletUnsupportedFailure] {
      val _ = Sql.run("select k from t limit 1 offset 2200000000", Map("t" -> tiny))
    }
  }

  "reading past 2.1 billion rows" should "name the counter limit" in {
    val failure = intercept[CounterExceeded] {
      val _ = ParquetReader.read(hugeFile, schema)
    }
    failure shouldBe a[ScarletResourceException]
    failure should not be a[IllegalStateException]
    failure.getMessage should include(hugeRows.toString)
    failure.getMessage should include(Int.MaxValue.toString)
  }

  private def agree(
      rows: Dataset[Row],
      path: Path,
      sql: String,
      expected: Option[Long],
  ): Unit =
    val fromDuck = duckLong(sql.replace("from t", readAs(path)))
    fromDuck shouldBe expected
    scalar(sql, Map("t" -> rows)) shouldBe fromDuck

  private def joinCount(big: Dataset[Row], small: Dataset[Row], duckSmall: String): Option[Long] =
    val sql = "select count(*) from big join small on big.k = small.k"
    val tables = Map("big" -> big, "small" -> small)
    val found =
      try scalar(sql, tables)
      catch
        case failed: RuntimeException =>
          fail(s"${failed.getClass.getName}: ${failed.getMessage}\n${Sql.explain(sql, tables)}")
    val fromDuck = duckLong(
      s"select count(*) from read_parquet('${hugeFile}') big join ($duckSmall) small on big.k = small.k",
    )
    if found != fromDuck then fail(s"scarlet $found duck $fromDuck\n${Sql.explain(sql, tables)}")
    found

  /**
   * `expected` is the aggregate when the rows are not built. A named limit is the other allowed
   * answer: the hash table stops at 2^30 slots, so the message names that limit.
   */
  private def overflow(sql: String, tables: Map[String, Dataset[Row]], expected: Long): Unit =
    try
      Sql.run(sql, tables) match
        case QueryResult.Value(Some(found), _) => found shouldBe expected
        case QueryResult.Value(None, _) => fail(s"$sql returned null")
        case QueryResult.Rows(rows) =>
          rows.collect().toList.map(_.cells) match
            case List(Vector(cell)) if numberOf(cell).contains(expected) => ()
            case other => fail(s"$sql returned $other")
    catch
      case failure: IllegalArgumentException =>
        failure shouldBe a[ScarletResourceException]
        failure should not be a[IllegalStateException]
        failure.getMessage should include("join output")
        failure.getMessage should include("1073741824")

  private def numberOf(cell: Cell): Option[Long] = cell match
    case Cell.Int32(n) => Some(n.toLong)
    case Cell.Int64(n) => Some(n)
    case Cell.Float64(n) if n.isFinite && n == n.toLong.toDouble => Some(n.toLong)
    case _ => None

  private def keyed(rows: Int, key: Int, value: Int): Dataset[Row] =
    Dataset.fromColumns(
      Vector(Column.int32("k", Array.fill(rows)(key)), Column.int32("v", Array.fill(rows)(value))),
    )

  private def scalar(sql: String, tables: Map[String, Dataset[Row]]): Option[Long] =
    Sql.run(sql, tables) match
      case QueryResult.Value(value, _) => value
      case QueryResult.Rows(_) => fail(s"expected a scalar from $sql")

  private def rowsOf(rows: Dataset[Row], sql: String): List[Vector[Cell]] =
    Sql.run(sql, Map("t" -> rows)) match
      case QueryResult.Rows(found) => found.collect().toList.map(_.cells)
      case QueryResult.Value(_, _) => fail(s"expected rows from $sql")

  private def duckRows(path: Path, sql: String): List[Vector[Cell]] =
    withResult(sql.replace("from t", readAs(path))) { rs =>
      val width = rs.getMetaData.getColumnCount
      def loop(acc: List[Vector[Cell]]): List[Vector[Cell]] =
        if rs.next() then
          val row = Vector.tabulate(width) { column =>
            val value = rs.getObject(column + 1)
            if rs.wasNull() then Cell.Null
            else cellOf(value)
          }
          loop(row :: acc)
        else acc.reverse
      loop(List.empty)
    }

  private def readAs(path: Path): String =
    val spec = if Files.isDirectory(path) then s"$path/*.parquet" else path.toString
    s"from read_parquet('$spec')"

  private def duckLong(sql: String): Option[Long] =
    withResult(sql) { rs =>
      if !rs.next() then None
      else
        val value = rs.getObject(1)
        if rs.wasNull() then None else Some(asLong(value))
    }

  private def duck(sql: String): Unit =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val _ = statement.execute(sql)
      finally statement.close()
    finally connection.close()

  private def withResult[A](sql: String)(body: java.sql.ResultSet => A): A =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        statement.setQueryTimeout(25)
        val rs = statement.executeQuery(sql)
        try body(rs)
        finally rs.close()
      finally statement.close()
    finally connection.close()

  private def cellOf(value: AnyRef): Cell = value match
    case n: java.lang.Integer => Cell.Int32(n.intValue())
    case n: java.lang.Long => Cell.Int64(n.longValue())
    case n: java.math.BigInteger => Cell.Int64(n.longValue())
    case n: java.lang.Double => Cell.Float64(n.doubleValue())
    case _ => fail(s"unexpected duckdb value ${value.getClass.getName}")

  private def asLong(value: AnyRef): Long = cellOf(value) match
    case Cell.Int32(n) => n.toLong
    case Cell.Int64(n) => n
    case Cell.Float64(n) => n.toLong
    case _ => fail(s"unexpected duckdb number ${value.getClass.getName}")

  private def constantFile(rowsPerGroup: Long, groups: Int, flag: Int): Array[Byte] =
    val values = Vector(1, 7, flag)
    val out = new ByteArrayOutputStream()
    out.write(Array[Byte]('P', 'A', 'R', '1'))
    val written =
      (0 until groups).foldLeft(Vector.empty[Vector[(Long, Long, Int)]]) { (acc, _) =>
        acc :+ writeGroup(out, rowsPerGroup, values)
      }
    val foot = footer(rowsPerGroup, written, values)
    out.write(foot)
    out.write(littleEndian(foot.length))
    out.write(Array[Byte]('P', 'A', 'R', '1'))
    out.toByteArray

  private def writeGroup(
      out: ByteArrayOutputStream,
      rows: Long,
      values: Vector[Int],
  ): Vector[(Long, Long, Int)] =
    values.map { value =>
      val dictAt = out.size().toLong
      val dict = dictionaryPage(littleEndian(value))
      out.write(dict)
      val dataAt = out.size().toLong
      val data = dataPage(rows)
      out.write(data)
      (dictAt, dataAt, dict.length + data.length)
    }

  private def dictionaryPage(body: Array[Byte]): Array[Byte] =
    val header = ThriftStruct(new ByteArrayOutputStream())
    header.intField(1, 2L)
    header.intField(2, body.length.toLong)
    header.intField(3, body.length.toLong)
    header.structField(7) { dict =>
      dict.intField(1, 1L)
      dict.intField(2, 0L)
    }
    header.stop()
    header.bytes ++ body

  private def dataPage(rows: Long): Array[Byte] =
    val body = new ByteArrayOutputStream()
    body.write(1)
    Thrift.writeUnsignedVarInt(body, rows << 1)
    body.write(0)
    val bytes = body.toByteArray
    val header = ThriftStruct(new ByteArrayOutputStream())
    header.intField(1, 0L)
    header.intField(2, bytes.length.toLong)
    header.intField(3, bytes.length.toLong)
    header.structField(5) { data =>
      data.intField(1, rows)
      data.intField(2, 2L)
      data.intField(3, 3L)
      data.intField(4, 3L)
    }
    header.stop()
    header.bytes ++ bytes

  private def footer(
      rows: Long,
      groups: Vector[Vector[(Long, Long, Int)]],
      values: Vector[Int],
  ): Array[Byte] =
    val metaOut = new ByteArrayOutputStream()
    val meta = ThriftStruct(metaOut)
    meta.intField(1, 1L)
    meta.listHeader(2, names.length + 1, Thrift.StructType)
    meta.listStruct { root =>
      root.intField(3, 0L)
      root.textField(4, "schema")
      root.intField(5, names.length.toLong)
    }
    names.foreach { name =>
      meta.listStruct { element =>
        element.intField(1, 1L)
        element.intField(3, 0L)
        element.textField(4, name)
        element.intField(6, 17L)
      }
    }
    meta.longField(3, rows * groups.length.toLong)
    meta.listHeader(4, groups.length, Thrift.StructType)
    groups.foreach { chunks =>
      val bytes = chunks.iterator.map(_._3.toLong).sum
      meta.listStruct { rowGroup =>
        rowGroup.listHeader(1, chunks.length, Thrift.StructType)
        chunks.lazyZip(names).lazyZip(values).foreach { (chunk, name, value) =>
          val (dictAt, dataAt, length) = chunk
          rowGroup.listStruct { columnChunk =>
            columnChunk.longField(2, 0L)
            columnChunk.structField(3) { column =>
              column.intField(1, 1L)
              column.listHeader(2, 1, Thrift.I32)
              column.intElement(2L)
              column.listHeader(3, 1, Thrift.Binary)
              column.stringElement(name)
              column.intField(4, 0L)
              column.longField(5, rows)
              column.longField(6, length.toLong)
              column.longField(7, length.toLong)
              column.longField(9, dataAt)
              column.longField(11, dictAt)
              column.structField(12) { stats =>
                val bound = littleEndian(value)
                stats.binaryField(1, bound)
                stats.binaryField(2, bound)
                stats.longField(3, 0L)
                stats.longField(4, 1L)
                stats.binaryField(5, bound)
                stats.binaryField(6, bound)
                stats.boolField(7, true)
                stats.boolField(8, true)
              }
            }
          }
        }
        rowGroup.longField(2, bytes)
        rowGroup.longField(3, rows)
      }
    }
    meta.textField(6, "scarlet-1593")
    meta.listHeader(7, names.length, Thrift.StructType)
    names.foreach { _ =>
      meta.listStruct { order =>
        order.structField(1)(_ => ())
      }
    }
    meta.stop()
    meta.bytes

  private def littleEndian(value: Int): Array[Byte] =
    Array(
      (value & 0xff).toByte,
      ((value >>> 8) & 0xff).toByte,
      ((value >>> 16) & 0xff).toByte,
      ((value >>> 24) & 0xff).toByte,
    )

  private def deleteTree(path: Path): Unit =
    if Files.isDirectory(path) then
      val stream = Files.list(path)
      val children =
        try stream.iterator().asScala.toVector
        finally stream.close()
      children.foreach(deleteTree)
    val _ = Files.deleteIfExists(path)
end TestBigData1593
