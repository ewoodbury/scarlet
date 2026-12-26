package com.ewoodbury.scarlet.execution

import java.io.{InputStream, OutputStream}
import java.nio.file.Files
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.columnar.internal.NarrowPipeline
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.io.{CsvReader, NdjsonReader}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Top-K keeps a bounded heap when `k + offset` is at most a quarter of the input, and a bare limit
 * stops the scan once enough rows survive. A sort, aggregate, distinct, or join reads the whole
 * input.
 */
class TestTopKLimit extends AnyFlatSpec with Matchers:

  ExecutionModuleSupport.initialize()

  private val rows = 200

  "order by limit" should "match an independent sort and use the heap for a small k" in {
    val table = permutation(rows)
    val expected = (0 until 10).map(id => Vector(Cell.Int32(id)))
    ColumnSort.resetHeapRunsForTest()
    Executor.resetBoundedInputRowsForTest()
    sql("select id from t order by id limit 10", table) shouldBe expected
    ColumnSort.heapRunsForTest shouldBe 1
    Executor.boundedInputRowsForTest shouldBe 0L
  }

  it should "keep ties, nulls, mixed directions, and offset" in {
    val table = Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(0, 1, 2, 3, 4)),
          WideInput.nullableInts("k", Array(1, 1, 2, 0, 2), Array(true, true, true, false, true)),
          WideInput.nullableStrings(
            "s",
            Array("b", "", "a", "b", "a"),
            Array(true, true, false, true, true),
          ),
        ),
        1,
      ),
    )
    sql("select id from t order by k, id", table) shouldBe List(
      Vector(Cell.Int32(0)),
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(4)),
      Vector(Cell.Int32(3)),
    )
    sql("select id from t order by k desc, id limit 3", table) shouldBe List(
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(4)),
      Vector(Cell.Int32(0)),
    )
    sql("select id from t order by s, id limit 2 offset 1", table) shouldBe List(
      Vector(Cell.Int32(4)),
      Vector(Cell.Int32(0)),
    )
    sql("select id from t order by k limit 0", table) shouldBe List.empty[Vector[Cell]]
  }

  it should "order NaN after every finite double and keep a NaN tie" in {
    val values = Array(
      Double.NaN,
      1.0,
      Double.NegativeInfinity,
      Double.PositiveInfinity,
      Double.NaN,
    )
    val present = Array(true, true, true, true, true, false)
    val withNull = values :+ 0.0
    val table = Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(0, 1, 2, 3, 4, 5)),
          WideInput.nullableDoubles("v", withNull, present),
        ),
        1,
      ),
    )
    val expected = List(2, 1, 3, 0, 4, 5).map(id => Vector(Cell.Int32(id)))
    sql("select id from t order by v, id limit 6", table) shouldBe expected
    sql("select id from t order by v desc, id limit 2", table) shouldBe List(
      Vector(Cell.Int32(0)),
      Vector(Cell.Int32(4)),
    )
  }

  it should "sort in full when k is large, past the end, or the input is empty" in {
    val table = permutation(rows)
    ColumnSort.resetHeapRunsForTest()
    sql(s"select id from t order by id limit ${rows / 2}", table) shouldBe
      (0 until rows / 2).map(id => Vector(Cell.Int32(id)))
    ColumnSort.heapRunsForTest shouldBe 0
    ColumnSort.resetHeapRunsForTest()
    sql(s"select id from t order by id limit ${rows + 5}", table) should have size rows
    ColumnSort.heapRunsForTest shouldBe 0
    val empty = Map(
      "t" -> DatasetPlans.ofColumns(Vector(WideInput.ints("id", Array.empty[Int])), 1),
    )
    sql("select id from t order by id limit 5", empty) shouldBe List.empty[Vector[Cell]]
  }

  "a bare limit" should "stop an in-memory scan after the requested rows" in {
    val table = ids(10_000)
    Executor.resetBoundedInputRowsForTest()
    sql("select id from t limit 10", table) shouldBe (0 until 10).map(id => Vector(Cell.Int32(id)))
    Executor.boundedInputRowsForTest shouldBe 10L
    Executor.resetBoundedInputRowsForTest()
    tableOf(10_000).limitColumns(3, 5).collect().map(_.cells) shouldBe (5 until 8).map(id =>
      Vector(Cell.Int32(id)),
    )
    Executor.boundedInputRowsForTest shouldBe 8L
    Executor.resetBoundedInputRowsForTest()
    tableOf(10_000).take(4).map(_.cells) shouldBe (0 until 4).map(id => Vector(Cell.Int32(id)))
    Executor.boundedInputRowsForTest shouldBe 4L
  }

  it should "count filtered survivors and stop before the end of the table" in {
    val n = 20_000
    val table = ids(n)
    val chunk = NarrowPipeline.ChunkRows.toLong
    Executor.resetBoundedInputRowsForTest()
    sql("select id from t where id >= 15000 limit 5", table) shouldBe (15000 until 15005).map(id =>
      Vector(Cell.Int32(id)),
    )
    val visited = Executor.boundedInputRowsForTest
    visited should be >= 15005L
    visited should be < n.toLong
    visited % chunk shouldBe 0L
  }

  it should "read every row when a sort, aggregate, distinct, or join sits above the scan" in {
    val table = ids(80)
    Executor.resetBoundedInputRowsForTest()
    ColumnSort.resetHeapRunsForTest()
    sql("select id from t order by id desc limit 1", table) shouldBe List(Vector(Cell.Int32(79)))
    Executor.boundedInputRowsForTest shouldBe 0L
    ColumnSort.heapRunsForTest shouldBe 1
    Executor.resetBoundedInputRowsForTest()
    scalar("select count(*) from t", table) shouldBe 80L
    scalar("select count(*) from (select distinct id from t) s", table) shouldBe 80L
    Executor.boundedInputRowsForTest shouldBe 0L
    val both = Map("t" -> table("t"), "u" -> ids(40)("t"))
    Executor.resetBoundedInputRowsForTest()
    scalar("select count(*) from t join u on t.id = u.id", both) shouldBe 40L
    Executor.boundedInputRowsForTest shouldBe 0L
  }

  it should "keep maxInputRows on the whole in-memory source" in {
    val planned = tableOf(10_000).limitColumns(1)
    an[RowLimitExceededException] should be thrownBy {
      planned.collect(QueryOptions(maxInputRows = Some(10L)))
    }
  }

  "a streaming source" should "stop a limit, keep reading through a filter, and finish a sort" in {
    val pulled = new AtomicInteger(0)
    val closed = new AtomicInteger(0)
    val source = batches(0 until 40, pulled, closed)
    val tables = Map("t" -> Dataset.fromSource(source))
    sqlSource("select a from t limit 5", tables) shouldBe (0 until 5).map(id =>
      Vector(Cell.Int32(id)),
    )
    pulled.get() shouldBe 5
    closed.get() shouldBe 1
    pulled.set(0)
    closed.set(0)
    sqlSource("select a from t limit 2 offset 3", tables) shouldBe List(
      Vector(Cell.Int32(3)),
      Vector(Cell.Int32(4)),
    )
    pulled.get() shouldBe 5
    pulled.set(0)
    sqlSource("select a from t where a >= 20 limit 2", tables) shouldBe List(
      Vector(Cell.Int32(20)),
      Vector(Cell.Int32(21)),
    )
    pulled.get() shouldBe 22
    pulled.set(0)
    sqlSource("select a from t order by a desc limit 1", tables) shouldBe List(
      Vector(Cell.Int32(39)),
    )
    pulled.get() shouldBe 40
    pulled.set(0)
    scalarSource("select count(*) from t", tables) shouldBe 40L
    pulled.get() shouldBe 40
    pulled.set(0)
    scalarSource("select count(*) from (select distinct a from t) s", tables) shouldBe 40L
    pulled.get() shouldBe 40
    val rightPulled = new AtomicInteger(0)
    val joinTables = Map(
      "t" -> Dataset.fromSource(batches(0 until 10, pulled, closed)),
      "u" -> Dataset.fromSource(batches(5 until 12, rightPulled, new AtomicInteger(0))),
    )
    pulled.set(0)
    scalarSource("select count(*) from t join u on t.a = u.a", joinTables) shouldBe 5L
    pulled.get() shouldBe 10
    rightPulled.get() shouldBe 7
  }

  it should "stop a CSV and an NDJSON scan before the end of the file" in {
    val dir = Files.createTempDirectory("scarlet-topk-limit")
    val csv = dir.resolve("rows.csv")
    val ndjson = dir.resolve("rows.ndjson")
    val csvBytes = new AtomicLong(0L)
    val ndBytes = new AtomicLong(0L)
    val schema = Vector(ColumnField("a", ColumnKind.Int32))
    try
      val lines = 0 until 100_000
      writeLines(csv, "a" +: lines.map(_.toString))
      writeLines(ndjson, lines.map(id => s"""{"a":$id}"""))
      val csvSize = Files.size(csv)
      val ndSize = Files.size(ndjson)
      val csvSource = CsvReader.source(
        () => counted(Files.newInputStream(csv), csvBytes),
        schema,
        32,
        ',',
        true,
      )
      val ndSource =
        NdjsonReader.source(() => counted(Files.newInputStream(ndjson), ndBytes), schema, 32)
      sqlSource(
        "select a from t limit 3",
        Map("t" -> Dataset.fromSource(csvSource)),
      ) shouldBe (0 until 3).map(id => Vector(Cell.Int32(id)))
      sqlSource(
        "select a from t where a >= 10 limit 2",
        Map("t" -> Dataset.fromSource(ndSource)),
      ) shouldBe List(
        Vector(Cell.Int32(10)),
        Vector(Cell.Int32(11)),
      )
      csvBytes.get() should be < csvSize / 2
      ndBytes.get() should be < ndSize / 2
    finally
      Files.deleteIfExists(csv)
      Files.deleteIfExists(ndjson)
      Files.deleteIfExists(dir)
  }

  private def ids(n: Int): Map[String, Dataset[Row]] =
    Map("t" -> tableOf(n))

  /** A permutation of `0 until n`, so the smallest ids are not a prefix of the scan. */
  private def permutation(n: Int): Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(WideInput.ints("id", (0 until n).map(i => (i * 17 + 3) % n).toArray)),
        1,
      ),
    )

  private def tableOf(n: Int): Dataset[Row] =
    DatasetPlans.ofColumns(Vector(WideInput.ints("id", (0 until n).toArray)), 1)

  private def sql(statement: String, tables: Map[String, Dataset[Row]]): List[Vector[Cell]] =
    rowsOf(Sql.run(statement, tables))

  private def sqlSource(statement: String, tables: Map[String, Dataset[Row]]): List[Vector[Cell]] =
    rowsOf(Sql.run(statement, tables))

  private def rowsOf(result: QueryResult): List[Vector[Cell]] = result match
    case QueryResult.Rows(out) => out.collect().toList.map(_.cells)
    case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")

    case QueryResult.Value(None, _) => fail("expected a scalar value")
  private def scalar(statement: String, tables: Map[String, Dataset[Row]]): Long =
    scalarOf(Sql.run(statement, tables))

  private def scalarSource(statement: String, tables: Map[String, Dataset[Row]]): Long =
    scalarOf(Sql.run(statement, tables))

  private def scalarOf(result: QueryResult): Long = result match
    case QueryResult.Value(Some(value), _) => value
    case QueryResult.Value(None, _) => fail("expected a scalar")
    case QueryResult.Rows(_) => fail("expected a scalar")

  private def batches(
      ids: Range,
      pulled: AtomicInteger,
      closed: AtomicInteger,
  ): TableSource =
    new TableSource:
      val schema: Vector[ColumnField] = Vector(ColumnField("a", ColumnKind.Int32))
      def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
        val _ = limit
        val chunks = ids.toVector
        new ColumnarCursor:
          private val at = new AtomicInteger(0)
          private val open = new AtomicBoolean(true)
          def hasNext: Boolean = open.get() && at.get() < chunks.length
          def next(): ColumnarBatch =
            if !hasNext then throw new NoSuchElementException("columnar cursor is exhausted")
            val index = at.getAndIncrement()
            val _ = pulled.incrementAndGet()
            val value = chunks.lift(index).getOrElse(0)
            Column.batch(Vector(Column.int32("a", Array(value))))
          def close(): Unit =
            if open.compareAndSet(true, false) then
              val _ = closed.incrementAndGet()

  private def writeLines(path: java.nio.file.Path, lines: Seq[String]): Unit =
    val out: OutputStream = Files.newOutputStream(path)
    try
      val bytes = lines.mkString("", "\n", "\n").getBytes(java.nio.charset.StandardCharsets.UTF_8)
      out.write(bytes)
    finally out.close()

  private def counted(in: InputStream, readBytes: AtomicLong): InputStream =
    new InputStream:
      override def read(): Int =
        val next = in.read()
        if next >= 0 then
          val _ = readBytes.incrementAndGet()
        next
      override def read(buffer: Array[Byte], offset: Int, length: Int): Int =
        val n = in.read(buffer, offset, length)
        if n > 0 then
          val _ = readBytes.addAndGet(n.toLong)
        n
      override def close(): Unit = in.close()
