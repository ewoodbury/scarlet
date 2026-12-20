package externaluser

import java.nio.file.Files
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import java.util.concurrent.locks.LockSupport

import scala.concurrent.duration.{FiniteDuration, MILLISECONDS}

import com.example.MemoryTable
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.io.{CsvReader, NdjsonReader}
import com.ewoodbury.scarlet.sql.{Sql, SqlResult, SqlTable}

/**
 * The lazy table scan from outside the engine: an external source, projection and limit pushdown,
 * close on every exit, and CSV and NDJSON adapters matching `read`.
 */
class TableSourceExternal extends AnyFunSuite with Matchers:

  ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("a", ColumnKind.Int32),
    ColumnField("b", ColumnKind.Utf8),
  )

  private val pairs = Vector((1, "one"), (2, "two"), (3, "three"), (4, "four"))

  test("an external source collects the same rows as an eager table") {
    val lazyRows = DistCollection.fromSource(new MemoryTable(pairs)).collect().toVector
    val eager = DistCollection
      .ofColumns(
        Vector(
          WideInput.ints("a", pairs.map(_._1).toArray),
          WideInput.strings("b", pairs.map(_._2).toArray),
        ),
        1,
      )
      .collect()
      .toVector
    lazyRows shouldBe eager
  }

  test("SQL reads a source and explain does not scan it") {
    val scans = new AtomicInteger(0)
    val source = recording(scans)
    Sql.explain("select a from t", Map("t" -> source))
    scans.get() shouldBe 0
    val rows = rowsOf(Sql.run("select a from t", Map("t" -> source)))
    cells(rows) shouldBe pairs.map(pair => Vector(Cell.Int32(pair._1)))
    scans.get() shouldBe 1
  }

  test("a mixed SQL map accepts a source beside a collection") {
    val source = new MemoryTable(pairs)
    val other = DistCollection.ofColumns(
      Vector(WideInput.ints("a", Array(9)), WideInput.strings("b", Array("nine"))),
      1,
    )
    val rows = rowsOf(
      Sql.run(
        "select a from t",
        Map("t" -> SqlTable.Source(source), "u" -> SqlTable.Rows(other)),
      ),
    )
    cells(rows).map {
      case Vector(cell) => cell
      case other => fail(s"expected one cell, found ${other.length}")
    } shouldBe pairs.map(pair => Cell.Int32(pair._1))
  }

  test("projection names the columns the plan reads, in schema order") {
    val seen = new AtomicReference[Option[Seq[String]]](None)
    val wide = Vector(
      ColumnField("a", ColumnKind.Int32),
      ColumnField("b", ColumnKind.Utf8),
      ColumnField("c", ColumnKind.Int32),
    )
    val source = new TableSource:
      val schema: Vector[ColumnField] = wide
      def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
        val _ = seen.set(projection)
        val names = projection.map(_.toVector).getOrElse(wide.map(_.name))
        val kept = pairs
        val inputs = names.map {
          case "a" => WideInput.ints("a", kept.map(_._1).toArray)
          case "b" => WideInput.strings("b", kept.map(_._2).toArray)
          case "c" => WideInput.ints("c", kept.map(pair => pair._1 * 10).toArray)
          case other =>
            throw new IllegalArgumentException(s"column $other is not in the table")
        }
        val _ = limit
        ColumnarCursor.of(Vector(ColumnarBatch.ofInputs(inputs)))
    val rows = rowsOf(Sql.run("select b from t where a > 1", Map("t" -> source)))
    cells(rows) shouldBe Vector(
      Vector(Cell.Utf8("two")),
      Vector(Cell.Utf8("three")),
      Vector(Cell.Utf8("four")),
    )
    seen.get() shouldBe Some(Seq("a", "b"))
  }

  test("limit is pushed when no operator drops or reorders rows") {
    val seen = new AtomicReference[Option[Long]](None)
    val source = recording(new AtomicInteger(0), limitSeen = seen)
    val rows = rowsOf(Sql.run("select a, b from t limit 2", Map("t" -> source)))
    cells(rows) shouldBe pairs.take(2).map { case (a, b) =>
      Vector(Cell.Int32(a), Cell.Utf8(b))
    }
    seen.get() shouldBe Some(2L)
  }

  test("limit is not pushed through a sort") {
    val seen = new AtomicReference[Option[Long]](None)
    val source = recording(new AtomicInteger(0), limitSeen = seen)
    val _ = rowsOf(Sql.run("select a from t order by a desc limit 1", Map("t" -> source)))
    seen.get() shouldBe Option.empty[Long]
  }

  test("the cursor closes on success, failure, cancellation, and timeout") {
    val closed = new AtomicInteger(0)
    val source = closing(closed, failOnBatch = false)
    DistCollection.fromSource(source).collect()
    closed.get() shouldBe 1

    val failed = new AtomicInteger(0)
    val boom = closing(failed, failOnBatch = true)
    an[IllegalArgumentException] should be thrownBy DistCollection.fromSource(boom).collect()
    failed.get() shouldBe 1

    val cancelledClose = new AtomicInteger(0)
    val token = new CancellationToken
    val cancelled = closing(cancelledClose, failOnBatch = false, onScan = () => token.cancel())
    an[java.util.concurrent.CancellationException] should be thrownBy {
      DistCollection
        .fromSource(cancelled)
        .collect(QueryOptions(cancellation = Some(token)))
    }
    cancelledClose.get() shouldBe 1

    val timedClose = new AtomicInteger(0)
    val timeoutToken = new CancellationToken
    val slow = pausing(timedClose, timeoutToken)
    an[java.util.concurrent.TimeoutException] should be thrownBy {
      DistCollection
        .fromSource(slow)
        .collect(
          QueryOptions(
            timeout = Some(FiniteDuration(50L, MILLISECONDS)),
            cancellation = Some(timeoutToken),
          ),
        )
    }
    timedClose.get() shouldBe 1
  }

  test("take closes a source after the requested rows") {
    val closed = new AtomicBoolean(false)
    val seen = new AtomicReference[Option[Long]](None)
    val source = new TableSource:
      val schema: Vector[ColumnField] = TableSourceExternal.this.schema
      def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
        val _ = seen.set(limit)
        new FlagCursor(pairs, closed)
    DistCollection.fromSource(source).take(2) should have size 2
    seen.get() shouldBe Some(2L)
    closed.get() shouldBe true
  }

  test("CSV and NDJSON sources match read") {
    val dir = Files.createTempDirectory("scarlet-table-source")
    val csv = dir.resolve("rows.csv")
    val ndjson = dir.resolve("rows.ndjson")
    Files.writeString(csv, "a,b\n1,one\n2,two\n3,three\n4,four\n")
    Files.writeString(
      ndjson,
      pairs.map { case (a, b) => s"""{"a":$a,"b":"$b"}""" }.mkString("", "\n", "\n"),
    )
    try
      val csvEager = CsvReader.read(csv, schema).collect().toVector
      val csvLazy =
        DistCollection.fromSource(CsvReader.source(csv, schema, chunkRows = 2)).collect().toVector
      csvLazy shouldBe csvEager
      val ndEager = NdjsonReader.read(ndjson, schema).collect().toVector
      val ndLazy =
        DistCollection
          .fromSource(NdjsonReader.source(ndjson, schema, chunkRows = 2))
          .collect()
          .toVector
      ndLazy shouldBe ndEager
      val projected = rowsOf(
        Sql.run(
          "select b from t limit 2",
          Map("t" -> CsvReader.source(csv, schema, chunkRows = 2)),
        ),
      )
      cells(projected) shouldBe Vector(Vector(Cell.Utf8("one")), Vector(Cell.Utf8("two")))
    finally
      Files.deleteIfExists(csv)
      Files.deleteIfExists(ndjson)
      Files.deleteIfExists(dir)
  }

  test("count, row-path steps, distinct, and union read a lazy source") {
    val source = new MemoryTable(pairs)
    val lazyRows = DistCollection.fromSource(source)
    lazyRows.count() shouldBe 4L
    lazyRows.countMeasured().result shouldBe 4L
    Sql.run("select count(*) from t", Map[String, TableSource]("t" -> source)) match
      case SqlResult.Value(value, _) => value shouldBe 4L
      case SqlResult.Rows(_) => fail("expected a scalar")
    lazyRows
      .filter((row: WideRow) => row.cells.headOption.contains(Cell.Int32(2)) == false)
      .collect()
      .size shouldBe 3
    lazyRows.map((row: WideRow) => row).filter((_: WideRow) => true).collect().size shouldBe 4
    lazyRows.mapPartitions(rows => rows).collect().size shouldBe 4
    lazyRows.repartition(2).count() shouldBe 4L
    lazyRows.coalesce(1).collect().size shouldBe 4
    lazyRows.distinct().count() shouldBe 4L
    lazyRows.union(lazyRows).count() shouldBe 8L
  }

  private def cells(rows: DistCollection[WideRow]): Vector[Vector[Cell]] =
    rows.collect().toVector.map(_.cells)

  private def rowsOf(result: SqlResult): DistCollection[WideRow] = result match
    case SqlResult.Rows(rows) => rows
    case SqlResult.Value(_, _) => fail("expected rows")

  private def recording(
      scans: AtomicInteger,
      projection: AtomicReference[Option[Seq[String]]] =
        new AtomicReference[Option[Seq[String]]](None),
      limitSeen: AtomicReference[Option[Long]] = new AtomicReference[Option[Long]](None),
  ): TableSource =
    new TableSource:
      val schema: Vector[ColumnField] = TableSourceExternal.this.schema
      def scan(projectionArg: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
        val _ = scans.incrementAndGet()
        projection.set(projectionArg)
        limitSeen.set(limit)
        new MemoryTable(pairs).scan(projectionArg, None)

  private def closing(
      closed: AtomicInteger,
      failOnBatch: Boolean,
      onScan: () => Unit = () => (),
  ): TableSource =
    new TableSource:
      val schema: Vector[ColumnField] = TableSourceExternal.this.schema
      def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
        val _ = projection
        val _ = limit
        onScan()
        new ColumnarCursor:
          private val open = new AtomicBoolean(true)
          private val served = new AtomicBoolean(false)
          def hasNext: Boolean = open.get() && !served.get()
          def next(): ColumnarBatch =
            if !hasNext then throw new NoSuchElementException("columnar cursor is exhausted")
            val _ = served.set(true)
            if failOnBatch then throw new IllegalArgumentException("scan failed")
            ColumnarBatch.ofInputs(
              Vector(
                WideInput.ints("a", pairs.map(_._1).toArray),
                WideInput.strings("b", pairs.map(_._2).toArray),
              ),
            )
          def close(): Unit =
            if open.compareAndSet(true, false) then
              val _ = closed.incrementAndGet()

  /**
   * Yields one batch after the query token fires. The wait follows the token, so a short timeout
   * is what ends it.
   */
  private def pausing(closed: AtomicInteger, token: CancellationToken): TableSource =
    new TableSource:
      val schema: Vector[ColumnField] = TableSourceExternal.this.schema
      def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
        val _ = projection
        val _ = limit
        new ColumnarCursor:
          private val open = new AtomicBoolean(true)
          private val served = new AtomicBoolean(false)
          def hasNext: Boolean = open.get() && !served.get()
          def next(): ColumnarBatch =
            if !hasNext then throw new NoSuchElementException("columnar cursor is exhausted")
            val _ = served.set(true)
            val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L)
            while !token.isCancelled && System.nanoTime() < deadline do
              LockSupport.parkNanos(1_000_000L)
            if !token.isCancelled then fail("the query timeout did not fire")
            ColumnarBatch.ofInputs(
              Vector(WideInput.ints("a", Array(1)), WideInput.strings("b", Array("x"))),
            )
          def close(): Unit =
            if open.compareAndSet(true, false) then
              val _ = closed.incrementAndGet()

  /** Ignores limit so the engine must stop and close the cursor itself. */
  private final class FlagCursor(rows: Vector[(Int, String)], closed: AtomicBoolean)
      extends ColumnarCursor:
    private val open = new AtomicBoolean(true)
    private val served = new AtomicBoolean(false)
    def hasNext: Boolean = open.get() && !served.get()
    def next(): ColumnarBatch =
      if !hasNext then throw new NoSuchElementException("columnar cursor is exhausted")
      val _ = served.set(true)
      ColumnarBatch.ofInputs(
        Vector(
          WideInput.ints("a", rows.map(_._1).toArray),
          WideInput.strings("b", rows.map(_._2).toArray),
        ),
      )
    def close(): Unit =
      if open.compareAndSet(true, false) then
        val _ = closed.set(true)
