package externaluser

import java.nio.file.Files
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import java.util.concurrent.locks.LockSupport

import scala.concurrent.duration.{FiniteDuration, MILLISECONDS}

import com.example.MemoryTable
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.io.{CsvReader, NdjsonReader}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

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
    val lazyRows = Dataset.fromSource(new MemoryTable(pairs)).collect().toVector
    val eager = Dataset
      .fromColumns(
        Vector(
          Column.int32("a", pairs.map(_._1).toArray),
          Column.utf8("b", pairs.map(_._2).toArray),
        ),
      )
      .collect()
      .toVector
    lazyRows shouldBe eager
  }

  test("SQL reads a source and explain does not scan it") {
    val scans = new AtomicInteger(0)
    val source = recording(scans)
    Sql.explain("select a from t", Map("t" -> Dataset.fromSource(source)))
    scans.get() shouldBe 0
    val rows = rowsOf(Sql.run("select a from t", Map("t" -> Dataset.fromSource(source))))
    cells(rows) shouldBe pairs.map(pair => Vector(Cell.Int32(pair._1)))
    scans.get() shouldBe 1
  }

  test("a mixed SQL map accepts a source beside a collection") {
    val source = new MemoryTable(pairs)
    val other = Dataset.fromColumns(
      Vector(Column.int32("a", Array(9)), Column.utf8("b", Array("nine"))),
    )
    val rows = rowsOf(
      Sql.run(
        "select a from t",
        Map[String, Dataset[Row]]("t" -> Dataset.fromSource(source), "u" -> other),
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
          case "a" => Column.int32("a", kept.map(_._1).toArray)
          case "b" => Column.utf8("b", kept.map(_._2).toArray)
          case "c" => Column.int32("c", kept.map(pair => pair._1 * 10).toArray)
          case other =>
            throw new IllegalArgumentException(s"column $other is not in the table")
        }
        val _ = limit
        ColumnarCursor.of(Vector(Column.batch(inputs)))
    val rows =
      rowsOf(Sql.run("select b from t where a > 1", Map("t" -> Dataset.fromSource(source))))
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
    val rows =
      rowsOf(Sql.run("select a, b from t limit 2", Map("t" -> Dataset.fromSource(source))))
    cells(rows) shouldBe pairs.take(2).map { case (a, b) =>
      Vector(Cell.Int32(a), Cell.Utf8(b))
    }
    seen.get() shouldBe Some(2L)
  }

  test("limit is not pushed through a sort") {
    val seen = new AtomicReference[Option[Long]](None)
    val source = recording(new AtomicInteger(0), limitSeen = seen)
    val _ = rowsOf(
      Sql.run("select a from t order by a desc limit 1", Map("t" -> Dataset.fromSource(source))),
    )
    seen.get() shouldBe Option.empty[Long]
  }

  test("the cursor closes on success, failure, cancellation, and timeout") {
    val closed = new AtomicInteger(0)
    val source = closing(closed, failOnBatch = false)
    Dataset.fromSource(source).collect()
    closed.get() shouldBe 1

    val failed = new AtomicInteger(0)
    val boom = closing(failed, failOnBatch = true)
    an[IllegalArgumentException] should be thrownBy Dataset.fromSource(boom).collect()
    failed.get() shouldBe 1

    val cancelledClose = new AtomicInteger(0)
    val token = new CancellationToken
    val cancelled = closing(cancelledClose, failOnBatch = false, onScan = () => token.cancel())
    an[java.util.concurrent.CancellationException] should be thrownBy {
      Dataset
        .fromSource(cancelled)
        .collect(QueryOptions(cancellation = Some(token)))
    }
    cancelledClose.get() shouldBe 1

    val timedClose = new AtomicInteger(0)
    val timeoutToken = new CancellationToken
    val slow = pausing(timedClose, timeoutToken)
    an[java.util.concurrent.TimeoutException] should be thrownBy {
      Dataset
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
    Dataset.fromSource(source).take(2) should have size 2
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
        Dataset.fromSource(CsvReader.source(csv, schema, chunkRows = 2)).collect().toVector
      csvLazy shouldBe csvEager
      val ndEager = NdjsonReader.read(ndjson, schema).collect().toVector
      val ndLazy =
        Dataset
          .fromSource(NdjsonReader.source(ndjson, schema, chunkRows = 2))
          .collect()
          .toVector
      ndLazy shouldBe ndEager
      val projected = rowsOf(
        Sql.run(
          "select b from t limit 2",
          Map("t" -> Dataset.fromSource(CsvReader.source(csv, schema, chunkRows = 2))),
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
    val lazyRows = Dataset.fromSource(source)
    lazyRows.count() shouldBe 4L
    lazyRows.countMeasured().result shouldBe 4L
    Sql.run(
      "select count(*) from t",
      Map[String, Dataset[Row]]("t" -> Dataset.fromSource(source)),
    ) match
      case QueryResult.Value(Some(value), _) => value shouldBe 4L
      case QueryResult.Value(None, _) => fail("expected a scalar")
      case QueryResult.Rows(_) => fail("expected a scalar")
    lazyRows
      .filter((row: Row) => row.cells.headOption.contains(Cell.Int32(2)) == false)
      .collect()
      .size shouldBe 3
    lazyRows.map((row: Row) => row).filter((_: Row) => true).collect().size shouldBe 4
    lazyRows.take(4).size shouldBe 4
    lazyRows.count() shouldBe 4L
    lazyRows.collect().size shouldBe 4
    lazyRows.distinct().count() shouldBe 4L
    lazyRows.union(lazyRows).count() shouldBe 8L
  }

  test("a filter and limit stream batches and close the cursor early") {
    val pulled = new AtomicInteger(0)
    val closed = new AtomicInteger(0)
    val source = batched((1 to 20).toVector, 2, pulled, closed, _ => ())
    val rows = rowsOf(
      Sql.run(
        "select a from t where a >= 5 limit 1",
        Map[String, Dataset[Row]]("t" -> Dataset.fromSource(source)),
      ),
    )
    cells(rows) shouldBe Vector(Vector(Cell.Int32(5)))
    pulled.get() should be <= 3
    closed.get() shouldBe 1
  }

  test("a predicate hint is offered and the residual filter still runs") {
    val seen = new AtomicReference[Option[TablePredicate]](None)
    val base = new MemoryTable(pairs)
    val source = new TableSource:
      val schema: Vector[ColumnField] = base.schema
      def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
        base.scan(projection, limit)
      override def scan(
          projection: Option[Seq[String]],
          limit: Option[Long],
          predicate: Option[TablePredicate],
      ): ColumnarCursor =
        val _ = seen.set(predicate)
        scan(projection, limit)
    val rows =
      rowsOf(
        Sql.run(
          "select a from t where a > 1",
          Map[String, Dataset[Row]]("t" -> Dataset.fromSource(source)),
        ),
      )
    cells(rows) shouldBe Vector(
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
      Vector(Cell.Int32(4)),
    )
    seen.get() shouldBe Some(TablePredicate.Compare("a", TableCompareOp.Gt, Cell.Int32(1)))
  }

  test("explain reports the pushed projection, predicates, and limit") {
    val source = new MemoryTable(pairs)
    val filtered =
      Sql.explain(
        "select a from t where a > 1 limit 1",
        Map[String, Dataset[Row]]("t" -> Dataset.fromSource(source)),
      )
    filtered should include(
      "pushdown:\n  scan 0:\n    projection: a\n    predicates: a > 1\n    limit: none",
    )
    val limited = Sql.explain(
      "select a from t limit 2",
      Map[String, Dataset[Row]]("t" -> Dataset.fromSource(source)),
    )
    limited should include(
      "pushdown:\n  scan 0:\n    projection: a\n    predicates: none\n    limit: 2",
    )
    val ordered =
      Sql.explain(
        "select a from t order by a desc limit 1",
        Map[String, Dataset[Row]]("t" -> Dataset.fromSource(source)),
      )
    ordered should include("    predicates: none\n    limit: none")
    val bare = Dataset.fromSource(source).explain()
    bare should include(
      "pushdown:\n  scan 0:\n    projection: none\n    predicates: none\n    limit: none",
    )
  }

  private def batched(
      ids: Vector[Int],
      batchSize: Int,
      pulled: AtomicInteger,
      closed: AtomicInteger,
      onPredicate: Option[TablePredicate] => Unit,
  ): TableSource =
    new TableSource:
      val schema: Vector[ColumnField] = TableSourceExternal.this.schema
      def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
        scan(projection, limit, None)
      override def scan(
          projection: Option[Seq[String]],
          limit: Option[Long],
          predicate: Option[TablePredicate],
      ): ColumnarCursor =
        val _ = limit
        onPredicate(predicate)
        val names = projection.map(_.toVector).getOrElse(schema.map(_.name))
        val chunks = ids.grouped(batchSize).toVector
        new ColumnarCursor:
          private val at = new AtomicInteger(0)
          private val open = new AtomicBoolean(true)
          def hasNext: Boolean = open.get() && at.get() < chunks.length
          def next(): ColumnarBatch =
            if !hasNext then throw new NoSuchElementException("columnar cursor is exhausted")
            val index = at.getAndIncrement()
            val _ = pulled.incrementAndGet()
            val chunk = chunks.lift(index).getOrElse(Vector.empty[Int])
            val columns = names.map {
              case "a" => Column.int32("a", chunk.toArray)
              case "b" => Column.utf8("b", chunk.map(value => s"s$value").toArray)
              case other =>
                throw new IllegalArgumentException(s"column $other is not in the table")
            }
            Column.batch(columns)
          def close(): Unit =
            if open.compareAndSet(true, false) then
              val _ = closed.incrementAndGet()

  test("joins and subqueries read TableSource scans without draining the stream") {
    val left = new MemoryTable(pairs)
    val rightPairs = Vector((2, "two"), (4, "four"), (5, "five"))
    val right = new MemoryTable(rightPairs)
    val tables: Map[String, Dataset[Row]] =
      Map("t" -> Dataset.fromSource(left), "u" -> Dataset.fromSource(right))
    def eager(rows: Vector[(Int, String)]): Dataset[Row] =
      Dataset.fromColumns(
        Vector(
          Column.int32("a", rows.map(_._1).toArray),
          Column.utf8("b", rows.map(_._2).toArray),
        ),
      )
    val eagerTables = Map("t" -> eager(pairs), "u" -> eager(rightPairs))
    def rowsOfSql(sql: String): Set[Vector[Cell]] =
      rowsOf(Sql.run(sql, tables)).collect().map(_.cells).toSet
    def rowsOfEager(sql: String): Set[Vector[Cell]] =
      Sql.run(sql, eagerTables) match
        case QueryResult.Rows(rows) => rows.collect().map(_.cells).toSet
        case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")
        case QueryResult.Value(None, _) => fail("expected a scalar value")
    val queries = Vector(
      "select t.a, u.b from t join u on t.a = u.a",
      "select t.a, u.b from t left join u on t.a = u.a",
      "select a from t where a in (select a from u)",
      "select a from t where exists (select 1 from u where u.a = t.a)",
    )
    queries.foreach { sql =>
      withClue(s"$sql: ") {
        rowsOfSql(sql) shouldBe rowsOfEager(sql)
      }
    }
    // Pin two of the sets directly, so a wrong SQL semantic cannot fail identically on
    // both sides of the comparison above.
    rowsOfSql("select t.a, u.b from t join u on t.a = u.a") shouldBe
      Set(
        Vector(Cell.Int32(2), Cell.Utf8("two")),
        Vector(Cell.Int32(4), Cell.Utf8("four")),
      )
    rowsOfSql("select a from t where exists (select 1 from u where u.a = t.a)") shouldBe
      Set(Vector(Cell.Int32(2)), Vector(Cell.Int32(4)))
  }

  test("empty TableSource scans keep their schema for group by and order by") {
    val empty = new TableSource:
      val schema: Vector[ColumnField] = TableSourceExternal.this.schema
      def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
        val _ = (projection, limit)
        ColumnarCursor.of(Vector.empty)
    rowsOf(
      Sql.run(
        "select b, count(*) from t group by b",
        Map[String, Dataset[Row]]("t" -> Dataset.fromSource(empty)),
      ),
    )
      .collect()
      .isEmpty shouldBe true
    rowsOf(
      Sql.run(
        "select a from t order by a",
        Map[String, Dataset[Row]]("t" -> Dataset.fromSource(empty)),
      ),
    )
      .collect()
      .isEmpty shouldBe true
  }

  test("UNION and UNION ALL over empty TableSource scans keep projected schema") {
    val empty = emptySource
    val source = new MemoryTable(pairs)
    val eagerEmpty = Dataset.fromColumns(
      Vector(Column.int32("a", Array.empty[Int]), Column.utf8("b", Array.empty[String])),
    )
    val eagerSource = Dataset.fromColumns(
      Vector(
        Column.int32("a", pairs.map(_._1).toArray),
        Column.utf8("b", pairs.map(_._2).toArray),
      ),
    )
    val lazyLeft = Map[String, Dataset[Row]](
      "t" -> Dataset.fromSource(empty),
      "u" -> Dataset.fromSource(source),
    )
    val lazyRight = Map[String, Dataset[Row]](
      "t" -> Dataset.fromSource(source),
      "u" -> Dataset.fromSource(empty),
    )
    val eagerLeft = Map("t" -> eagerEmpty, "u" -> eagerSource)
    val eagerRight = Map("t" -> eagerSource, "u" -> eagerEmpty)
    // 1435: spill is on by default, and the spilled distinct path does not keep first-seen
    // order, so compare the rows (with duplicates) without relying on their order.
    def unordered(
        rows: Vector[(Vector[String], Vector[Cell])],
    ): Vector[(Vector[String], Vector[Cell])] =
      rows.sortBy(_._2.mkString)
    Vector("UNION", "UNION ALL").foreach { operator =>
      val sql = s"select a from t $operator select a from u"
      withClue(s"$sql: ") {
        unordered(resultRows(Sql.run(sql, lazyLeft))) shouldBe unordered(
          resultRows(Sql.run(sql, eagerLeft)),
        )
        unordered(resultRows(Sql.run(sql, lazyRight))) shouldBe unordered(
          resultRows(Sql.run(sql, eagerRight)),
        )
      }
    }
  }

  test("LEFT JOIN against an empty TableSource keeps the projected schema") {
    val empty = emptySource
    val source = new MemoryTable(pairs)
    val eagerT = Dataset.fromColumns(
      Vector(
        Column.int32("a", pairs.map(_._1).toArray),
        Column.utf8("b", pairs.map(_._2).toArray),
      ),
    )
    val sql = "select x.a, y.b from t as x left join u as y on x.a = y.a"
    val expected = pairs
      .map { case (a, _) =>
        (Vector("a", "b"), Vector(Cell.Int32(a), Cell.Null))
      }
      .sortBy(row =>
        row._2.headOption match
          case Some(Cell.Int32(value)) => value
          case _ => 0,
      )
    def check(result: QueryResult): Unit =
      val rows = resultRows(result)
      rows.map(_._1).foreach(_ shouldBe Vector("a", "b"))
      rows.map(row => row._2.size).foreach(_ shouldBe 2)
      rows.sortBy(row =>
        row._2.headOption match
          case Some(Cell.Int32(value)) => value
          case _ => 0,
      ) shouldBe expected
    check(
      Sql.run(
        sql,
        Map[String, Dataset[Row]](
          "t" -> Dataset.fromSource(source),
          "u" -> Dataset.fromSource(empty),
        ),
      ),
    )
    check(
      Sql.run(
        sql,
        Map[String, Dataset[Row]]("t" -> eagerT, "u" -> Dataset.fromSource(empty)),
      ),
    )
  }

  test("an empty TableSource with projection and limit keeps its schema") {
    val empty = emptySource
    val eagerEmpty = Dataset.fromColumns(
      Vector(Column.int32("a", Array.empty[Int]), Column.utf8("b", Array.empty[String])),
    )
    val sql = "select b from t limit 2"
    def shape(result: QueryResult): Vector[(Vector[String], Int)] = result match
      case QueryResult.Rows(rows) =>
        rows.collectColumns().map(batch => (batch.fields.map(_.name), batch.rowCount))
      case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")
      case QueryResult.Value(None, _) => fail("expected a scalar value")
    val lazyShape =
      shape(Sql.run(sql, Map[String, Dataset[Row]]("t" -> Dataset.fromSource(empty))))
    val eagerShape = shape(Sql.run(sql, Map("t" -> eagerEmpty)))
    lazyShape shouldBe eagerShape
    lazyShape shouldBe Vector((Vector("b"), 0))
  }

  private def emptySource: TableSource =
    new TableSource:
      val schema: Vector[ColumnField] = TableSourceExternal.this.schema
      def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
        val _ = (projection, limit)
        ColumnarCursor.of(Vector.empty)

  private def resultRows(result: QueryResult): Vector[(Vector[String], Vector[Cell])] =
    result match
      case QueryResult.Value(None, _) => fail("expected a scalar value")
      case QueryResult.Rows(rows) =>
        rows.collect().toVector.map(row => (row.fields.map(_.name), row.cells))
      case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")

  private def cells(rows: Dataset[Row]): Vector[Vector[Cell]] =
    rows.collect().toVector.map(_.cells)

  private def rowsOf(result: QueryResult): Dataset[Row] = result match
    case QueryResult.Rows(rows) => rows
    case QueryResult.Value(Some(_), _) => fail("expected rows")

    case QueryResult.Value(None, _) => fail("expected a scalar value")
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
            Column.batch(
              Vector(
                Column.int32("a", pairs.map(_._1).toArray),
                Column.utf8("b", pairs.map(_._2).toArray),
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
            Column.batch(
              Vector(Column.int32("a", Array(1)), Column.utf8("b", Array("x"))),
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
      Column.batch(
        Vector(
          Column.int32("a", rows.map(_._1).toArray),
          Column.utf8("b", rows.map(_._2).toArray),
        ),
      )
    def close(): Unit =
      if open.compareAndSet(true, false) then
        val _ = closed.set(true)
