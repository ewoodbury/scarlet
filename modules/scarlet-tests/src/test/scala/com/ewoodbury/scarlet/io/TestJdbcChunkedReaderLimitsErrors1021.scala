package com.ewoodbury.scarlet.io

import java.lang.reflect.{InvocationHandler, Proxy}
import java.sql.{DriverManager, ResultSet, ResultSetMetaData, SQLException, Types}

import externaluser.JdbcTestSupport
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * JDBC chunked reads: limits, projections and result-set failures.
 *
 * `JdbcBatches` pulls `chunkRows` at a time into fresh builders, so consecutive chunks never share
 * a buffer, and closes the result set exactly once at exhaustion, on a limit, on an explicit
 * close, and on a read failure. A driver failure propagates as an `SQLException` naming the row
 * being pulled, and no partial chunk is published. Valid data agrees with DuckDB.
 * `JdbcTestSupport` covers the happy paths; the test-local proxy stub covers getter and `wasNull`
 * failures the support stub cannot raise.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.Var",
    "org.wartremover.warts.Throw",
  ),
)
final class TestJdbcChunkedReaderLimitsErrors1021
    extends AnyFunSuite
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private def column(name: String, sqlType: Int, typeName: String): JdbcTestSupport.Column =
    new JdbcTestSupport.Column(name, sqlType, typeName)

  private def intStub(rows: Int): (JdbcTestSupport.Stub, ResultSet) =
    val stub = new JdbcTestSupport.Stub(
      Array(column("id", Types.INTEGER, "INTEGER")),
      Array.tabulate(rows)(i => Array[AnyRef](Integer.valueOf(i))),
    )
    (stub, stub.resultSet())

  private def batchInts(batch: ColumnarBatch): Vector[Int] =
    (0 until batch.rowCount).map(i => batch.ints(0)(i)).toVector

  private def scanBatches(
      stub: JdbcTestSupport.Stub,
      chunkRows: Int,
      projection: Option[Seq[String]] = None,
      limit: Option[Long] = None,
  ): Vector[ColumnarBatch] =
    Jdbc.source(stub.resultSet(), chunkRows = chunkRows).scan(projection, limit).toVector

  test("an empty result set publishes no batch and closes once") {
    val (stub, _) = intStub(0)
    val cursor = Jdbc.source(stub.resultSet(), chunkRows = 2).scan(None, None)
    cursor.hasNext shouldBe false
    stub.nextCalls shouldBe 1
    stub.closes shouldBe 1
  }

  test("rows exactly filling chunks publish full batches") {
    val (stub, _) = intStub(4)
    val batches = scanBatches(stub, chunkRows = 2)
    batches.map(_.rowCount) shouldBe Vector(2, 2)
    batches.flatMap(batchInts) shouldBe Vector(0, 1, 2, 3)
    stub.nextCalls shouldBe 5
    stub.closes shouldBe 1
  }

  test("rows crossing a chunk boundary publish a short last batch") {
    val (stub, _) = intStub(5)
    val batches = scanBatches(stub, chunkRows = 2)
    batches.map(_.rowCount) shouldBe Vector(2, 2, 1)
    batches.flatMap(batchInts) shouldBe Vector(0, 1, 2, 3, 4)
    stub.nextCalls shouldBe 6
    stub.closes shouldBe 1
  }

  test("consecutive chunks do not share overwritten buffers") {
    val (stub, _) = intStub(5)
    val cursor = Jdbc.source(stub.resultSet(), chunkRows = 2).scan(None, None)
    val first = cursor.next()
    val before = batchInts(first)
    val rest = cursor.toVector
    batchInts(first) shouldBe before
    first.rowCount shouldBe 2
    rest.map(_.rowCount) shouldBe Vector(2, 1)
    stub.closes shouldBe 1
  }

  test("a limit of zero pulls nothing and closes once") {
    val (stub, _) = intStub(3)
    val cursor = Jdbc.source(stub.resultSet(), chunkRows = 2).scan(None, Some(0L))
    cursor.hasNext shouldBe false
    stub.nextCalls shouldBe 0
    stub.closes shouldBe 1
  }

  test("a limit of one pulls one row") {
    val (stub, _) = intStub(5)
    val batches = scanBatches(stub, chunkRows = 2, limit = Some(1L))
    batches.map(_.rowCount) shouldBe Vector(1)
    batches.flatMap(batchInts) shouldBe Vector(0)
    stub.nextCalls shouldBe 1
    stub.closes shouldBe 1
  }

  test("a limit exactly the chunk size pulls one full chunk") {
    val (stub, _) = intStub(5)
    val batches = scanBatches(stub, chunkRows = 2, limit = Some(2L))
    batches.map(_.rowCount) shouldBe Vector(2)
    batches.flatMap(batchInts) shouldBe Vector(0, 1)
    stub.nextCalls shouldBe 2
    stub.closes shouldBe 1
  }

  test("a limit past the end reads to exhaustion and closes once") {
    val (stub, _) = intStub(5)
    val batches = scanBatches(stub, chunkRows = 2, limit = Some(99L))
    batches.map(_.rowCount) shouldBe Vector(2, 2, 1)
    batches.flatMap(batchInts) shouldBe Vector(0, 1, 2, 3, 4)
    stub.nextCalls shouldBe 6
    stub.closes shouldBe 1
  }

  test("a projection reorders columns and reads only projected cells") {
    val stub = new JdbcTestSupport.Stub(
      Array(
        column("a", Types.INTEGER, "INTEGER"),
        column("b", Types.VARCHAR, "VARCHAR"),
        column("c", Types.INTEGER, "INTEGER"),
      ),
      Array.tabulate(4)(i => Array[AnyRef](Integer.valueOf(i), s"v$i", Integer.valueOf(10 + i))),
    )
    val batches = scanBatches(stub, chunkRows = 2, projection = Some(Seq("c", "a")))
    batches.map(_.fields.map(_.name)) shouldBe Vector(Vector("c", "a"), Vector("c", "a"))
    batches.flatMap(batch => (0 until batch.rowCount).map(i => batch.ints(0)(i))) shouldBe
      Vector(10, 11, 12, 13)
    batches.flatMap(batch => (0 until batch.rowCount).map(i => batch.ints(1)(i))) shouldBe
      Vector(0, 1, 2, 3)
    stub.columnReads(0) shouldBe 4
    stub.columnReads(1) shouldBe 0
    stub.columnReads(2) shouldBe 4
    stub.closes shouldBe 1
  }

  test("a projected limit reads only the projected column up to the limit") {
    val stub = new JdbcTestSupport.Stub(
      Array(
        column("a", Types.INTEGER, "INTEGER"),
        column("b", Types.VARCHAR, "VARCHAR"),
        column("c", Types.INTEGER, "INTEGER"),
      ),
      Array.tabulate(6)(i => Array[AnyRef](Integer.valueOf(i), s"v$i", Integer.valueOf(10 + i))),
    )
    val batches = scanBatches(stub, chunkRows = 2, projection = Some(Seq("b")), limit = Some(3L))
    batches.flatMap(batch => (0 until batch.rowCount).map(i => batch.strings(0)(i))) shouldBe
      Vector("v0", "v1", "v2")
    stub.columnReads(0) shouldBe 0
    stub.columnReads(1) shouldBe 3
    stub.columnReads(2) shouldBe 0
    stub.nextCalls shouldBe 3
    stub.closes shouldBe 1
  }

  test("NULL beside primitive zero values stays NULL") {
    val stub = new JdbcTestSupport.Stub(
      Array(
        column("i", Types.INTEGER, "INTEGER"),
        column("b", Types.BOOLEAN, "BOOLEAN"),
        column("d", Types.DOUBLE, "DOUBLE"),
      ),
      Array(
        Array[AnyRef](Integer.valueOf(0), Boolean.box(false), java.lang.Double.valueOf(0.0d)),
        Array[AnyRef](null, null, null),
        Array[AnyRef](Integer.valueOf(1), Boolean.box(true), java.lang.Double.valueOf(1.5d)),
      ),
    )
    val rows = Dataset.fromSource(Jdbc.source(stub.resultSet(), chunkRows = 2)).collect().toList
    rows.map(_.cells) shouldBe List(
      Vector(Cell.Int32(0), Cell.Bool(false), Cell.Float64(0.0d)),
      Vector(Cell.Null, Cell.Null, Cell.Null),
      Vector(Cell.Int32(1), Cell.Bool(true), Cell.Float64(1.5d)),
    )
    stub.closes shouldBe 1
  }

  test("NULL beside primitive zero values agrees with DuckDB") {
    val expected = List(
      Vector(Cell.Int32(0), Cell.Bool(false), Cell.Float64(0.0d)),
      Vector(Cell.Null, Cell.Null, Cell.Null),
      Vector(Cell.Int32(1), Cell.Bool(true), Cell.Float64(1.5d)),
    )
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val rs = statement.executeQuery(
          "select 0 as k, 0 as i, false as b, 0.0 as d union all " +
            "select 1, null::integer, null::boolean, null::double union all " +
            "select 2, 1, true, 1.5 order by k",
        )
        try
          def loop(acc: List[List[Cell]]): List[List[Cell]] =
            if rs.next() then
              val values = (2 to 4).map { ordinal =>
                val cell =
                  ordinal match
                    case 2 => Cell.Int32(rs.getInt(ordinal))
                    case 3 => Cell.Bool(rs.getBoolean(ordinal))
                    case _ => Cell.Float64(rs.getDouble(ordinal))
                if rs.wasNull() then Cell.Null else cell
              }
              loop(values.toList :: acc)
            else acc
          loop(List.empty).reverse shouldBe expected
        finally rs.close()
      finally statement.close()
    finally connection.close()
  }

  test("an explicit close closes the result set exactly once and ends the stream") {
    val (stub, _) = intStub(10)
    val cursor = Jdbc.source(stub.resultSet(), chunkRows = 2).scan(None, None)
    val first = cursor.next()
    first.rowCount shouldBe 2
    cursor.close()
    stub.closes shouldBe 1
    cursor.close()
    stub.closes shouldBe 1
    cursor.hasNext shouldBe false
    intercept[NoSuchElementException] {
      cursor.next()
    }
  }

  test("a next failure names the row being pulled, publishes no chunk, and closes once") {
    val (stub, _) = intStub(5)
    stub.failAtNext = 1
    val failure = intercept[SQLException] {
      Dataset.fromSource(Jdbc.source(stub.resultSet(), chunkRows = 2)).collect()
    }
    failure.getMessage should include("JDBC read failed while pulling row 2")
    stub.nextCalls shouldBe 2
    stub.closes shouldBe 1
  }

  private final case class Col(name: String, sqlType: Int, typeName: String)

  private final class FailingStub(
      cols: Array[Col],
      data: Array[Array[AnyRef]],
      failGetterAtRow: Int = -1,
      failWasNull: Boolean = false,
  ):
    var nextCalls = 0
    var closes = 0
    private var rowIndex = 0
    private var closed = false
    private var wasNullFlag = false

    def resultSet(): ResultSet =
      val handler: InvocationHandler = (proxy, method, args) =>
        method.getName match
          case "close" =>
            closes += 1
            closed = true
            null
          case "isClosed" => Boolean.box(closed)
          case "getMetaData" => metaData()
          case "wasNull" =>
            if failWasNull then throw new SQLException("wasNull boom")
            else Boolean.box(wasNullFlag)
          case "next" =>
            nextCalls += 1
            if rowIndex >= data.length then false
            else
              rowIndex += 1
              true
          case name if name.startsWith("get") && args != null && args.length >= 1 =>
            val ordinal = args(0).asInstanceOf[java.lang.Integer].intValue
            if rowIndex < 1 then throw new SQLException("next not called")
            if rowIndex == failGetterAtRow then
              throw new SQLException(s"$name boom at row $rowIndex")
            val value = data(rowIndex - 1)(ordinal - 1)
            wasNullFlag = value == null
            if value == null then
              name match
                case "getInt" => Integer.valueOf(0)
                case "getLong" => java.lang.Long.valueOf(0L)
                case "getBoolean" => Boolean.box(false)
                case "getDouble" => java.lang.Double.valueOf(0.0d)
                case _ => null
            else value
          case "toString" => "FailingStubResultSet"
          case "hashCode" => Integer.valueOf(System.identityHashCode(proxy))
          case "equals" => Boolean.box(proxy eq args(0))
          case other => throw new UnsupportedOperationException(s"ResultSet.$other")
      Proxy
        .newProxyInstance(
          classOf[ResultSet].getClassLoader,
          Array[Class[?]](classOf[ResultSet]),
          handler,
        )
        .asInstanceOf[ResultSet]

    private def metaData(): ResultSetMetaData =
      val handler: InvocationHandler = (_, method, args) =>
        method.getName match
          case "getColumnCount" => Integer.valueOf(cols.length)
          case "getColumnLabel" | "getColumnName" =>
            cols(args(0).asInstanceOf[java.lang.Integer].intValue - 1).name
          case "getColumnType" =>
            Integer.valueOf(cols(args(0).asInstanceOf[java.lang.Integer].intValue - 1).sqlType)
          case "getColumnTypeName" =>
            cols(args(0).asInstanceOf[java.lang.Integer].intValue - 1).typeName
          case "getPrecision" | "getScale" => Integer.valueOf(0)
          case "toString" => "FailingStubMeta"
          case _ => throw new UnsupportedOperationException(method.getName)
      Proxy
        .newProxyInstance(
          classOf[ResultSetMetaData].getClassLoader,
          Array[Class[?]](classOf[ResultSetMetaData]),
          handler,
        )
        .asInstanceOf[ResultSetMetaData]

  test("a getter failure names the row being pulled and closes once") {
    val stub = new FailingStub(
      Array(Col("id", Types.INTEGER, "INTEGER")),
      Array.tabulate(4)(i => Array[AnyRef](Integer.valueOf(i))),
      failGetterAtRow = 2,
    )
    val failure = intercept[SQLException] {
      Dataset.fromSource(Jdbc.source(stub.resultSet(), chunkRows = 2)).collect()
    }
    failure.getMessage should include("JDBC read failed while pulling row 2")
    failure.getCause.getMessage should include("getInt boom at row 2")
    stub.closes shouldBe 1
  }

  test("a wasNull failure names the row being pulled and closes once") {
    val stub = new FailingStub(
      Array(Col("id", Types.INTEGER, "INTEGER")),
      Array.tabulate(3)(i => Array[AnyRef](Integer.valueOf(i))),
      failWasNull = true,
    )
    val failure = intercept[SQLException] {
      Dataset.fromSource(Jdbc.source(stub.resultSet(), chunkRows = 2)).collect()
    }
    failure.getMessage should include("JDBC read failed while pulling row 1")
    failure.getCause.getMessage should include("wasNull boom")
    stub.closes shouldBe 1
  }
