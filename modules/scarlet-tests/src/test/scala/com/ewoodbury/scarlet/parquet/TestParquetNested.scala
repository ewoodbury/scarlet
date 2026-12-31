package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.sql.{Connection, DriverManager}

import scala.jdk.CollectionConverters.*

import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** Structs, lists and maps in Parquet files, against DuckDB reading the same files. */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.AsInstanceOf",
  ),
)
final class TestParquetNested extends AnyFunSuite with Matchers with BeforeAndAfterAll:

  private var dir: Path = null
  private var connection: Connection = null

  override def beforeAll(): Unit =
    super.beforeAll()
    dir = Files.createTempDirectory("scarlet-parquet-nested")
    connection = DriverManager.getConnection("jdbc:duckdb:")

  override def afterAll(): Unit =
    try
      connection.close()
      val walk = Files.walk(dir)
      try walk.iterator().asScala.toVector.reverse.foreach(Files.delete)
      finally walk.close()
    finally super.afterAll()

  private def execute(sql: String): Unit =
    val statement = connection.createStatement()
    try
      val _ = statement.execute(sql)
    finally statement.close()

  /** A value of DuckDB as text. The driver does not keep the order of a map, so it is sorted. */
  private def text(value: Any): String = value match
    case null => "null"
    case row: java.sql.Struct =>
      row.getAttributes.toVector.map(text).mkString("{", ", ", "}")
    case values: java.sql.Array =>
      values.getArray match
        case items: Array[?] => items.toVector.map(text).mkString("[", ", ", "]")
        case other => fail(s"unexpected $other")
    case entries: java.util.Map[?, ?] =>
      entries.asScala.toVector
        .map((k, v) => s"${text(k)}=${text(v)}")
        .sorted
        .mkString("<", ", ", ">")
    case number: java.math.BigDecimal => number.stripTrailingZeros.toPlainString
    case at: java.sql.Timestamp => at.toLocalDateTime.toString
    case found: String => s"'$found'"
    case other => String.valueOf(other)

  private def cell(value: Cell): String = value match
    case Cell.Null => "null"
    case Cell.Struct(row) => row.cells.map(cell).mkString("{", ", ", "}")
    case Cell.List(values) => values.map(cell).mkString("[", ", ", "]")
    case Cell.Map(entries) =>
      entries.map((k, v) => s"${cell(k)}=${cell(v)}").sorted.mkString("<", ", ", ">")
    case Cell.Int32(v) => text(v)
    case Cell.Int64(v) => text(v)
    case Cell.Float64(v) => text(v)
    case Cell.Float32(v) => text(v)
    case Cell.Bool(v) => text(v)
    case Cell.Utf8(v) => text(v)
    case Cell.Decimal(_, scale, v) => text(java.math.BigDecimal.valueOf(v, scale))
    case Cell.Date(days) => java.time.LocalDate.ofEpochDay(days.toLong).toString
    case Cell.Timestamp(micros) =>
      java.time.LocalDateTime
        .ofEpochSecond(
          Math.floorDiv(micros, 1000000L),
          (Math.floorMod(micros, 1000000L) * 1000L).toInt,
          java.time.ZoneOffset.UTC,
        )
        .toString
    case Cell.Uuid(msb, lsb) => java.util.UUID(msb, lsb).toString
    case other => fail(s"unexpected $other")

  private def duck(sql: String, path: Path): Vector[String] =
    val statement = connection.createStatement()
    try
      val rows = statement.executeQuery(s"with t as (select * from read_parquet('$path')) $sql")
      val width = rows.getMetaData.getColumnCount
      Iterator
        .continually(rows)
        .takeWhile(_.next())
        .map(row => (1 to width).map(at => text(row.getObject(at))).mkString("|"))
        .toVector
    finally statement.close()

  private def run(sql: String, path: Path): Vector[String] =
    Sql.run(sql, Map("t" -> Dataset.fromSource(ParquetReader.source(path)))) match
      case QueryResult.Rows(found) => found.collect().map(_.cells.map(cell).mkString("|")).toVector
      case QueryResult.Value(value, _) => Vector(value.fold("null")(found => text(found)))

  /** Fails with every query that differs, so that one run shows all of them. */
  private def same(path: Path, queries: String*): Unit =
    val wrong = queries.flatMap { sql =>
      val expected = duck(sql, path)
      try
        val found = run(sql, path)
        if found == expected then None
        else
          val at = found.zipAll(expected, "no row", "no row").indexWhere(_ != _)
          Some(s"$sql\n  row $at: ${found.lift(at)}\n  not ${expected.lift(at)}")
      catch
        case error: Exception =>
          val from = error.getStackTrace.slice(2, 5).mkString(" < ")
          Some(s"$sql\n  ${error.getMessage} $from")
    }
    withClue(wrong.mkString(s"$path\n", "\n", "\n"))(wrong shouldBe empty)

  private def resource(name: String): Path =
    Path.of(getClass.getResource(s"/parquet/nested/$name").toURI)

  test("every small file gives the values DuckDB reads") {
    Vector(
      "empty",
      "encoding-v1-snappy",
      "encoding-v2-zstd",
      "list-list",
      "list-maps",
      "list-scalars",
      "list-struct",
      "map-list-values",
      "map-scalar",
      "map-struct-values",
      "mixed",
      "struct-list",
      "struct-scalars",
      "struct-struct",
    ).foreach { name =>
      same(
        resource(s"$name.parquet"),
        "select * from t order by id",
        "select * from t where id > 2 order by id desc",
        "select id from t order by id",
        "select count(*) from t",
      )
    }
  }

  /** `rows` rows with nulls and empty lists at each level, and lists of very different lengths. */
  private def deep(rows: Int): String =
    s"""SELECT i::INTEGER AS id, (i % 13)::INTEGER AS bucket,
       |CASE WHEN i % 7 = 0 THEN NULL ELSE {'n': CASE WHEN i % 5 = 0 THEN NULL ELSE i END,
       |  'name': CASE WHEN i % 11 = 0 THEN NULL ELSE 'name-' || (i % 40) END,
       |  'at': TIMESTAMP '2021-01-01 00:00:00' + INTERVAL 1 SECOND * i,
       |  'price': (i * 0.01)::DECIMAL(12, 2),
       |  'inner': CASE WHEN i % 3 = 0 THEN NULL ELSE {'ok': i % 2 = 0, 'day': DATE '2020-01-01' + (i % 900)::INTEGER} END} END AS s,
       |CASE WHEN i % 6 = 0 THEN NULL WHEN i % 6 = 1 THEN [] ELSE
       |  list_transform(range(i % 9), lambda x: CASE WHEN (x + i) % 4 = 0 THEN NULL ELSE x * i END) END AS l,
       |CASE WHEN i % 10 = 0 THEN NULL ELSE list_transform(range(i % 5), lambda x:
       |  CASE WHEN (x + i) % 5 = 0 THEN NULL ELSE list_transform(range(x), lambda y:
       |    CASE WHEN y = 1 THEN NULL ELSE 'v' || (y * i % 100) END) END) END AS ll,
       |CASE WHEN i % 8 = 0 THEN NULL ELSE list_transform(range(i % 4), lambda x:
       |  CASE WHEN (x + i) % 6 = 0 THEN NULL ELSE {'k': x + i, 'tags': list_transform(range(x), lambda y: y * 0.5::DOUBLE)} END) END AS ls,
       |CASE WHEN i % 9 = 0 THEN NULL ELSE map_from_entries(list_transform(range(i % 4), lambda x:
       |  {'k': 'k' || x, 'v': CASE WHEN x = 2 THEN NULL ELSE {'a': x + i, 'b': range(x)} END})) END AS m
       |FROM range($rows) r(i)""".stripMargin

  private def write(name: String, query: String, options: String): Path =
    val path = dir.resolve(name)
    execute(s"COPY ($query) TO '$path' (FORMAT PARQUET, $options)")
    path

  private val shapes = Vector(
    "select * from t order by id",
    "select id, s from t where bucket = 3 order by id",
    "select id, l, ll from t where id between 4000 and 4200 order by id desc",
    "select m, id from t where bucket = 5 and id > 100 order by id limit 40",
    "select id, ls from t where ls is not null order by id",
    "select id from t where m is null order by id",
    "select id, s from t order by id desc limit 9",
    "select count(*), count(s), count(l), count(ll), count(m) from t",
    "select bucket, count(l) from t group by bucket order by bucket",
    "select a.id, a.ls, b.m from t a join t b on a.id = b.id where b.bucket = 2 order by a.id",
    "select id, l from t where id < 50 union all select id, l from t where id > 9900 order by id",
    "select id, case when bucket = 1 then 'x' else 'y' end, l from t where id < 200 order by id",
    "select distinct bucket from t where l is not null order by bucket",
    "select id, s, row_number() over (partition by bucket order by id) as n from t where id < 400 order by id",
    "select id, sum(id) over (order by id) as n, m from t where id < 300 order by id",
    "select a.id, b.id, b.s from (select id, id - 9000 as k from t) a left join t b on a.k = b.id where a.id > 8990 order by a.id",
    "select a.id, b.ll from t a right join (select ll, id, id * 5 as k from t) b on a.id = b.k where b.id > 1995 and b.id < 2010 order by b.id, a.id",
    "select id, l from t where id in (select id * 3 from t where bucket = 7) order by id",
    "select a.id, a.ls from t a where exists (select 1 from t b where b.bucket = a.id) order by a.id",
    "select a.id, a.s, b.m from (select id, s from t where id > 5) a join (select id, m from t) b on a.id = b.id where a.id < 90 order by a.id",
    "select count(*) from (select id, s, l from t limit 77) x",
    "select id, s from t where s is not null and bucket = 4 order by id limit 5",
    "select bucket, count(s), count(*), max(id) from t group by bucket order by bucket",
    "select id, coalesce(id, 0) + 1 as next, s, l, ll, ls, m from t where id % 1000 = 3 order by id",
    "select x.id, x.s from (select id, s, l from t where bucket < 4) x where x.id > 9000 order by x.id",
  )

  test("large files of every page version and codec give the values DuckDB reads") {
    val query = deep(10000)
    Vector(
      write("v1.parquet", query, "ROW_GROUP_SIZE 2048, PARQUET_VERSION V1, COMPRESSION SNAPPY"),
      write("v2.parquet", query, "ROW_GROUP_SIZE 4096, PARQUET_VERSION V2, COMPRESSION ZSTD"),
      write("one.parquet", query, "ROW_GROUP_SIZE 100000, COMPRESSION UNCOMPRESSED"),
    ).foreach(same(_, shapes*))
  }

  test("the row engine and a limit on input rows give the same values") {
    val path = write("rows-engine.parquet", deep(3000), "ROW_GROUP_SIZE 700")
    val before = EngineConfig.get
    EngineConfig.set(before.copy(columnarExecution = false))
    try same(path, shapes*)
    finally EngineConfig.set(before)
    val rows = Dataset
      .fromSource(ParquetReader.source(path))
      .collect(QueryOptions(maxInputRows = Some(100000L)))
    rows.map(_.cells.map(cell).mkString("|")).toVector shouldBe duck("select * from t", path)
  }

  test("with spilling on, a query gives the same rows or says that nested values cannot spill") {
    val path = write("spill.parquet", deep(3000), "ROW_GROUP_SIZE 700")
    val before = EngineConfig.get
    val outcomes = shapes.map { sql =>
      val expected = duck(sql, path)
      EngineConfig.set(before.copy(spillEnabled = true, spillBudgetBytes = 2048L))
      try
        withClue(s"$sql: ")(run(sql, path) shouldBe expected)
        "rows"
      catch
        case refused: IllegalArgumentException =>
          withClue(s"$sql: ")(refused.getMessage should include("cannot be written to disk"))
          "refused"
      finally EngineConfig.set(before)
    }
    outcomes should contain("rows")
    outcomes should contain("refused")
    // Within the budget nothing goes to disk, so everything works.
    EngineConfig.set(before.copy(spillEnabled = true))
    try same(path, shapes*)
    finally EngineConfig.set(before)
  }

  test("a damaged file fails with a message or gives rows, and nothing else") {
    val random = new scala.util.Random(5)
    def flat(name: String): Path =
      Path.of(getClass.getResource(s"/parquet/$name.parquet").toURI)
    val nested = Vector("pyarrow-v1", "pyarrow-v2", "pyarrow-encodings").map(name =>
      (resource(s"$name.parquet"), Vector("select * from t")),
    )
    val plain = Vector("pages-v1", "pages-v2", "encodings-v1", "encodings-v2").map(name =>
      (
        flat(name),
        Vector(
          "select * from t where name = 'name-5' and id > 10",
          "select name, count(*), sum(n), max(id) from t where n > 3 group by name",
        ),
      ),
    )
    val odd = (nested ++ plain).flatMap { (from, queries) =>
      val bytes = Files.readAllBytes(from)
      Vector
        .tabulate(150) { round =>
          val broken = bytes.clone()
          // The footer is at the end. Half of the changes go there.
          val first = if round % 2 == 0 then broken.length - 6000 else 4
          (0 to round % 3).foreach { _ =>
            broken(first + random.nextInt(broken.length - first - 8)) = random.nextInt(256).toByte
          }
          val path = dir.resolve("broken.parquet")
          Files.write(path, broken)
          queries.flatMap { sql =>
            try
              val _ =
                Sql.run(sql, Map("t" -> Dataset.fromSource(ParquetReader.source(path)))) match
                  case QueryResult.Rows(rows) => rows.collect().size
                  case QueryResult.Value(_, _) => 1
              None
            catch
              case _: IllegalArgumentException | _: UnsupportedOperationException => None
              case error: Throwable =>
                val at = error.getStackTrace.slice(0, 9).mkString(" < ")
                Some(s"${from.getFileName} $round: $error $at")
          }
        }
        .flatten
    }
    withClue(odd.mkString("\n", "\n", "\n"))(odd shouldBe empty)
  }

  test("collected rows and batches have the values of the queries") {
    val path = write("rows.parquet", deep(3000), "ROW_GROUP_SIZE 1024")
    val expected = duck("select * from t", path)
    val source = ParquetReader.source(path)
    Dataset.fromSource(source).collect().map(_.cells.map(cell).mkString("|")).toVector shouldBe
      expected
    ParquetReader.schema(path).map(_.kind.label) should contain("List(List(Utf8))")
  }

  test("files of PyArrow with small pages and required fields give the values DuckDB reads") {
    // The files are written by `resources/parquet/nested/pyarrow.py`.
    Vector("pyarrow-v1", "pyarrow-v2", "pyarrow-encodings").foreach { name =>
      same(
        resource(s"$name.parquet"),
        "select id, solid, point, points, must, times, floats, flags, price, attrs, deep from t order by id",
        "select id, counts, deep from t where id % 7 = 2 order by id",
        "select count(point), count(must), count(deep) from t where id > 150",
        "select id, attrs from t order by id desc limit 3",
      )
    }
    Path.of(getClass.getResource("/parquet/pyarrow-types.parquet").toURI) match
      case types => same(types, "select id, s, l from t order by id")
  }

  /** The Java form of a value. */
  private def boxed(value: Cell): Object = value match
    case Cell.Null => null
    case Cell.Struct(row) => row.cells.map(boxed).asJava
    case Cell.List(values) => values.map(boxed).asJava
    case Cell.Map(entries) =>
      val out = new java.util.HashMap[Object, Object]()
      entries.foreach((key, held) => out.put(boxed(key), boxed(held)))
      out
    case Cell.Int32(v) => Integer.valueOf(v)
    case Cell.Int64(v) => java.lang.Long.valueOf(v)
    case Cell.Float64(v) => java.lang.Double.valueOf(v)
    case Cell.Bool(v) => java.lang.Boolean.valueOf(v)
    case Cell.Utf8(v) => v
    case Cell.Decimal(_, _, v) => java.lang.Long.valueOf(v)
    case Cell.Date(v) => Integer.valueOf(v)
    case Cell.Timestamp(v) => java.lang.Long.valueOf(v)
    case other => fail(s"unexpected $other")

  /** Rows have no `equals`, so each becomes a list of its values. */
  private def opened(value: Object): Object = value match
    case row: com.ewoodbury.scarlet.javaapi.Row => row.values().toVector.map(opened).asJava
    case values: java.util.List[?] =>
      values.asScala.toVector.map(item => opened(item.asInstanceOf[Object])).asJava
    case entries: java.util.Map[?, ?] =>
      val out = new java.util.HashMap[Object, Object]()
      entries.forEach { (key, held) =>
        val _ = out.put(opened(key.asInstanceOf[Object]), opened(held.asInstanceOf[Object]))
      }
      out
    case other => other

  test("Java gets rows, lists and maps that cannot be changed") {
    import com.ewoodbury.scarlet.javaapi.ScarletEngine
    import com.ewoodbury.scarlet.javaapi.parquet.Parquet
    val path = write("java.parquet", deep(900), "ROW_GROUP_SIZE 400")
    val expected = Dataset.fromSource(ParquetReader.source(path)).collect().toVector
    val engine = ScarletEngine.create()
    try
      val found = engine.collect(Parquet.scan(path))
      found.length shouldBe expected.size
      found.toVector.zip(expected).foreach { (row, cells) =>
        opened(row) shouldBe cells.cells.map(boxed).asJava
      }
      val lists = found.toVector.flatMap(_.values().toVector).collect {
        case values: java.util.List[?] if !values.isEmpty => values
      }
      lists.size should be > 100
      an[UnsupportedOperationException] should be thrownBy lists.headOption.foreach(_.remove(0))
    finally engine.close()
  }

  test("an operation that does not take nested values yet says so") {
    val path = resource("mixed.parquet")
    val source = ParquetReader.source(path)
    val kinds = ParquetReader.schema(path).collect {
      case ColumnField(name, kind: (ColumnKind.Struct | ColumnKind.List | ColumnKind.Map)) =>
        name -> kind.label
    }
    kinds.size should be > 1
    val odd =
      for
        (name, label) <- kinds
        sql <- Vector(
          s"select $name, count(*) from t group by $name",
          s"select distinct $name from t",
          s"select count(distinct $name) from t",
          s"select min($name) from t",
          s"select sum($name) from t",
          s"select id from t order by $name",
          s"select a.id from t a join t b on a.$name = b.$name",
          s"select id from t where $name = $name",
          s"select id from t where $name = 1",
          s"select $name + 1 from t",
          s"select upper($name) from t",
          s"select cast($name as varchar) from t",
          s"select id from t where $name in (1, 2)",
          s"select $name from t union select $name from t",
          s"select $name from t intersect select $name from t",
          s"select coalesce($name, 1) from t",
          s"select id, rank() over (order by $name) from t",
          s"select id, sum(id) over (partition by $name) from t",
        )
        said <-
          try
            val found = Sql.run(sql, Map("t" -> Dataset.fromSource(source))) match
              case QueryResult.Rows(rows) => rows.collect().toVector.map(_.cells.map(cell))
              case QueryResult.Value(value, _) => Vector(value)
            Some(s"answered ${found.take(2)}")
          catch
            case error: (ScarletUnsupportedFailure | ScarletUserFailure) =>
              if error.getMessage.contains("ColumnField") then Some(error.getMessage) else None
            case error: Exception =>
              Some(s"$error ${error.getStackTrace.slice(0, 5).mkString(" < ")}")
      yield s"$sql ($label): $said"
    withClue(odd.mkString("\n", "\n", "\n"))(odd shouldBe empty)
  }
