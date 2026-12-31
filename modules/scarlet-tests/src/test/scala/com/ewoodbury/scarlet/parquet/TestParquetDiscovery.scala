package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.sql.{Connection, DriverManager}

import scala.jdk.CollectionConverters.*

import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** Parquet files and folders read without a schema, against DuckDB reading the same files. */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
final class TestParquetDiscovery extends AnyFunSuite with Matchers with BeforeAndAfterAll:

  private var dir: Path = null
  private var connection: Connection = null

  override def beforeAll(): Unit =
    super.beforeAll()
    dir = Files.createTempDirectory("scarlet-parquet-discovery")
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

  private def write(name: String, query: String, group: Int = 2048): Path =
    val path = dir.resolve(name)
    val _ = Files.createDirectories(path.getParent)
    execute(s"COPY ($query) TO '$path' (FORMAT PARQUET, ROW_GROUP_SIZE $group)")
    path

  /** Rows `from` until `to`, with nulls, repeated text and every common kind. */
  private def part(from: Int, to: Int, columns: String = "*"): String =
    s"""SELECT $columns FROM (SELECT CAST(i AS INTEGER) AS id, CAST(i AS BIGINT) * 7 AS big,
       |CASE WHEN i % 11 = 0 THEN NULL ELSE 'name-' || (i % 37) END AS name, i * 0.25::DOUBLE AS f,
       |CAST(i * 0.01 AS DECIMAL(12, 2)) AS price, DATE '2020-01-01' + CAST(i % 900 AS INTEGER) AS day,
       |TIMESTAMP '2021-01-01 00:00:00' + INTERVAL 1 SECOND * i AS moment, i % 3 = 0 AS flag
       |FROM range($from, $to) r(i))""".stripMargin

  private val queries = Vector(
    "select count(*) from t",
    "select count(name), min(id), max(id), min(big), max(big), min(name), max(name) from t",
    "select min(price), max(price), min(day), max(day), min(moment), max(moment) from t",
    "select sum(big), sum(price), count(distinct name) from t",
    "select name, count(*), sum(f), min(moment) from t group by name order by name nulls last",
    "select id, name, price, day, moment, flag from t where id % 97 = 5 order by id",
    "select id, name from t where name = 'name-5' and id > 40 order by id desc limit 17",
    "select count(*) from t where day >= date '2021-06-01' and id > 7",
    "select a.id, b.name from t a join t b on a.id = b.id where b.id between 90 and 130 order by a.id",
    "select id from t where id < 0 order by id",
  )

  private def text(value: Any): String = value match
    case null => "null"
    case number: java.math.BigDecimal => number.stripTrailingZeros.toPlainString
    case at: java.sql.Timestamp => at.toLocalDateTime.toString
    case other => String.valueOf(other)

  private def cell(value: Cell): String = value match
    case Cell.Null => "null"
    case Cell.Int32(v) => text(v)
    case Cell.Int64(v) => text(v)
    case Cell.Float64(v) => text(v)
    case Cell.Float32(v) => text(v)
    case Cell.Bool(v) => text(v)
    case Cell.Utf8(v) => v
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
    case other => fail(s"unexpected $other")

  private def duck(sql: String, paths: Seq[Path]): Vector[String] =
    val list = paths.map(path => s"'$path'").mkString("[", ", ", "]")
    val statement = connection.createStatement()
    try
      val rows = statement.executeQuery(
        s"with t as (select * from read_parquet($list, union_by_name = true)) $sql",
      )
      val width = rows.getMetaData.getColumnCount
      Iterator
        .continually(rows)
        .takeWhile(_.next())
        .map(row => (1 to width).map(at => text(row.getObject(at))).mkString("|"))
        .toVector
    finally statement.close()

  private def run(sql: String, source: TableSource): Vector[String] =
    Sql.run(sql, Map("t" -> Dataset.fromSource(source))) match
      case QueryResult.Rows(found) => found.collect().map(_.cells.map(cell).mkString("|")).toVector
      case QueryResult.Value(value, _) => Vector(value.fold("null")(found => text(found)))

  private def same(source: TableSource, paths: Seq[Path]): Unit =
    queries.foreach { sql =>
      val found =
        try run(sql, source)
        catch case error: ScarletUnsupportedFailure => fail(s"refused: $sql", error)
      withClue(s"$sql\n")(found shouldBe duck(sql, paths))
    }

  private def refused(message: String*)(body: => Any): Unit =
    val error = intercept[Exception](body)
    message.foreach(part => error.getMessage should include(part))

  test("one file gives its schema and its rows") {
    val path = write("one/a.parquet", part(0, 10000))
    ParquetReader.schema(path) shouldBe Vector(
      ColumnField("id", ColumnKind.Int32),
      ColumnField("big", ColumnKind.Int64),
      ColumnField("name", ColumnKind.Utf8),
      ColumnField("f", ColumnKind.Float64),
      ColumnField("price", ColumnKind.Decimal(12, 2)),
      ColumnField("day", ColumnKind.Date),
      ColumnField("moment", ColumnKind.Timestamp),
      ColumnField("flag", ColumnKind.Bool),
    )
    same(ParquetReader.source(path), Vector(path))
  }

  test("three files with other column orders and row groups, and one without rows") {
    val paths = Vector(
      write("three/a.parquet", part(0, 7000)),
      write("three/b.parquet", part(7000, 7100, "flag, moment, day, price, f, name, big, id")),
      write("three/c.parquet", part(0, 0)),
      write(
        "three/d.parquet",
        part(7100, 20000, "name, id, flag, big, moment, f, day, price"),
        5000,
      ),
    )
    same(ParquetReader.source(paths), paths)
    same(ParquetReader.source(paths.reverse), paths)
    same(ParquetReader.source(dir.resolve("three")), paths)
  }

  test("two hundred small files") {
    val paths =
      Vector.tabulate(200)(at => write(s"many/${at + 100}.parquet", part(at * 50, at * 50 + 50)))
    same(ParquetReader.source(dir.resolve("many")), paths)
  }

  test("only files without rows") {
    val paths = Vector(write("none/a.parquet", part(0, 0)), write("none/b.parquet", part(0, 0)))
    same(ParquetReader.source(dir.resolve("none")), paths)
  }

  test("files that write one column in different ways") {
    val rows =
      "SELECT CAST(i AS INTEGER) AS id, TIMESTAMP '2021-01-01 00:00:00' + INTERVAL 1 SECOND * i"
    val paths = Vector(
      write("mixed/a.parquet", s"$rows AS moment FROM range(0, 100) r(i)"),
      write(
        "mixed/b.parquet",
        s"SELECT id, CAST(moment AS TIMESTAMP_MS) AS moment FROM ($rows AS moment FROM range(100, 300) r(i))",
      ),
    )
    val source = ParquetReader.source(paths)
    Vector(
      "select min(moment), max(moment), count(moment) from t",
      "select id, moment from t where moment > timestamp '2021-01-01 00:01:30' order by id",
    ).foreach(sql => run(sql, source) shouldBe duck(sql, paths))
  }

  test("rows without a sort keep the order of the files") {
    val paths = Vector(
      write("order/b.parquet", part(500, 900), 100),
      write("order/a/z.parquet", part(0, 500), 100),
      write("order/c.parquet", part(900, 1000), 100),
    )
    val ids = Dataset
      .fromSource(ParquetReader.source(dir.resolve("order")))
      .collect()
      .flatMap(_.cells.headOption)
    ids shouldBe (0 until 1000).map(Cell.Int32(_))
    val listed =
      Dataset.fromSource(ParquetReader.source(paths)).collect().flatMap(_.cells.headOption)
    listed shouldBe ((500 until 900) ++ (0 until 500) ++ (900 until 1000)).map(Cell.Int32(_))
  }

  test("a folder skips hidden names, other files and links to folders") {
    val kept = write("skip/data.parquet", part(0, 100))
    val _ = write("skip/_tmp/x.parquet", part(100, 200))
    val _ = write("skip/.hidden.parquet", part(100, 200))
    val _ = write("skip/_draft.parquet", part(100, 200))
    val _ = Files.writeString(dir.resolve("skip/notes.txt"), "no")
    val _ = Files.createSymbolicLink(dir.resolve("skip/link"), dir.resolve("skip/_tmp"))
    same(ParquetReader.source(dir.resolve("skip")), Vector(kept))
  }

  test("a new file does not change a source, and a file that is gone fails the query") {
    val first = write("fixed/a.parquet", part(0, 100))
    val second = write("fixed/b.parquet", part(100, 200))
    val source = ParquetReader.source(dir.resolve("fixed"))
    val _ = write("fixed/c.parquet", part(200, 300))
    same(source, Vector(first, second))
    Files.delete(second)
    refused("b.parquet")(run("select sum(id) from t", source))
  }

  test("files that do not agree are refused with both names and the column") {
    val good = write("bad/a.parquet", "SELECT 1 AS id, 'x' AS name")
    val kind = write("bad/kind.parquet", "SELECT 1::BIGINT AS id, 'x' AS name")
    val less = write("bad/less.parquet", "SELECT 1 AS id")
    val more = write("bad/more.parquet", "SELECT 1 AS id, 'x' AS name, 2 AS extra")
    refused("kind.parquet", "a.parquet", "'id'")(ParquetReader.source(Vector(good, kind)))
    refused("less.parquet", "a.parquet", "'name'")(ParquetReader.source(Vector(good, less)))
    refused("more.parquet", "a.parquet", "'extra'")(ParquetReader.source(Vector(good, more)))
  }

  test("paths that give no table are refused by name") {
    val _ = Files.createDirectories(dir.resolve("empty"))
    val _ = write("parts/day=1/a.parquet", "SELECT 1 AS id")
    val junk = Files.writeString(dir.resolve("junk.parquet"), "this is not a Parquet file at all")
    refused("empty", "no .parquet files")(ParquetReader.source(dir.resolve("empty")))
    refused("day=1")(ParquetReader.source(dir.resolve("parts")))
    refused("absent.parquet", "does not exist")(
      ParquetReader.source(dir.resolve("absent.parquet")),
    )
    refused("absent.parquet")(ParquetReader.source(Vector(dir.resolve("absent.parquet"))))
    refused("empty")(ParquetReader.source(Vector.empty[Path]))
    refused("parts")(ParquetReader.source(Vector(dir.resolve("parts"))))
    refused("junk.parquet")(ParquetReader.source(junk))
  }

  /** `part` with a column of each unreadable kind before, between and after the others. */
  private def mixed(from: Int, to: Int): String =
    s"""SELECT {'x': id, 'y': {'z': name}} AS part, id, big, [id, id + 1] AS items, name, f, price,
       |MAP {coalesce(name, ''): id} AS pairs, day, moment, CAST(id AS UINTEGER) AS plain, flag,
       |CAST(moment AS TIMESTAMP_NS) AS exact FROM (${part(from, to)})""".stripMargin

  private val unreadable = Vector(
    "part" -> "struct",
    "items" -> "list",
    "pairs" -> "map",
  )

  test("a file with columns that cannot be read answers the queries that do not use them") {
    val one = write("mixed/a.parquet", mixed(1, 5000))
    val two = write("mixed/b.parquet", mixed(5000, 9000))
    for paths <- Vector(Vector(one), Vector(one, two)) do
      val source = ParquetReader.source(paths)
      queries.foreach { sql =>
        withClue(s"$sql over ${paths.size} files: ")(run(sql, source) shouldBe duck(sql, paths))
      }
  }

  test("the schema says which columns cannot be read and why") {
    val path = write("why.parquet", mixed(1, 10))
    val schema = ParquetReader.schema(path)
    schema.map(_.name) shouldBe
      Vector(
        "part",
        "id",
        "big",
        "items",
        "name",
        "f",
        "price",
        "pairs",
        "day",
        "moment",
        "plain",
        "flag",
        "exact",
      )
    val reasons = schema.collect { case ColumnField(name, ColumnKind.Unsupported(why)) =>
      name -> why
    }
    reasons.map(_._1) shouldBe unreadable.map(_._1)
    reasons.zip(unreadable).foreach { case ((_, why), (_, word)) => why should include(word) }
  }

  test("a query that uses a column that cannot be read fails with the reason") {
    val path = write("use.parquet", mixed(1, 10))
    val source = ParquetReader.source(path)
    unreadable.foreach { (name, word) =>
      Vector(
        s"select $name from t",
        s"select id from t where $name is not null",
        s"select count($name) from t",
        s"select max($name) from t",
        s"select $name, count(*) from t group by $name",
        s"select id from t order by $name",
        s"select a.id from t a join t b on a.$name = b.$name",
      ).foreach(sql => withClue(s"$sql: ")(refused(name, word)(run(sql, source))))
    }
    refused("part", "struct")(run("select * from t", source))
    refused("part", "struct")(run("select * from t union all select * from t", source))
    refused("part", "struct")(Dataset.fromSource(source).collect())
    refused("part", "struct")(
      ParquetReader.read(
        path,
        ParquetReader.schema(path).map { field =>
          if field.name == "part" then ColumnField("part", ColumnKind.Int32) else field
        },
      ),
    )
  }

  test("a file of only nested columns still counts its rows") {
    val source =
      ParquetReader.source(write("only.parquet", "SELECT {'a': i} AS s FROM range(70) r(i)"))
    run("select count(*) from t", source) shouldBe Vector("70")
  }

  private def resource(name: String): Path =
    Path.of(getClass.getResource(s"/parquet/$name").toURI)

  test("files of PyArrow and pandas give the timestamps DuckDB reads") {
    // The files are written by `resources/parquet/generate.py`.
    val types = resource("pyarrow-types.parquet")
    val source = ParquetReader.source(types)
    Vector(
      "select id, us, ms, name from t order by id",
      "select min(us), max(us), min(ms), max(ms), count(us) from t",
      "select id from t where us < timestamp '1970-01-01 00:00:00' order by id",
      "select id, i8 from t order by id",
    ).foreach(sql => withClue(s"$sql: ")(run(sql, source) shouldBe duck(sql, Vector(types))))
    Vector("s" -> "struct", "l" -> "list").foreach { (name, word) =>
      refused(name, word)(run(s"select $name from t", source))
    }
    refused("above the range of Int64")(run("select u64 from t", source))
    for name <- Vector("pages-v1", "pages-v2", "pages-v1-plain", "pages-v2-plain") do
      val path = resource(s"$name.parquet")
      Vector(
        "select * from t order by id",
        "select count(*), count(name), sum(n), min(moment), max(moment) from t",
        "select id, moment from t where n = 7 and id > 900 order by id",
        "select name, count(*) from t group by name order by name nulls last",
      ).foreach { sql =>
        withClue(s"$name, $sql: ")(
          run(sql, ParquetReader.source(path)) shouldBe duck(sql, Vector(path)),
        )
      }
    val pandas = resource("pandas.parquet")
    run("select id from t order by id", ParquetReader.source(pandas)) shouldBe Vector("1", "2")
  }

  /** Queries that read every row, some rows, and few rows of each column. */
  private def shapes(columns: Vector[String]): Vector[String] =
    columns.flatMap { name =>
      Vector(
        s"select id, $name from t order by id",
        s"select $name from t where id % 97 = 5 order by id",
        s"select $name from t where id between 850 and 960 order by id",
        s"select count($name), min($name), max($name) from t",
        s"select id from t where $name is null order by id",
        s"select a.$name from t a join t b on a.id = b.id where b.id = 1500",
      )
    }

  private def agrees(file: String, queries: Vector[String]): Unit =
    val path = resource(s"$file.parquet")
    queries.foreach { sql =>
      withClue(s"$file, $sql: ")(
        run(sql, ParquetReader.source(path)) shouldBe duck(sql, Vector(path)),
      )
    }

  test("pages in every value encoding give what DuckDB reads") {
    val columns = Vector("n", "big", "name", "path", "f", "g")
    for file <- Vector("encodings-v1", "encodings-v2") do
      agrees(file, shapes(columns))
      agrees(
        file,
        Vector(
          "select id, flag, solid from t order by id",
          "select id from t where flag order by id",
          "select id from t where not flag order by id",
          "select id from t where flag and (solid or n = 3) order by id",
          "select id from t where path = '/data/2024/00100/xx' or name = 'name-3' order by id",
          "select n, sum(big % 1000) from t group by n order by n nulls last",
        ),
      )
  }

  test("nanoseconds, INT96 and unsigned numbers give what DuckDB reads") {
    for file <- Vector("stored", "stored-plain") do
      agrees(file, shapes(Vector("ns", "u8", "u16", "u32", "u64")))
      agrees(
        file,
        Vector(
          "select id from t where u32 > 4294960000 order by id",
          "select id from t where ns < timestamp '1950-01-01 00:00:00' order by id",
        ),
      )
    for file <- Vector("int96", "int96-plain") do
      agrees(file, shapes(Vector("moment")))
      agrees(
        file,
        Vector("select id from t where moment >= timestamp '2000-01-01 00:00:00' order by id"),
      )
  }

  test("a value that has no exact Scarlet value fails the query that reads it") {
    val source = ParquetReader.source(resource("inexact.parquet"))
    refused("ns", "nanoseconds")(run("select ns from t", source))
    refused("u64", "9223372036854775808")(run("select u64 from t", source))
    run("select id from t order by id", source) shouldBe Vector("1", "2")
  }

  test("Java scans a file, a list and a folder") {
    val paths =
      Vector(write("java/a.parquet", part(0, 60)), write("java/b.parquet", part(60, 100)))
    import com.ewoodbury.scarlet.javaapi.ScarletEngine
    import com.ewoodbury.scarlet.javaapi.parquet.Parquet
    Parquet.columns(dir.resolve("java")).names().toVector shouldBe
      Vector("id", "big", "name", "f", "price", "day", "moment", "flag")
    val engine = ScarletEngine.create()
    try
      engine.collect(Parquet.scan(dir.resolve("java/a.parquet"))).length shouldBe 60
      engine.collect(Parquet.scan(paths.asJava)).length shouldBe 100
      engine.collect(Parquet.scan(dir.resolve("java"))).length shouldBe 100
    finally engine.close()
  }
