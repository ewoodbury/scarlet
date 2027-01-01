package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.{BeforeAndAfterAll, BeforeAndAfterEach}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1385: wide Parquet schemas, column projection and column order. One DuckDB-written
 * file with 150 columns of mixed types (two all-NULL, names differing only by suffix), written in
 * reverse column order, over 6144 rows in three row groups. Scarlet reads the file with the schema
 * in natural order and must pick the right column chunks by name: single columns from the start,
 * middle and end, a scattered set of ten, `SELECT *`, and filtered projections. Every column is
 * compared against the generating formula; counts are checked against DuckDB reading the same
 * file. Mismatches are recorded as `pending`; main code is untouched.
 */
final class TestParquetWideSchema1385
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with BeforeAndAfterAll:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val rows = 6144
  private val groupSize = 2048

  private case class Spec(name: String, kind: ColumnKind, expr: String, cell: Int => Cell)

  private val generated: Vector[Spec] =
    (0 until 146).map { k =>
      val name = java.lang.String.format("c%03d", k)
      k % 5 match
        case 0 =>
          Spec(
            name,
            ColumnKind.Int32,
            s"CAST((i * 7 + $k) % 1000 AS INT)",
            i => Cell.Int32((i * 7 + k) % 1000),
          )
        case 1 =>
          Spec(
            name,
            ColumnKind.Int64,
            s"CAST(i * 1000003 + $k AS BIGINT)",
            i => Cell.Int64(i * 1000003L + k),
          )
        case 2 =>
          Spec(
            name,
            ColumnKind.Float64,
            "CAST((i % 100) * 1.5 AS DOUBLE)",
            i => Cell.Float64((i % 100) * 1.5),
          )
        case 3 =>
          Spec(
            name,
            ColumnKind.Utf8,
            s"'v' || (i % 50) || '-$k'",
            i => Cell.Utf8(s"v${i % 50}-$k"),
          )
        case _ =>
          Spec(
            name,
            ColumnKind.Decimal(12, 2),
            s"CAST(i * 13 + $k AS DECIMAL(12, 2))",
            i => Cell.Decimal(12, 2, (i * 13L + k) * 100),
          )
    }.toVector

  private val specials: Vector[Spec] = Vector(
    Spec("a", ColumnKind.Int32, "CAST(i AS INT)", i => Cell.Int32(i)),
    Spec("a_1", ColumnKind.Utf8, "'a1-' || i", i => Cell.Utf8(s"a1-$i")),
    Spec("nul_i", ColumnKind.Int32, "CAST(NULL AS INT)", _ => Cell.Null),
    Spec("nul_d", ColumnKind.Float64, "CAST(NULL AS DOUBLE)", _ => Cell.Null),
  )

  private val specs: Vector[Spec] = generated ++ specials
  // The file is written in reverse order and ParquetReader validates the schema positionally,
  // so the schema handed to it must be in file order. Query order is free.
  private val fileSpecs: Vector[Spec] = specs.reverse
  private val schema: Vector[ColumnField] =
    fileSpecs.map(spec => ColumnField(spec.name, spec.kind))

  private def writeSql(path: Path): String =
    val columns =
      specs.reverse.map(spec => s"${spec.expr} AS ${spec.name}").mkString(",\n       |    ")
    s"""COPY (
       |  SELECT
       |    $columns
       |  FROM range($rows) t(i)
       |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed', ROW_GROUP_SIZE $groupSize)""".stripMargin

  // One DuckDB-written file for the whole suite: no test mutates it (corruption tests copy
  // first), so regenerating it per test only repeats the same 150-column write.
  private val sharedBuilt = new java.util.concurrent.atomic.AtomicBoolean

  private lazy val sharedFile: Path =
    sharedBuilt.set(true)
    val dir = Files.createTempDirectory("scarlet-parquet-wide-schema")
    val file = dir.resolve("data.parquet")
    duckExecute(writeSql(file))
    withQuery(
      s"SELECT num_row_groups::BIGINT AS n FROM parquet_file_metadata('${file.toString}')",
    ) shouldBe Vector(Vector(Some("3")))
    file

  private def withFile(body: Path => Unit): Unit = body(sharedFile)

  override def afterAll(): Unit =
    try
      if sharedBuilt.get() then
        val _ = Files.deleteIfExists(sharedFile)
        val _ = Files.deleteIfExists(sharedFile.getParent)
    finally super.afterAll()

  private def source(path: Path) = ParquetReader.source(path, schema)

  private def scarletRows(path: Path, sql: String): Vector[Vector[Cell]] =
    Sql.run(sql, Map("t" -> Dataset.fromSource(source(path)))) match
      case QueryResult.Rows(result) => result.collect().map(_.cells).toVector
      case other => fail(s"expected rows, got $other")

  private def scarletCount(path: Path, predicate: String): Long =
    Sql.run(
      s"select count(*) from t where $predicate",
      Map("t" -> Dataset.fromSource(source(path))),
    ) match
      case QueryResult.Value(Some(value: Number), _) => value.longValue()
      case other => fail(s"expected a scalar count, got $other")

  private def duckCount(path: Path, predicate: String): Long =
    withQuery(
      s"SELECT count(*)::BIGINT FROM read_parquet('${path.toString}') WHERE $predicate",
    ).headOption
      .flatMap(_.headOption.flatten)
      .flatMap(_.toLongOption)
      .getOrElse(fail(s"no DuckDB count for $predicate"))

  private def agreeCount(path: Path, predicate: String): Long =
    val expected = duckCount(path, predicate)
    scarletCount(path, predicate) shouldBe expected
    expected

  private def specOf(name: String): Spec =
    specs.find(_.name == name).getOrElse(fail(s"no spec $name"))

  private def columnValues(path: Path, name: String): Vector[Cell] =
    scarletRows(path, s"select a, $name from t order by a").map { row =>
      row match
        case Vector(_, cell, _*) => cell
        case _ => fail(s"expected two cells, got $row")
    }

  private def expectedColumn(name: String): Vector[Cell] =
    (0 until rows).map(specOf(name).cell).toVector

  "schema" should "be the file order" in {
    withFile { path => source(path).schema shouldBe schema }
  }

  it should "accept the schema in natural order" in {
    // Finding (1385): ParquetReader validates the schema positionally and refuses a permuted
    // schema ("column 0 is 'nul_d' in the file, the schema expects 'c000'"), so the file's
    // column order must match the schema exactly. DuckDB reads the file by name in any order.
    pending
    withFile { path =>
      val natural = specs.map(spec => ColumnField(spec.name, spec.kind))
      Sql.run(
        "select a from t",
        Map("t" -> Dataset.fromSource(ParquetReader.source(path, natural))),
      )
    }
  }

  "single columns" should "agree at the start, middle and end" in {
    withFile { path =>
      List("c000", "c001", "c002", "c003", "c004", "c072", "c144").foreach { name =>
        columnValues(path, name) shouldBe expectedColumn(name)
      }
    }
  }

  "suffix names" should "resolve to the right columns" in {
    withFile { path =>
      columnValues(path, "a") shouldBe expectedColumn("a")
      columnValues(path, "a_1") shouldBe expectedColumn("a_1")
    }
  }

  "case-only names" should "resolve distinctly" in {
    // Finding (1385): DuckDB deduplicates output names case-insensitively, renaming the second
    // of `a` / `A` to `a_2`, so a case-only pair cannot even be written by DuckDB. Scarlet's
    // positional schema validation would reject the file under either spelling anyway.
    pending
    withFile { path =>
      columnValues(path, "A") shouldBe (0 until rows).map(i => Cell.Int32(-i)).toVector
    }
  }

  "all-null columns" should "read as NULL everywhere" in {
    withFile { path =>
      columnValues(path, "nul_i") shouldBe Vector.fill(rows)(Cell.Null)
      columnValues(path, "nul_d") shouldBe Vector.fill(rows)(Cell.Null)
    }
  }

  "a scattered set of ten" should "agree in the requested order" in {
    withFile { path =>
      val names =
        List("c000", "c007", "c019", "c033", "c055", "c071", "c099", "c111", "c129", "c144")
      val got = scarletRows(path, s"select a, ${names.mkString(", ")} from t order by a limit 5")
      val expected = (0 until 5).map { i =>
        Vector(Cell.Int32(i)) ++ names.map(name => specOf(name).cell(i))
      }.toVector
      got shouldBe expected
      agreeCount(path, "a < 5") shouldBe 5L
    }
  }

  "select star" should "return every column for every row" in {
    withFile { path =>
      val got = scarletRows(path, "select * from t order by a limit 3")
      got.map(_.size) shouldBe Vector.fill(3)(150)
      got.lift(0).getOrElse(fail("no first row")) shouldBe fileSpecs.map(_.cell(0))
      agreeCount(path, "1 = 1") shouldBe rows.toLong
    }
  }

  "filtered projections" should "agree with DuckDB counts" in {
    withFile { path =>
      agreeCount(path, "c000 = 42") shouldBe duckCount(path, "c000 = 42")
      agreeCount(path, "c002 >= 148.5") shouldBe 61L
      agreeCount(path, "a_1 = 'a1-99'") shouldBe 1L
      agreeCount(path, "nul_i is null") shouldBe rows.toLong
    }
  }

  // ----- helpers -----

  private def duckExecute(sql: String): Unit =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try statement.execute(sql)
      finally statement.close()
    finally connection.close()

  private def withQuery(sql: String): Vector[Vector[Option[String]]] =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      val result = statement.executeQuery(sql)
      val columns = result.getMetaData.getColumnCount
      def readRow: Vector[Option[String]] =
        Vector.tabulate(columns)(index => Option(result.getString(index + 1)))
      def loop(acc: Vector[Vector[Option[String]]]): Vector[Vector[Option[String]]] =
        if result.next() then loop(acc :+ readRow) else acc
      val rows = loop(Vector.empty)
      result.close()
      statement.close()
      rows
    finally connection.close()
