package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.internal.ColumnPlans
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.sql.Sql

/**
 * Assignment 1691: a rollup aggregates its input once, then merges those groups per set. The
 * per-set union remains for distinct, spread, and `HAVING`. Values agree with DuckDB, including an
 * empty input, a null key, and an average.
 */
final class TestRollupOnce1691 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val schema = Vector(
    ColumnField("a", ColumnKind.Int32),
    ColumnField("b", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int32),
  )

  private final class CountingSource(data: Vector[Vector[Cell]]) extends TableSource:
    def schema: Vector[ColumnField] = TestRollupOnce1691.this.schema
    val scans = new AtomicInteger(0)
    def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
      scan(projection, limit, None)
    override def scan(
        projection: Option[Seq[String]],
        limit: Option[Long],
        predicate: Option[TablePredicate],
    ): ColumnarCursor =
      val _ = (limit, predicate)
      val _ = scans.incrementAndGet()
      val names = projection.map(_.toVector).getOrElse(schema.map(_.name))
      val fields = schema.toArray
      val rowsData = data.map(_.toArray).toArray
      val columns = names.map { name =>
        val ordinal = schema.indexWhere(_.name == name)
        ColumnPlans.ofCells(fields(ordinal), rowsData.map(row => row(ordinal)).toVector)
      }
      ColumnarCursor.of(Vector(Column.batch(columns)))

  private val data = Vector(
    Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int32(10)),
    Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int32(20)),
    Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(30)),
    Vector(Cell.Int32(2), Cell.Int32(1), Cell.Int32(40)),
  )

  private val rollup =
    "select a, b, count(*) as c, sum(v) as s from t group by rollup(a, b) " +
      "order by a nulls last, b nulls last, c"

  private val expected = List(
    Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int64(2), Cell.Int64(30)),
    Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int64(1), Cell.Int64(30)),
    Vector(Cell.Int32(1), Cell.Null, Cell.Int64(3), Cell.Int64(60)),
    Vector(Cell.Int32(2), Cell.Int32(1), Cell.Int64(1), Cell.Int64(40)),
    Vector(Cell.Int32(2), Cell.Null, Cell.Int64(1), Cell.Int64(40)),
    Vector(Cell.Null, Cell.Null, Cell.Int64(4), Cell.Int64(100)),
  )

  private def counted(optimize: Boolean, columnar: Boolean): (List[Vector[Cell]], Int) =
    val source = new CountingSource(data)
    val (result, _) = rows(
      rollup,
      Map("t" -> Dataset.fromSource(source)),
      optimize = optimize,
      columnar = columnar,
    )
    (result, source.scans.get())

  "ROLLUP" should "read the input once and merge the coarser sets" in {
    val (on, scansOn) = counted(optimize = true, columnar = true)
    on shouldBe expected
    scansOn shouldBe 1
    val (off, scansOff) = counted(optimize = false, columnar = true)
    off shouldBe expected
    scansOff shouldBe 1
    val (rowsPath, scansRows) = counted(optimize = true, columnar = false)
    rowsPath shouldBe expected
    scansRows shouldBe 1
  }

  it should "not scan while explaining" in {
    val source = new CountingSource(data)
    val _ = Sql.explain(rollup, Map("t" -> Dataset.fromSource(source)))
    source.scans.get() shouldBe 0
  }

  "ROLLUP values" should "agree with DuckDB" in {
    val table = Map("g" -> grouped)
    duckPaths(
      "select k, r, count(*) as c, sum(i) as si, min(i) as mi, max(i) as xi, avg(i) as ai, " +
        "sum(a) as sa, avg(a) as aa from g group by rollup(k, r) order by k nulls last, r nulls last, c",
      table,
    )
    duckPaths(
      "select k, r, count(*) as c, sum(i) as si from g group by cube(k, r) " +
        "order by k nulls last, r nulls last, c, si",
      table,
    )
    duckPaths(
      "select k, grouping(k) as gk, grouping(k, r) as mask, count(*) as c, avg(i) as ai " +
        "from g group by grouping sets ((k, r), (k), ()) " +
        "order by k nulls last, c, gk, mask, ai nulls last",
      table,
    )
    duckPaths(
      "select k, count(*) as c, sum(i) as si, avg(i) as ai, avg(a) as aa from g " +
        "group by rollup(k) order by k nulls last, c",
      Map("g" -> emptyGrouped),
    )
  }

  it should "agree with DuckDB on computed arguments and read the input once" in {
    duckPaths(
      "select k, r, sum(coalesce(i * 2, 0)) as s, avg(cast(i as decimal(12, 2))) as m, " +
        "max(i + 1) as x, count(i * 2) as c, sum(a * i) as p, avg(cast(a as decimal(12, 2))) as d " +
        "from g group by rollup(k, r) order by k nulls last, r nulls last, s",
      Map("g" -> grouped),
    )
    val source = new CountingSource(data)
    val (result, _) = rows(
      "select a, b, sum(v * 2) as s from t group by rollup(a, b)",
      Map("t" -> Dataset.fromSource(source)),
      optimize = true,
      columnar = true,
    )
    result.size shouldBe 6
    source.scans.get() shouldBe 1
  }

  it should "agree with DuckDB with spill off and several threads" in {
    val saved = EngineConfig.get
    EngineConfig.set(saved.copy(spillEnabled = false, threadPoolSize = 4))
    try
      duckPaths(
        "select k, r, count(*) as c, sum(i) as si, avg(a) as aa from g group by rollup(k, r) " +
          "order by k nulls last, r nulls last, c",
        Map("g" -> grouped),
      )
    finally EngineConfig.set(saved)
  }

  private val grouped: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        DifferentialFixtures.input(
          "k",
          ColumnKind.Int32,
          Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int32(2), Cell.Null, Cell.Int32(3)),
        ),
        DifferentialFixtures.input(
          "r",
          ColumnKind.Utf8,
          Vector(Cell.Utf8("a"), Cell.Utf8("b"), Cell.Utf8("a"), Cell.Utf8("a"), Cell.Null),
        ),
        DifferentialFixtures.input(
          "i",
          ColumnKind.Int32,
          Vector(Cell.Int32(10), Cell.Null, Cell.Int32(20), Cell.Int32(40), Cell.Null),
        ),
        DifferentialFixtures.input(
          "a",
          ColumnKind.Decimal(10, 2),
          Vector(
            Cell.Decimal(10, 2, 150L),
            Cell.Decimal(10, 2, 250L),
            Cell.Null,
            Cell.Decimal(10, 2, 75L),
            Cell.Null,
          ),
        ),
      ),
      2,
    )

  private val emptyGrouped: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        DifferentialFixtures.input("k", ColumnKind.Int32, Vector.empty),
        DifferentialFixtures.input("r", ColumnKind.Utf8, Vector.empty),
        DifferentialFixtures.input("i", ColumnKind.Int32, Vector.empty),
        DifferentialFixtures.input("a", ColumnKind.Decimal(10, 2), Vector.empty),
      ),
      2,
    )
