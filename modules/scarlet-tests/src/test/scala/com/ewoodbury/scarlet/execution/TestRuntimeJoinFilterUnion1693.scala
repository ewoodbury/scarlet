package com.ewoodbury.scarlet.execution

import java.nio.file.Files
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.{ColumnPlans, DatasetPlans}
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.columnar.internal.RuntimeFilter
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.parquet.{ParquetCountingSource, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** A runtime join filter reaches every scan under a UNION ALL probe, through projections. */
final class TestRuntimeJoinFilterUnion1693
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with ConfLifecycleNoClear:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    RuntimeFilter.resetForTest()
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = 8,
        threadPoolSize = 2,
        defaultPartitions = 2,
        broadcastJoinThreshold = 0L,
        spillEnabled = false,
      ),
    )

  private final case class Recorded(
      source: TableSource,
      predicate: AtomicReference[Option[TablePredicate]],
      scans: AtomicInteger,
  )

  private def recording(
      fields: Vector[ColumnField],
      rows: Vector[Vector[Cell]],
  ): Recorded =
    val predicate = new AtomicReference[Option[TablePredicate]](None)
    val scans = new AtomicInteger(0)
    val source = new TableSource:
      val schema: Vector[ColumnField] = fields
      def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
        scan(projection, limit, None)
      override def scan(
          projection: Option[Seq[String]],
          limit: Option[Long],
          pushed: Option[TablePredicate],
      ): ColumnarCursor =
        val _ = scans.incrementAndGet()
        val _ = predicate.set(pushed)
        val names = projection.map(_.toVector).getOrElse(schema.map(_.name))
        val all = fields.toArray
        val data = rows.map(_.toArray).toArray
        val columns = names.map { name =>
          val ordinal = fields.indexWhere(_.name == name)
          ColumnPlans.ofCells(all(ordinal), data.map(row => row(ordinal)).toVector)
        }
        val _ = limit
        ColumnarCursor.of(Vector(Column.batch(columns)))
    Recorded(source, predicate, scans)

  private def rowsOf(result: QueryResult): Vector[Vector[Cell]] = result match
    case QueryResult.Rows(rows) => rows.collect().toVector.map(_.cells)
    case other => fail(s"expected rows, got $other")

  private val ints = Vector(
    ColumnField("pk", ColumnKind.Int32),
    ColumnField("pv", ColumnKind.Int32),
  )
  private val reversed = Vector(
    ColumnField("pv", ColumnKind.Int32),
    ColumnField("pk", ColumnKind.Int32),
  )
  private val buildSchema = Vector(
    ColumnField("bk", ColumnKind.Int32),
    ColumnField("bv", ColumnKind.Int32),
  )

  "a runtime join filter" should "reach each scan under a UNION ALL with reordered arms" in {
    val p1 = recording(
      ints,
      Vector(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(150), Cell.Int32(20)),
        Vector(Cell.Int32(300), Cell.Int32(30)),
      ),
    )
    val p2 = recording(
      reversed,
      Vector(
        Vector(Cell.Int32(40), Cell.Int32(160)),
        Vector(Cell.Int32(50), Cell.Int32(2)),
      ),
    )
    val build = recording(
      buildSchema,
      Vector(Vector(Cell.Int32(150), Cell.Int32(1)), Vector(Cell.Int32(160), Cell.Int32(2))),
    )
    val sql =
      "select x.pk, x.pv, b.bv from " +
        "(select pk, pv from p1 union all select pk, pv from p2) x " +
        "join b on x.pk = b.bk order by x.pk, x.pv, b.bv"
    val result = rowsOf(
      Sql.run(
        sql,
        Map("p1" -> Dataset.fromSource(p1.source), "p2" -> Dataset.fromSource(p2.source),
          "b" -> Dataset.fromSource(build.source)),
      ),
    )
    result shouldBe Vector(
      Vector(Cell.Int32(150), Cell.Int32(20), Cell.Int32(1)),
      Vector(Cell.Int32(160), Cell.Int32(40), Cell.Int32(2)),
    )
    RuntimeFilter.filtersBuiltForTest shouldBe 1
    p1.predicate.get().isDefined shouldBe true
    p2.predicate.get().isDefined shouldBe true
    p1.scans.get() shouldBe 1
    p2.scans.get() shouldBe 1
  }

  it should "agree with an empty arm, several threads and spill on or off" in {
    val p1 = recording(
      ints,
      Vector(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(150), Cell.Int32(20)),
      ),
    )
    val p2 = recording(ints, Vector.empty)
    val build = recording(
      buildSchema,
      Vector(Vector(Cell.Int32(150), Cell.Int32(1))),
    )
    val sql =
      "select x.pk, x.pv, b.bv from " +
        "(select pk, pv from p1 union all select pk, pv from p2) x " +
        "join b on x.pk = b.bk order by x.pk"
    val tables = Map(
      "p1" -> Dataset.fromSource(p1.source),
      "p2" -> Dataset.fromSource(p2.source),
      "b" -> Dataset.fromSource(build.source),
    )
    val original = EngineConfig.get
    val dir = Files.createTempDirectory("scarlet-union-rf-spill-1693")
    try
      val expected = Vector(Vector(Cell.Int32(150), Cell.Int32(20), Cell.Int32(1)))
      for
        threads <- Vector(1, 4)
        spill <- Vector(false, true)
      do
        EngineConfig.set(
          original.copy(
            columnarExecution = true,
            columnarBatchSize = 8,
            threadPoolSize = threads,
            defaultPartitions = threads,
            broadcastJoinThreshold = 0L,
            spillEnabled = spill,
            spillDirectory = dir.toString,
            spillBudgetBytes = 32L * 1024L * 1024L,
            spillMaxBytes = 64L * 1024L * 1024L,
          ),
        )
        withClue(s"threads=$threads spill=$spill") {
          rowsOf(Sql.run(sql, tables)) shouldBe expected
        }
    finally
      EngineConfig.set(original)
      val _ = Files.deleteIfExists(dir)
  }

  it should "keep NULL date keys and duplicate keys exact on both paths" in {
    val dateFields = Vector(
      ColumnField("d", ColumnKind.Date),
      ColumnField("v", ColumnKind.Int32),
    )
    val buildFields = Vector(
      ColumnField("d", ColumnKind.Date),
      ColumnField("w", ColumnKind.Int32),
    )
    val p1 = recording(
      dateFields,
      Vector(
        Vector(Cell.Date(10), Cell.Int32(1)),
        Vector(Cell.Null, Cell.Int32(2)),
        Vector(Cell.Date(20), Cell.Int32(3)),
      ),
    )
    val p2 = recording(
      dateFields,
      Vector(
        Vector(Cell.Date(10), Cell.Int32(4)),
        Vector(Cell.Date(30), Cell.Int32(5)),
      ),
    )
    val build = recording(
      buildFields,
      Vector(
        Vector(Cell.Date(10), Cell.Int32(7)),
        Vector(Cell.Date(10), Cell.Int32(8)),
        Vector(Cell.Null, Cell.Int32(9)),
      ),
    )
    val sql =
      "select x.d, x.v, b.w from " +
        "(select d, v from p1 union all select d, v from p2) x " +
        "join b on x.d = b.d order by x.v, b.w"
    val tables = Map(
      "p1" -> Dataset.fromSource(p1.source),
      "p2" -> Dataset.fromSource(p2.source),
      "b" -> Dataset.fromSource(build.source),
    )
    val columnar = rowsOf(Sql.run(sql, tables))
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    val rowPath = rowsOf(Sql.run(sql, tables))
    columnar shouldBe rowPath
    columnar shouldBe Vector(
      Vector(Cell.Date(10), Cell.Int32(1), Cell.Int32(7)),
      Vector(Cell.Date(10), Cell.Int32(1), Cell.Int32(8)),
      Vector(Cell.Date(10), Cell.Int32(4), Cell.Int32(7)),
      Vector(Cell.Date(10), Cell.Int32(4), Cell.Int32(8)),
    )
    RuntimeFilter.filtersBuiltForTest should be >= 1
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = true))
  }

  it should "skip Parquet row groups in both arms of a UNION ALL" in {
    val dir = Files.createTempDirectory("scarlet-union-rf-1693")
    try
      val ids = (1 to 300).toArray
      val path1 = dir.resolve("p1.parquet")
      val path2 = dir.resolve("p2.parquet")
      val data = DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", ids),
          WideInput.strings("payload", ids.map(id => s"p$id")),
        ),
        1,
      )
      ParquetWriter.write(data, path1, rowGroupRows = 100)
      ParquetWriter.write(data, path2, rowGroupRows = 100)
      val schema = Vector(
        ColumnField("k", ColumnKind.Int32),
        ColumnField("payload", ColumnKind.Utf8),
      )
      val seen1 = new AtomicReference[Vector[(Int, Int)]](Vector.empty)
      val seen2 = new AtomicReference[Vector[(Int, Int)]](Vector.empty)
      val probe1 = ParquetCountingSource(
        path1,
        schema,
        (group, leaf) => { val _ = seen1.updateAndGet(_ :+ (group, leaf)) },
      )
      val probe2 = ParquetCountingSource(
        path2,
        schema,
        (group, leaf) => { val _ = seen2.updateAndGet(_ :+ (group, leaf)) },
      )
      val build = recording(
        buildSchema,
        Vector(Vector(Cell.Int32(150), Cell.Int32(1)), Vector(Cell.Int32(160), Cell.Int32(2))),
      )
      val sql =
        "select p.k, p.payload, b.bv from " +
          "(select k, payload from p1 union all select k, payload from p2) p " +
          "join b on p.k = b.bk order by p.k, b.bv"
      val result = rowsOf(
        Sql.run(
          sql,
          Map(
            "p1" -> Dataset.fromSource(probe1),
            "p2" -> Dataset.fromSource(probe2),
            "b" -> Dataset.fromSource(build.source),
          ),
        ),
      )
      result shouldBe Vector(
        Vector(Cell.Int32(150), Cell.Utf8("p150"), Cell.Int32(1)),
        Vector(Cell.Int32(150), Cell.Utf8("p150"), Cell.Int32(1)),
        Vector(Cell.Int32(160), Cell.Utf8("p160"), Cell.Int32(2)),
        Vector(Cell.Int32(160), Cell.Utf8("p160"), Cell.Int32(2)),
      )
      seen1.get().map(_._1).distinct shouldBe Vector(1)
      seen2.get().map(_._1).distinct shouldBe Vector(1)
      RuntimeFilter.filtersBuiltForTest shouldBe 1
    finally
      val _ = Files.deleteIfExists(dir.resolve("p1.parquet"))
      val _ = Files.deleteIfExists(dir.resolve("p2.parquet"))
      val _ = Files.deleteIfExists(dir)
  }
