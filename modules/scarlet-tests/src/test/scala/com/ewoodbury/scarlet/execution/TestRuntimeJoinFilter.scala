package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.{ColumnPlans, DatasetPlans}
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.columnar.internal.RuntimeFilter
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, ScanBloom, WideInput}
import com.ewoodbury.scarlet.parquet.internal.ParquetReaderInternal
import com.ewoodbury.scarlet.parquet.{ParquetCountingSource, ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Runtime min/max plus blocked-bloom filter on the build side of inner joins: table-source
 * predicate pushdown, early probe filtering, skipped builds, null and duplicate parity, outer
 * joins unchanged, and Parquet row-group pruning observed through the decode hook.
 */
final class TestRuntimeJoinFilter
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

  private val probeSchema = Vector(
    ColumnField("pk", ColumnKind.Int32),
    ColumnField("pv", ColumnKind.Int32),
  )
  private val buildSchema = Vector(
    ColumnField("bk", ColumnKind.Int32),
    ColumnField("bv", ColumnKind.Int32),
  )

  "a selective int build over a table source" should "push the range and filter probe batches" in {
    val probe = recordingSource(probeSchema, intRows((1 to 300).toVector, k => k % 1000))
    val build = recordingSource(buildSchema, intPairs((150, 1), (160, 2)))
    val sql = "select p.pk, b.bv from p join b on p.pk = b.bk order by p.pk, b.bv"
    rowsOf(
      Sql.run(
        sql,
        Map[String, Dataset[Row]](
          "p" -> Dataset.fromSource(probe.source),
          "b" -> Dataset.fromSource(build.source),
        ),
      ),
    ) shouldBe
      Vector(Vector(Cell.Int32(150), Cell.Int32(1)), Vector(Cell.Int32(160), Cell.Int32(2)))
    RuntimeFilter.filtersBuiltForTest shouldBe 1
    RuntimeFilter.rowsFilteredForTest should be >= 298L
    val predicate = probe.predicate.get().getOrElse(fail("expected a pushed predicate"))
    predicate match
      case TablePredicate.And(
            TablePredicate.Compare("pk", TableCompareOp.Ge, Cell.Int32(150)),
            TablePredicate.Compare("pk", TableCompareOp.Le, Cell.Int32(160)),
          ) =>
        ()
      case other => fail(s"expected the pushed range, got $other")
  }

  it should "drop a probe batch whose keys are all outside the build range" in {
    val probe = recordingSource(probeSchema, intRows((1 to 50).toVector, k => k))
    val build = recordingSource(buildSchema, intPairs((100, 1)))
    val sql = "select p.pk, b.bv from p join b on p.pk = b.bk order by p.pk"
    rowsOf(
      Sql.run(
        sql,
        Map[String, Dataset[Row]](
          "p" -> Dataset.fromSource(probe.source),
          "b" -> Dataset.fromSource(build.source),
        ),
      ),
    ) shouldBe
      Vector.empty[Vector[Cell]]
    RuntimeFilter.filtersBuiltForTest shouldBe 1
    RuntimeFilter.rowsFilteredForTest should be >= 50L
  }

  it should "keep duplicate-key multiplicity and null keys on both sides" in {
    val probe = recordingSource(
      probeSchema,
      Vector(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(1), Cell.Int32(11)),
        Vector(Cell.Null, Cell.Int32(12)),
        Vector(Cell.Int32(2), Cell.Int32(13)),
        Vector(Cell.Int32(3), Cell.Int32(14)),
      ),
    )
    val build = recordingSource(
      buildSchema,
      Vector(
        Vector(Cell.Int32(1), Cell.Int32(100)),
        Vector(Cell.Int32(1), Cell.Int32(101)),
        Vector(Cell.Null, Cell.Int32(102)),
        Vector(Cell.Int32(3), Cell.Int32(103)),
      ),
    )
    val sql = "select p.pk, p.pv, b.bv from p join b on p.pk = b.bk order by p.pk, p.pv, b.bv"
    val got =
      rowsOf(
        Sql.run(
          sql,
          Map[String, Dataset[Row]](
            "p" -> Dataset.fromSource(probe.source),
            "b" -> Dataset.fromSource(build.source),
          ),
        ),
      )
    got shouldBe Vector(
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(100)),
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(101)),
      Vector(Cell.Int32(1), Cell.Int32(11), Cell.Int32(100)),
      Vector(Cell.Int32(1), Cell.Int32(11), Cell.Int32(101)),
      Vector(Cell.Int32(3), Cell.Int32(14), Cell.Int32(103)),
    )
    RuntimeFilter.filtersBuiltForTest shouldBe 1
    RuntimeFilter.rowsFilteredForTest should be >= 1L
  }

  "an empty, large, or high-cardinality build" should "skip building the filter" in {
    val probe = recordingSource(probeSchema, intRows(Vector(1, 2, 3), k => k))
    val empty = recordingSource(buildSchema, Vector.empty)
    val emptySql = "select p.pk, b.bv from p join b on p.pk = b.bk order by p.pk"
    rowsOf(
      Sql.run(
        emptySql,
        Map[String, Dataset[Row]](
          "p" -> Dataset.fromSource(probe.source),
          "b" -> Dataset.fromSource(empty.source),
        ),
      ),
    ) shouldBe
      Vector.empty[Vector[Cell]]
    RuntimeFilter.filtersBuiltForTest shouldBe 0
    RuntimeFilter.filtersSkippedForTest should be >= 1

    RuntimeFilter.resetForTest()
    val large = recordingSource(buildSchema, intRows((1 to 300000).toVector, k => k))
    val largeSql = "select p.pk, b.bv from p join b on p.pk = b.bk order by p.pk"
    rowsOf(
      Sql.run(
        largeSql,
        Map[String, Dataset[Row]](
          "p" -> Dataset.fromSource(probe.source),
          "b" -> Dataset.fromSource(large.source),
        ),
      ),
    ) shouldBe
      Vector(
        Vector(Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(2)),
        Vector(Cell.Int32(3), Cell.Int32(3)),
      )
    RuntimeFilter.filtersBuiltForTest shouldBe 0
    RuntimeFilter.filtersSkippedForTest should be >= 1

    RuntimeFilter.resetForTest()
    val manyKeys = recordingSource(buildSchema, intRows((1 to 262144).toVector, k => k))
    rowsOf(
      Sql.run(
        largeSql,
        Map[String, Dataset[Row]](
          "p" -> Dataset.fromSource(probe.source),
          "b" -> Dataset.fromSource(manyKeys.source),
        ),
      ),
    ) shouldBe Vector(
      Vector(Cell.Int32(1), Cell.Int32(1)),
      Vector(Cell.Int32(2), Cell.Int32(2)),
      Vector(Cell.Int32(3), Cell.Int32(3)),
    )
    RuntimeFilter.filtersBuiltForTest shouldBe 0
    RuntimeFilter.filtersSkippedForTest should be >= 1
  }

  "a build above the old distinct cap" should "still build a filter and keep exact results" in {
    val probe = recordingSource(probeSchema, intRows(Vector(1, 2, 3, 6001), k => k))
    val build = recordingSource(buildSchema, intRows((1 to 6000).toVector, k => k))
    val sql = "select p.pk, b.bv from p join b on p.pk = b.bk order by p.pk"
    rowsOf(
      Sql.run(
        sql,
        Map[String, Dataset[Row]](
          "p" -> Dataset.fromSource(probe.source),
          "b" -> Dataset.fromSource(build.source),
        ),
      ),
    ) shouldBe Vector(
      Vector(Cell.Int32(1), Cell.Int32(1)),
      Vector(Cell.Int32(2), Cell.Int32(2)),
      Vector(Cell.Int32(3), Cell.Int32(3)),
    )
    RuntimeFilter.filtersBuiltForTest shouldBe 1
    RuntimeFilter.rowsFilteredForTest should be >= 1L
  }

  "a typed string join" should "filter the probe batches before probing" in {
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = true))
    val build = DatasetPlans.fromIterable(Seq("a" -> 1, "b" -> 2, "a" -> 3), 2)
    val probe =
      DatasetPlans.fromIterable(Seq("a" -> 10, "b" -> 20, "c" -> 30, "a" -> 40, "z" -> 50), 2)
    val joined = build.join(probe).collect().toVector.sortBy { case (key, (left, right)) =>
      (key, left, right)
    }
    joined shouldBe Vector(
      ("a", (1, 10)),
      ("a", (1, 40)),
      ("a", (3, 10)),
      ("a", (3, 40)),
      ("b", (2, 20)),
    )
    RuntimeFilter.filtersBuiltForTest should be >= 1
    RuntimeFilter.rowsFilteredForTest should be >= 1L
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    val rowPath = build.join(probe).collect().toVector.sortBy { case (key, (left, right)) =>
      (key, left, right)
    }
    rowPath shouldBe joined
  }

  "a typed int join" should "filter the probe batches before probing" in {
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = true))
    val build = DatasetPlans.fromIterable(Seq(1 -> 10, 2 -> 20, 2 -> 21), 2)
    val probe = DatasetPlans.fromIterable(Seq(2 -> 100, 3 -> 200, 2 -> 300), 2)
    val joined = build.join(probe).collect().toVector.sortBy { case (key, (left, right)) =>
      (key, left, right)
    }
    joined shouldBe Vector(
      (2, (20, 100)),
      (2, (20, 300)),
      (2, (21, 100)),
      (2, (21, 300)),
    )
    RuntimeFilter.filtersBuiltForTest should be >= 1
    RuntimeFilter.rowsFilteredForTest should be >= 1L
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    val rowPath = build.join(probe).collect().toVector.sortBy { case (key, (left, right)) =>
      (key, left, right)
    }
    rowPath shouldBe joined
  }

  "an outer join" should "keep every preserved probe row and build no filter" in {
    val probe = recordingSource(probeSchema, intRows(Vector(1, 2, 3, 4, 5), k => k))
    val build = recordingSource(buildSchema, intPairs((2, 20)))
    val sql = "select p.pk, b.bv from p left join b on p.pk = b.bk order by p.pk"
    rowsOf(
      Sql.run(
        sql,
        Map[String, Dataset[Row]](
          "p" -> Dataset.fromSource(probe.source),
          "b" -> Dataset.fromSource(build.source),
        ),
      ),
    ) shouldBe
      Vector(
        Vector(Cell.Int32(1), Cell.Null),
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Null),
      )
    RuntimeFilter.filtersBuiltForTest shouldBe 0
    RuntimeFilter.rowsFilteredForTest shouldBe 0L
    probe.predicate.get().isEmpty shouldBe true
  }

  "a Parquet probe" should "prune row groups outside the build range" in {
    withTempPath { path =>
      val ids = (1 to 300).toArray
      val data = DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", ids),
          WideInput.strings("payload", ids.map(id => s"p$id")),
        ),
        1,
      )
      ParquetWriter.write(data, path, rowGroupRows = 100)
      val seen = new AtomicReference[Vector[(Int, Int)]](Vector.empty)
      val probeSchema = Vector(
        ColumnField("k", ColumnKind.Int32),
        ColumnField("payload", ColumnKind.Utf8),
      )
      val probe = ParquetCountingSource(
        path,
        probeSchema,
        (group, leaf) => {
          val _ = seen.updateAndGet(found => found :+ (group, leaf))
        },
      )
      val build = recordingSource(buildSchema, intPairs((150, 1), (160, 2)))
      val sql = "select p.k, b.bv from p join b on p.k = b.bk order by p.k, b.bv"
      rowsOf(
        Sql.run(
          sql,
          Map[String, Dataset[Row]](
            "p" -> Dataset.fromSource(probe),
            "b" -> Dataset.fromSource(build.source),
          ),
        ),
      ) shouldBe
        Vector(Vector(Cell.Int32(150), Cell.Int32(1)), Vector(Cell.Int32(160), Cell.Int32(2)))
      seen.get().map(_._1).distinct shouldBe Vector(1)
      RuntimeFilter.filtersBuiltForTest shouldBe 1
    }
  }

  "a scan-side bloom" should "drop absent keys before payload decode and keep null keys" in {
    withTempPath { path =>
      val ids = (1 to 300).toArray
      val present = Array.fill(300)(true)
      present(4) = false
      val data = DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts("k", ids, present),
          WideInput.strings("payload", ids.map(id => s"p$id")),
        ),
        1,
      )
      ParquetWriter.write(data, path, rowGroupRows = 100)
      val schema = Vector(
        ColumnField("k", ColumnKind.Int32),
        ColumnField("payload", ColumnKind.Utf8),
      )
      val blocks = new Array[Long](8192)
      Vector(150, 160).foreach { key =>
        val hash = ScanBloom.mix64(key.toLong)
        val block = ScanBloom.blockIndex(hash, blocks.length - 1)
        blocks(block) = blocks(block) | ScanBloom.bitMask(hash)
      }
      val batches =
        ParquetReaderInternal
          .openBatches(
            path,
            schema,
            None,
            None,
            bloom = Some(new ScanBloom(ColumnKind.Int32, blocks)),
            bloomColumn = Some("k"),
          )
          .toVector
      val keys = batches.flatMap { batch =>
        batch
          .lift(0)
          .map(input => (0 until input.length).map(row => input.toColumn.cell(row)))
          .getOrElse(Vector.empty[Cell])
      }
      keys should contain theSameElementsAs Vector(Cell.Null, Cell.Int32(150), Cell.Int32(160))
      val payloads = batches.flatMap { batch =>
        batch
          .lift(1)
          .map(input => (0 until input.length).map(row => input.toColumn.cell(row)))
          .getOrElse(Vector.empty[Cell])
      }
      payloads should contain theSameElementsAs Vector(
        Cell.Utf8("p5"),
        Cell.Utf8("p150"),
        Cell.Utf8("p160"),
      )
    }
  }

  "a Parquet probe through the real source" should "use the installed bloom and keep exact results" in {
    withTempPath { path =>
      val ids = (1 to 300).toArray
      val data = DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", ids),
          WideInput.strings("payload", ids.map(id => s"p$id")),
        ),
        1,
      )
      ParquetWriter.write(data, path, rowGroupRows = 100)
      val probeSchema = Vector(
        ColumnField("k", ColumnKind.Int32),
        ColumnField("payload", ColumnKind.Utf8),
      )
      val build = recordingSource(buildSchema, intPairs((150, 1), (160, 2)))
      val sql = "select p.k, b.bv from p join b on p.k = b.bk order by p.k, b.bv"
      rowsOf(
        Sql.run(
          sql,
          Map[String, Dataset[Row]](
            "p" -> Dataset.fromSource(ParquetReader.source(path, probeSchema)),
            "b" -> Dataset.fromSource(build.source),
          ),
        ),
      ) shouldBe
        Vector(Vector(Cell.Int32(150), Cell.Int32(1)), Vector(Cell.Int32(160), Cell.Int32(2)))
      RuntimeFilter.filtersBuiltForTest shouldBe 1
      // The scan applied the bloom itself, so the post-scan filter pass drops nothing.
      RuntimeFilter.rowsFilteredForTest shouldBe 0L
    }
  }

  "other wide join key kinds" should "match the row path" in {
    val cases: Vector[(ColumnKind, Vector[Cell], Vector[Cell])] = Vector(
      (
        ColumnKind.Date,
        Vector(Cell.Date(10), Cell.Date(12)),
        Vector(Cell.Date(10), Cell.Date(11)),
      ),
      (
        ColumnKind.Timestamp,
        Vector(Cell.Timestamp(1000L), Cell.Timestamp(2000L)),
        Vector(Cell.Timestamp(1000L), Cell.Timestamp(1500L)),
      ),
      (
        ColumnKind.Time,
        Vector(Cell.Time(100L), Cell.Time(200L)),
        Vector(Cell.Time(100L), Cell.Time(150L)),
      ),
      (
        ColumnKind.Binary,
        Vector(
          Cell.Binary(BinaryBytes(Array[Byte](1, 2))),
          Cell.Binary(BinaryBytes(Array[Byte](3))),
        ),
        Vector(
          Cell.Binary(BinaryBytes(Array[Byte](1, 2))),
          Cell.Binary(BinaryBytes(Array[Byte](9))),
        ),
      ),
      (
        ColumnKind.Uuid,
        Vector(Cell.Uuid(1L, 2L), Cell.Uuid(3L, 4L)),
        Vector(Cell.Uuid(1L, 2L), Cell.Uuid(9L, 9L)),
      ),
      (
        ColumnKind.Decimal(9, 2),
        Vector(Cell.Decimal(9, 2, 100L), Cell.Decimal(9, 2, 200L)),
        Vector(Cell.Decimal(9, 2, 100L), Cell.Decimal(9, 2, 150L)),
      ),
    )
    cases.foreach { (kind, buildKeys, probeKeys) =>
      RuntimeFilter.resetForTest()
      val probe = datasetOf(ColumnField("pk", kind), probeKeys)
      val build = datasetOf(ColumnField("bk", kind), buildKeys)
      val tables: Map[String, Dataset[Row]] = Map("p" -> probe, "b" -> build)
      val sql =
        "select p.pk as pk, p.pv as pv, b.bv as bv from p join b on p.pk = b.bk order by p.pv, b.bv"
      EngineConfig.set(EngineConfig.get.copy(columnarExecution = true))
      val columnar = rowsOf(Sql.run(sql, tables))
      EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
      val rowPath = rowsOf(Sql.run(sql, tables))
      withClue(s"kind $kind") {
        columnar shouldBe rowPath
        columnar.nonEmpty shouldBe true
      }
      if kind != ColumnKind.Decimal(9, 2) then
        withClue(s"kind $kind") {
          RuntimeFilter.filtersBuiltForTest should be >= 1
        }
    }
  }

  private final class RecordingSource(
      val schema: Vector[ColumnField],
      data: Vector[Vector[Cell]],
      val predicate: AtomicReference[Option[TablePredicate]],
      val scans: AtomicInteger,
  ) extends TableSource:
    def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
      scan(projection, limit, None)

    override def scan(
        projection: Option[Seq[String]],
        limit: Option[Long],
        predicate: Option[TablePredicate],
    ): ColumnarCursor =
      val _ = scans.incrementAndGet()
      val _ = this.predicate.set(predicate)
      val names = projection.map(_.toVector).getOrElse(schema.map(_.name))
      val fields = schema.toArray
      val rows = data.map(_.toArray).toArray
      val columns = names.map { name =>
        val ordinal = schema.indexWhere(_.name == name)
        ColumnPlans.ofCells(fields(ordinal), rows.map(row => row(ordinal)).toVector)
      }
      val _ = limit
      ColumnarCursor.of(Vector(Column.batch(columns)))

  private final case class RecordedSource(
      source: RecordingSource,
      predicate: AtomicReference[Option[TablePredicate]],
  )

  private def recordingSource(
      schema: Vector[ColumnField],
      data: Vector[Vector[Cell]],
  ): RecordedSource =
    val predicate = new AtomicReference[Option[TablePredicate]](None)
    val scans = new AtomicInteger(0)
    val source = new RecordingSource(schema, data, predicate, scans)
    RecordedSource(source, predicate)

  private def intRows(keys: Vector[Int], value: Int => Int): Vector[Vector[Cell]] =
    keys.map(k => Vector(Cell.Int32(k), Cell.Int32(value(k))))

  private def intPairs(pairs: (Int, Int)*): Vector[Vector[Cell]] =
    pairs.toVector.map { (key, value) => Vector(Cell.Int32(key), Cell.Int32(value)) }

  private def datasetOf(keyField: ColumnField, keyCells: Vector[Cell]): Dataset[Row] =
    val values = keyCells.indices.map(index => Cell.Int32(index)).toVector
    val valueName = if keyField.name == "pk" then "pv" else "bv"
    Dataset.fromColumns(
      Vector(
        ColumnPlans.ofCells(keyField, keyCells),
        ColumnPlans.ofCells(ColumnField(valueName, ColumnKind.Int32), values),
      ),
    )

  private def rowsOf(result: QueryResult): Vector[Vector[Cell]] = result match
    case QueryResult.Rows(rows) => rows.collect().map(_.cells).toVector
    case QueryResult.Value(value, _) => fail(s"expected rows, got $value")

  private def withTempPath(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-runtime-join-filter")
    val file = dir.resolve("probe.parquet")
    try body(file)
    finally
      val _ = Files.deleteIfExists(file)
      val _ = Files.deleteIfExists(dir)

end TestRuntimeJoinFilter
