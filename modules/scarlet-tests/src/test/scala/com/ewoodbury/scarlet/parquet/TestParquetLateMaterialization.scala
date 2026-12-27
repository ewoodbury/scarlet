package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicReference

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{WideColumns, WideInput}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.{ParquetPredicateEval, ParquetReaderInternal}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Pins predicate-first late materialization: only predicate columns are decoded first, a group
 * with no survivors decodes no payload column, surviving rows are compacted with every kind and
 * null preserved, and end-to-end SQL results match a full scan across nulls, NaN, IS NULL, LIMIT,
 * maxInputRows, and multi-row-group files.
 */
class TestParquetLateMaterialization extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val wideSchema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("name", ColumnKind.Utf8),
    ColumnField("score", ColumnKind.Float64),
    ColumnField("small", ColumnKind.Float32),
    ColumnField("amount", ColumnKind.Decimal(9, 2)),
    ColumnField("day", ColumnKind.Date),
    ColumnField("moment", ColumnKind.Timestamp),
    ColumnField("flag", ColumnKind.Bool),
    ColumnField("bin", ColumnKind.Binary),
    ColumnField("uid", ColumnKind.Uuid),
  )

  "late materialization" should "decode only predicate columns when no row survives a group" in {
    val schema = Vector(
      ColumnField("id", ColumnKind.Int32),
      ColumnField("payload", ColumnKind.Utf8),
      ColumnField("extra", ColumnKind.Int64),
    )
    withTempPath { path =>
      val ids = (1 to 8).toArray
      val data = Dataset.fromColumns(
        Vector(
          Column.int32("id", ids),
          Column.utf8("payload", ids.map(id => s"p$id")),
          Column.int64("extra", ids.map(_.toLong * 10L)),
        ),
      )
      ParquetWriter.write(data, path, rowGroupRows = 4)
      val pushed = TablePredicate.And(
        TablePredicate.Compare("id", TableCompareOp.Gt, Cell.Int32(2)),
        TablePredicate.Compare("id", TableCompareOp.Lt, Cell.Int32(3)),
      )
      val seen = new AtomicReference[Vector[(Int, Int)]](Vector.empty)
      val batches = ParquetReaderInternal.openBatches(
        path,
        schema,
        Some(Vector("payload")),
        Some(pushed),
        onDecode = (group, leaf) => {
          val _ = seen.updateAndGet(found => found :+ (group, leaf))
        },
      )
      try batches.toVector shouldBe empty
      finally batches.close()
      seen.get() shouldBe Vector((0, 0))
    }
  }

  it should "compact surviving rows and decode predicate columns first" in {
    val schema = Vector(
      ColumnField("id", ColumnKind.Int32),
      ColumnField("payload", ColumnKind.Utf8),
    )
    withTempPath { path =>
      val ids = (1 to 8).toArray
      val data = Dataset.fromColumns(
        Vector(
          Column.int32("id", ids),
          Column.utf8("payload", ids.map(id => s"p$id")),
        ),
      )
      ParquetWriter.write(data, path, rowGroupRows = 4)
      val seen = new AtomicReference[Vector[(Int, Int)]](Vector.empty)
      val batches = ParquetReaderInternal.openBatches(
        path,
        schema,
        Some(Vector("payload")),
        Some(TablePredicate.Compare("id", TableCompareOp.Ge, Cell.Int32(3))),
        onDecode = (group, leaf) => {
          val _ = seen.updateAndGet(found => found :+ (group, leaf))
        },
      )
      val rows =
        try batches.toVector.flatMap(inputs => WideColumns(inputs).rows.map(_.cells))
        finally batches.close()
      rows shouldBe (3 to 8).map(id => Vector(Cell.Utf8(s"p$id"))).toVector
      // Decode order across groups is parallel; within a group the predicate leaf (0) is
      // always decoded before the payload leaf (1).
      val decoded = seen.get()
      decoded.toSet shouldBe Set((0, 0), (0, 1), (1, 0), (1, 1))
      decoded.indexOf((0, 0)) shouldBe <(decoded.indexOf((0, 1)))
      decoded.indexOf((1, 0)) shouldBe <(decoded.indexOf((1, 1)))
    }
  }

  it should "keep the predicate column in projection order when it is also projected" in {
    val schema = Vector(
      ColumnField("id", ColumnKind.Int32),
      ColumnField("payload", ColumnKind.Utf8),
    )
    withTempPath { path =>
      val ids = (1 to 8).toArray
      val data = Dataset.fromColumns(
        Vector(
          Column.int32("id", ids),
          Column.utf8("payload", ids.map(id => s"p$id")),
        ),
      )
      ParquetWriter.write(data, path, rowGroupRows = 4)
      val seen = new AtomicReference[Vector[(Int, Int)]](Vector.empty)
      val batches = ParquetReaderInternal.openBatches(
        path,
        schema,
        Some(Vector("id", "payload")),
        Some(TablePredicate.Compare("id", TableCompareOp.Lt, Cell.Int32(3))),
        onDecode = (group, leaf) => {
          val _ = seen.updateAndGet(found => found :+ (group, leaf))
        },
      )
      val rows =
        try batches.toVector.flatMap(inputs => WideColumns(inputs).rows.map(_.cells))
        finally batches.close()
      rows shouldBe Vector(
        Vector(Cell.Int32(1), Cell.Utf8("p1")),
        Vector(Cell.Int32(2), Cell.Utf8("p2")),
      )
      seen.get() shouldBe Vector((0, 0), (0, 1))
    }
  }

  it should "evaluate every supported kind and keep rows it cannot decide" in {
    val table = WideColumns(
      Vector(
        WideInput.nullableInts("i", Array(5, 0), Array(true, false)),
        WideInput.nullableDecimals("d", 9, 2, Array(1234L, 0L), Array(true, false)),
        WideInput.nullableDates("day", Array(19789, 0), Array(true, false)),
        WideInput.nullableTimestamps("ts", Array(1000L, 0L), Array(true, false)),
        WideInput.nullableBinaries(
          "bin",
          Array(BinaryBytes(Array[Byte](1, 2)), BinaryBytes.empty),
          Array(true, false),
        ),
        WideInput.nullableUuids("uid", Array(10L, 0L), Array(20L, 0L), Array(true, false)),
        WideInput.nullableDoubles("f", Array(Double.NaN, 1.5), Array(true, true)),
      ),
    )
    val columns = table.columns.map(column => column.field.name -> column).toMap
    def eval(predicate: TablePredicate, row: Int): Option[Boolean] =
      ParquetPredicateEval.eval(predicate, columns, row)
    eval(TablePredicate.Compare("i", TableCompareOp.Eq, Cell.Int32(5)), 0) shouldBe Some(true)
    eval(TablePredicate.Compare("i", TableCompareOp.Eq, Cell.Int32(5)), 1) shouldBe Some(false)
    eval(TablePredicate.IsNull("i"), 1) shouldBe Some(true)
    eval(TablePredicate.IsNotNull("i"), 1) shouldBe Some(false)
    eval(TablePredicate.Compare("d", TableCompareOp.Eq, Cell.Decimal(9, 2, 1234L)), 0) shouldBe
      Some(true)
    eval(TablePredicate.Compare("day", TableCompareOp.Gt, Cell.Date(19788)), 0) shouldBe Some(true)
    eval(TablePredicate.Compare("ts", TableCompareOp.Eq, Cell.Timestamp(1000L)), 0) shouldBe
      Some(true)
    eval(
      TablePredicate
        .Compare("bin", TableCompareOp.Eq, Cell.Binary(BinaryBytes(Array[Byte](1, 2)))),
      0,
    ) shouldBe Some(true)
    eval(TablePredicate.Compare("uid", TableCompareOp.Eq, Cell.Uuid(10L, 20L)), 0) shouldBe
      Some(true)
    eval(TablePredicate.Compare("f", TableCompareOp.Gt, Cell.Float64(0.0)), 0) shouldBe
      Option.empty[Boolean]
    eval(
      TablePredicate.Not(TablePredicate.Compare("f", TableCompareOp.Gt, Cell.Float64(0.0))),
      0,
    ) shouldBe Option.empty[Boolean]
    eval(
      TablePredicate.Or(
        TablePredicate.Compare("i", TableCompareOp.Eq, Cell.Int32(5)),
        TablePredicate.Compare("day", TableCompareOp.Lt, Cell.Date(0)),
      ),
      0,
    ) shouldBe Some(true)
    eval(
      TablePredicate.And(
        TablePredicate.Compare("i", TableCompareOp.Eq, Cell.Int32(5)),
        TablePredicate.Compare("day", TableCompareOp.Lt, Cell.Date(0)),
      ),
      0,
    ) shouldBe Some(false)
  }

  it should "compile row predicates to the same decisions as the general evaluator" in {
    val table = WideColumns(
      Vector(
        WideInput.nullableInts("i", Array(5, 0, 7), Array(true, false, true)),
        WideInput.nullableLongs("l", Array(5L, 9L, 0L), Array(true, true, false)),
        WideInput.nullableDecimals("d", 9, 2, Array(1234L, 0L, -500L), Array(true, false, true)),
        WideInput.nullableDates("day", Array(19789, 0, 19700), Array(true, false, true)),
        WideInput.nullableTimestamps("ts", Array(1000L, 0L, 2000L), Array(true, false, true)),
        WideInput.nullableTimes("t", Array(100L, 0L, 300L), Array(true, false, true)),
        WideInput.nullableBools("b", Array(true, false, true), Array(true, true, false)),
        WideInput.nullableStrings("s", Array("alpha", "", "beta"), Array(true, false, true)),
        WideInput.nullableDoubles("f", Array(1.5, Double.NaN, -2.0), Array(true, true, false)),
        WideInput.nullableFloats("g", Array(1.5f, 2.0f, 0.0f), Array(true, true, false)),
        WideInput.nullableBinaries(
          "bin",
          Array(BinaryBytes(Array[Byte](1, 2)), BinaryBytes.empty, BinaryBytes(Array[Byte](3))),
          Array(true, false, true),
        ),
        WideInput.nullableUuids(
          "uid",
          Array(10L, 0L, 30L),
          Array(20L, 0L, 40L),
          Array(true, false, true),
        ),
      ),
    )
    val columns = table.columns.map(column => column.field.name -> column).toMap
    val predicates = Vector(
      TablePredicate.Compare("i", TableCompareOp.Gt, Cell.Int32(5)),
      TablePredicate.Compare("i", TableCompareOp.Ne, Cell.Int32(5)),
      TablePredicate.Compare("l", TableCompareOp.Le, Cell.Int64(5L)),
      TablePredicate.Compare("d", TableCompareOp.Eq, Cell.Decimal(9, 2, 1234L)),
      TablePredicate.Compare("d", TableCompareOp.Lt, Cell.Decimal(9, 2, 0L)),
      TablePredicate.Compare("day", TableCompareOp.Ge, Cell.Date(19700)),
      TablePredicate.Compare("ts", TableCompareOp.Ne, Cell.Timestamp(1000L)),
      TablePredicate.Compare("t", TableCompareOp.Gt, Cell.Time(100L)),
      TablePredicate.Compare("b", TableCompareOp.Eq, Cell.Bool(true)),
      TablePredicate.Compare("b", TableCompareOp.Ne, Cell.Bool(false)),
      TablePredicate.Compare("s", TableCompareOp.Eq, Cell.Utf8("alpha")),
      TablePredicate.Compare("s", TableCompareOp.Ne, Cell.Utf8("alpha")),
      TablePredicate.Compare("s", TableCompareOp.Like, Cell.Utf8("a%")),
      TablePredicate.Compare("s", TableCompareOp.Unlike, Cell.Utf8("a%")),
      TablePredicate.Compare("f", TableCompareOp.Gt, Cell.Float64(0.0)),
      TablePredicate.Compare("g", TableCompareOp.Lt, Cell.Float32(1.5f)),
      TablePredicate
        .Compare("bin", TableCompareOp.Eq, Cell.Binary(BinaryBytes(Array[Byte](1, 2)))),
      TablePredicate.Compare("uid", TableCompareOp.Eq, Cell.Uuid(10L, 20L)),
      TablePredicate.Compare("uid", TableCompareOp.Ne, Cell.Uuid(10L, 20L)),
      TablePredicate.IsNull("s"),
      TablePredicate.IsNotNull("s"),
      TablePredicate.Compare("missing", TableCompareOp.Eq, Cell.Int32(1)),
      TablePredicate.Not(TablePredicate.Compare("f", TableCompareOp.Gt, Cell.Float64(0.0))),
      TablePredicate.Or(
        TablePredicate.Compare("i", TableCompareOp.Eq, Cell.Int32(5)),
        TablePredicate.Compare("s", TableCompareOp.Like, Cell.Utf8("b%")),
      ),
      TablePredicate.And(
        TablePredicate.Compare("i", TableCompareOp.Ge, Cell.Int32(5)),
        TablePredicate.Not(TablePredicate.IsNull("b")),
      ),
    )
    predicates.foreach { predicate =>
      val compiled = ParquetPredicateEval.compiled(predicate, columns)
      (0 until table.length).foreach { row =>
        val expected = ParquetPredicateEval.eval(predicate, columns, row) match
          case Some(true) => ParquetPredicateEval.True
          case Some(false) => ParquetPredicateEval.False
          case None => ParquetPredicateEval.Unknown
        withClue(s"$predicate row $row") {
          compiled.eval(row) shouldBe expected
        }
      }
    }
  }

  "SQL over a Parquet source" should "match a full scan for predicates, nulls, NaN, LIMIT, and all kinds" in {
    withTempPath { path =>
      ParquetWriter.write(wideTable(), path, rowGroupRows = 4)
      val source = ParquetReader.source(path, wideSchema)
      val eager = ParquetReader.read(path, wideSchema)
      val lazyTables: Map[String, Dataset[Row]] = Map("t" -> Dataset.fromSource(source))
      val eagerTables: Map[String, Dataset[Row]] = Map("t" -> eager)
      def check(sql: String): Unit =
        withClue(sql) {
          comparable(Sql.run(sql, lazyTables)) shouldBe comparable(Sql.run(sql, eagerTables))
        }
      check("select id, name from t where id >= 3 and id <= 8 order by id")
      check("select id, name from t where id > 2 and id < 3 order by id")
      check("select id, name from t where name is null order by id")
      check("select id, score from t where score > 1.0 order by id")
      check("select id, score from t where score <> 0.0 order by id")
      check("select id, small from t where small <> 0.5 order by id")
      check("select id, name from t where name = 'n5' order by id")
      check("select id, day from t where day >= date '2000-01-01' order by id")
      check("select id, moment from t where moment >= timestamp '2000-01-01 00:00:00' order by id")
      check("select id, name from t where id >= 2 order by id limit 5")
      check("select id, amount, day, moment, flag, bin, uid from t where id >= 5 order by id")
    }
  }

  it should "match a full scan under maxInputRows" in {
    withTempPath { path =>
      ParquetWriter.write(wideTable(), path, rowGroupRows = 4)
      val source = ParquetReader.source(path, wideSchema)
      val eager = ParquetReader.read(path, wideSchema)
      val lazyTables: Map[String, Dataset[Row]] = Map("t" -> Dataset.fromSource(source))
      val eagerTables: Map[String, Dataset[Row]] = Map("t" -> eager)
      val sql = "select id, name from t where id > 2 and id < 3 order by id"
      val high = QueryOptions(maxInputRows = Some(20L))
      comparable(Sql.run(sql, lazyTables, Seq.empty, high)) shouldBe
        comparable(Sql.run(sql, eagerTables, Seq.empty, high))
      val low = QueryOptions(maxInputRows = Some(1L))
      val lazyFailure = intercept[RowLimitExceededException] {
        val _ = cellsOf(Sql.run(sql, lazyTables, Seq.empty, low))
      }
      val eagerFailure = intercept[RowLimitExceededException] {
        val _ = cellsOf(Sql.run(sql, eagerTables, Seq.empty, low))
      }
      lazyFailure.limitRows shouldBe eagerFailure.limitRows
      lazyFailure.observedRows should be > lazyFailure.limitRows
      eagerFailure.observedRows should be > eagerFailure.limitRows
    }
  }

  it should "read nullable batches with the same cells as an eager scan" in {
    withTempPath { path =>
      ParquetWriter.write(wideTable(), path, rowGroupRows = 4)
      val eager = ParquetReader.read(path, wideSchema).collect().map(_.cells).toVector
      val batches = ParquetReader.batches(path, wideSchema)
      val batched =
        try
          batches.toVector.flatMap { columns =>
            Dataset.fromColumns(columns).collect().map(_.cells)
          }
        finally batches.close()
      def normalize(rows: Vector[Vector[Cell]]): Vector[Vector[Cell]] =
        rows.map(_.map {
          case Cell.Float64(value) if value.isNaN => Cell.Utf8("NaN")
          case Cell.Float32(value) if value.isNaN => Cell.Utf8("NaN")
          case other => other
        })
      normalize(batched) shouldBe normalize(eager)
    }
  }

  private def wideTable(): Dataset[Row] =
    val ids = (1 to 12).toArray
    val present = Array.fill(12)(true)
    val namePresent = present.updated(3, false).updated(8, false)
    val scorePresent = present.updated(5, false)
    val amountPresent = present.updated(3, false).updated(8, false)
    val dayPresent = present.updated(1, false).updated(6, false)
    val momentPresent = present.updated(4, false).updated(9, false)
    val flagPresent = present.updated(2, false).updated(7, false)
    val binPresent = present.updated(3, false).updated(10, false)
    val uidPresent = present.updated(1, false).updated(11, false)
    val scoreValues =
      Array(1.0, 2.0, Double.NaN, 0.5, -1.0, 3.0, 0.0, 2.5, Double.NaN, 1.5, 4.0, -0.5)
    val smallValues =
      Array(1.0f, 2.0f, Float.NaN, 0.5f, -1.0f, 3.0f, 0.0f, 2.5f, Float.NaN, 1.5f, 4.0f, -0.5f)
    Dataset.fromColumns(
      Vector(
        Column.nullableInt32("id", ids, present),
        Column.nullableUtf8("name", ids.map(id => s"n$id"), namePresent),
        Column.nullableFloat64("score", scoreValues, scorePresent),
        Column.nullableFloat32("small", smallValues, present),
        Column.nullableDecimal(
          "amount",
          9,
          2,
          ids.map(id => id.toLong * 100L),
          amountPresent,
        ),
        Column.nullableDate("day", ids.map(id => 19700 + id), dayPresent),
        Column.nullableTimestamp(
          "moment",
          ids.map(id => 1700000000000000L + id.toLong * 1000000L),
          momentPresent,
        ),
        Column.nullableBool("flag", ids.map(id => id % 2 == 0), flagPresent),
        Column.nullableBinary(
          "bin",
          ids.map(id => BinaryBytes(Array(id.toByte))),
          binPresent,
        ),
        Column.nullableUuid(
          "uid",
          ids.map(_.toLong),
          ids.map(_.toLong * 10L),
          uidPresent,
        ),
      ),
    )

  private def cellsOf(result: QueryResult): Vector[Vector[Cell]] = result match
    case QueryResult.Rows(rows) => rows.collect().map(_.cells).toVector
    case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")

    case QueryResult.Value(None, _) => fail("expected a scalar value")
  private def comparable(result: QueryResult): Vector[Vector[Cell]] =
    cellsOf(result).map(_.map {
      case Cell.Float64(value) if value.isNaN => Cell.Utf8("NaN")
      case Cell.Float32(value) if value.isNaN => Cell.Utf8("NaN")
      case other => other
    })

  private def withTempPath(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-late")
    val file = dir.resolve("data.parquet")
    try body(file)
    finally
      val _ = Files.deleteIfExists(file)
      val _ = Files.deleteIfExists(dir)
