package com.ewoodbury.scarlet.parquet

import java.io.{ByteArrayOutputStream, RandomAccessFile}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{WideColumns, WideInput}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.*
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Row-group statistics cover ordered strings, dates, timestamps, and decimals, and a page index
 * lets a selective scan skip a data page. A bound is used only when it cannot hide a matching row:
 * `min_value` is ordered by the type, deprecated `min` needs a known column order, and a truncated
 * side is ignored.
 */
class TestParquetStatsPageIndex extends AnyFlatSpec with Matchers:

  ExecutionModuleSupport.initialize()

  private val textSchema = Vector(ColumnField("s", ColumnKind.Utf8))

  "string statistics" should "skip row groups that cannot match ordered UTF-8 bounds" in {
    withPath { path =>
      val values = Array("apple", "banana", "mango", "pear", "xray", "zebra", "éclair", "ñandú")
      ParquetWriter.write(
        DatasetPlans.ofColumns(Vector(WideInput.strings("s", values)), 1),
        path,
        rowGroupRows = 2,
      )
      val eqMango = compare("s", TableCompareOp.Eq, Cell.Utf8("mango"))
      seen(path, textSchema, eqMango) shouldBe (Vector(Vector(Cell.Utf8("mango"))), Vector(1))
      val belowC = compare("s", TableCompareOp.Lt, Cell.Utf8("c"))
      seen(path, textSchema, belowC) shouldBe (
        Vector(Vector(Cell.Utf8("apple")), Vector(Cell.Utf8("banana"))),
        Vector(0),
      )
      val toBanana = compare("s", TableCompareOp.Le, Cell.Utf8("banana"))
      seen(path, textSchema, toBanana) shouldBe (
        Vector(Vector(Cell.Utf8("apple")), Vector(Cell.Utf8("banana"))),
        Vector(0),
      )
      val afterX = compare("s", TableCompareOp.Gt, Cell.Utf8("x"))
      val afterRows = seen(path, textSchema, afterX)
      afterRows._2.sorted shouldBe Vector(2, 3)
      afterRows._1.map(row => row.lift(0).getOrElse(fail("missing cell"))) shouldBe Vector(
        Cell.Utf8("xray"),
        Cell.Utf8("zebra"),
        Cell.Utf8("éclair"),
        Cell.Utf8("ñandú"),
      )
      val fromMango = compare("s", TableCompareOp.Ge, Cell.Utf8("mango"))
      seen(path, textSchema, fromMango)._2.sorted shouldBe Vector(1, 2, 3)
      val range = TablePredicate.And(
        compare("s", TableCompareOp.Ge, Cell.Utf8("mango")),
        compare("s", TableCompareOp.Le, Cell.Utf8("pear")),
      )
      seen(path, textSchema, range) shouldBe (
        Vector(Vector(Cell.Utf8("mango")), Vector(Cell.Utf8("pear"))),
        Vector(1),
      )
      val accent = compare("s", TableCompareOp.Eq, Cell.Utf8("éclair"))
      seen(path, textSchema, accent) shouldBe (Vector(Vector(Cell.Utf8("éclair"))), Vector(3))
    }
  }

  "date, timestamp, and decimal statistics" should "skip groups outside the bounds, including the boundary" in {
    withPath { path =>
      val days = Array(0, 1, 100, 200)
      ParquetWriter.write(
        DatasetPlans.ofColumns(Vector(WideInput.dates("d", days)), 1),
        path,
        rowGroupRows = 2,
      )
      val schema = Vector(ColumnField("d", ColumnKind.Date))
      seen(path, schema, compare("d", TableCompareOp.Lt, Cell.Date(50))) shouldBe (
        Vector(Vector(Cell.Date(0)), Vector(Cell.Date(1))),
        Vector(0),
      )
      seen(path, schema, compare("d", TableCompareOp.Eq, Cell.Date(1))) shouldBe (
        Vector(Vector(Cell.Date(1))),
        Vector(0),
      )
      seen(path, schema, compare("d", TableCompareOp.Eq, Cell.Date(2)))._2 shouldBe Vector
        .empty[Int]
    }
    withPath { path =>
      val micros = Array(0L, 1000L, 5000000L, 9000000L)
      ParquetWriter.write(
        DatasetPlans.ofColumns(Vector(WideInput.timestamps("t", micros)), 1),
        path,
        rowGroupRows = 2,
      )
      val schema = Vector(ColumnField("t", ColumnKind.Timestamp))
      seen(path, schema, compare("t", TableCompareOp.Le, Cell.Timestamp(1000L))) shouldBe (
        Vector(Vector(Cell.Timestamp(0L)), Vector(Cell.Timestamp(1000L))),
        Vector(0),
      )
      seen(path, schema, compare("t", TableCompareOp.Eq, Cell.Timestamp(5000000L))) shouldBe (
        Vector(Vector(Cell.Timestamp(5000000L))),
        Vector(1),
      )
    }
    withPath { path =>
      val amounts = Array(100L, 250L, 1000L, 2000L)
      ParquetWriter.write(
        DatasetPlans.ofColumns(Vector(WideInput.decimals("n", 4, 2, amounts)), 1),
        path,
        rowGroupRows = 2,
      )
      val schema = Vector(ColumnField("n", ColumnKind.Decimal(4, 2)))
      seen(path, schema, compare("n", TableCompareOp.Eq, Cell.Decimal(4, 2, 250L))) shouldBe (
        Vector(Vector(Cell.Decimal(4, 2, 250L))),
        Vector(0),
      )
      seen(path, schema, compare("n", TableCompareOp.Gt, Cell.Decimal(4, 2, 250L))) shouldBe (
        Vector(Vector(Cell.Decimal(4, 2, 1000L)), Vector(Cell.Decimal(4, 2, 2000L))),
        Vector(1),
      )
    }
  }

  "a written page index" should "round-trip column order, page bounds, and first-row offsets" in {
    withPath { path =>
      val ids = Array(3, 1, 4)
      ParquetWriter.write(DatasetPlans.ofColumns(Vector(WideInput.ints("id", ids)), 1), path, 10)
      val file = new RandomAccessFile(path.toFile, "r")
      try
        val meta = ParquetMeta.readFooter(file)
        meta.columnOrders shouldBe Vector(true)
        val chunk = meta.rowGroups
          .lift(0)
          .flatMap(_.chunks.lift(0))
          .getOrElse(fail("expected one column chunk"))
        val index = chunk.pageIndex.getOrElse(fail("expected a page index"))
        val locations =
          ParquetMeta.parseOffsetIndex(readRange(file, index.offsetOffset, index.offsetLength))
        val pages =
          ParquetMeta.parseColumnIndex(readRange(file, index.columnOffset, index.columnLength))
        locations.map(_.firstRow) shouldBe Vector(0L)
        locations.map(_.compressedSize).exists(_ > 0) shouldBe true
        pages.map(_.nullPage) shouldBe Vector(false)
        pages.map(page => ParquetMeta.statLong(ParquetFormat.TypeInt32, page.min)) shouldBe
          Vector(Some(1L))
        pages.map(page => ParquetMeta.statLong(ParquetFormat.TypeInt32, page.max)) shouldBe
          Vector(Some(4L))
      finally file.close()
    }
  }

  "page statistics" should "skip a later page and still return the earlier rows" in {
    withPath { path =>
      val count = 40000
      val ids = Array.tabulate(count)(identity)
      val names = Array.tabulate(count)(i => i.toString)
      val schema =
        Vector(ColumnField("id", ColumnKind.Int32), ColumnField("name", ColumnKind.Utf8))
      ParquetWriter.write(
        DatasetPlans
          .ofColumns(Vector(WideInput.ints("id", ids), WideInput.strings("name", names)), 1),
        path,
        rowGroupRows = count,
      )
      val file = new RandomAccessFile(path.toFile, "r")
      val second =
        try
          val meta = ParquetMeta.readFooter(file)
          val chunk = meta.rowGroups
            .lift(0)
            .flatMap(_.chunks.lift(0))
            .getOrElse(fail("expected the id chunk"))
          val index = chunk.pageIndex.getOrElse(fail("expected a page index"))
          val locations =
            ParquetMeta.parseOffsetIndex(readRange(file, index.offsetOffset, index.offsetLength))
          locations.map(_.firstRow) shouldBe Vector(0L, 20000L)
          locations.lift(1).map(_.offset).getOrElse(fail("expected a second page"))
        finally file.close()
      val predicate = compare("id", TableCompareOp.Lt, Cell.Int32(10))
      val (rows, groups) = seen(path, schema, predicate)
      groups shouldBe Vector(0)
      rows shouldBe (0 until 10).map(i => Vector(Cell.Int32(i), Cell.Utf8(i.toString))).toVector
      val sqlFile = new RandomAccessFile(path.toFile, "rw")
      try
        sqlFile.seek(second)
        sqlFile.write(0)
      finally sqlFile.close()
      val tables = Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema)))
      Sql.run("select id, name from t where id < 10", tables) match
        case QueryResult.Rows(result) =>
          result.collect().toList.map(_.cells) shouldBe (0 until 10)
            .map(i => Vector(Cell.Int32(i), Cell.Utf8(i.toString)))
            .toList
        case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")
        case QueryResult.Value(None, _) => fail("expected a scalar value")
      an[Exception] should be thrownBy {
        Sql.run(
          "select id from t",
          Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema))),
        ) match
          case QueryResult.Rows(result) => result.collect()
          case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")
          case QueryResult.Value(None, _) => fail("expected a scalar value")
      }
    }
  }

  it should "skip an all-present page for IS NULL and keep a null page" in {
    withPath { path =>
      val count = 20001
      val ids = Array.tabulate(count)(identity)
      val present = Array.tabulate(count)(i => i != count - 1)
      val schema = Vector(ColumnField("id", ColumnKind.Int32))
      ParquetWriter.write(
        DatasetPlans.ofColumns(Vector(WideInput.nullableInts("id", ids, present)), 1),
        path,
        rowGroupRows = count,
      )
      val predicate = TablePredicate.IsNull("id")
      seen(path, schema, predicate) shouldBe (Vector(Vector(Cell.Null)), Vector(0))
      val notNull = TablePredicate.IsNotNull("id")
      seen(path, schema, notNull)._1.length shouldBe count - 1
      val file = new RandomAccessFile(path.toFile, "rw")
      try
        val meta = ParquetMeta.readFooter(file)
        val chunk = meta.rowGroups
          .lift(0)
          .flatMap(_.chunks.lift(0))
          .getOrElse(fail("expected a column chunk"))
        val index = chunk.pageIndex.getOrElse(fail("expected a page index"))
        val locations =
          ParquetMeta.parseOffsetIndex(readRange(file, index.offsetOffset, index.offsetLength))
        val first = locations.lift(0).map(_.offset).getOrElse(fail("expected a first page"))
        file.seek(first)
        file.write(0)
      finally file.close()
      seen(path, schema, predicate) shouldBe (Vector(Vector(Cell.Null)), Vector(0))
    }
  }

  it should "read every page when the predicate cannot use the index" in {
    withPath { path =>
      val count = 40000
      val ids = Array.tabulate(count)(identity)
      ParquetWriter.write(
        DatasetPlans.ofColumns(Vector(WideInput.ints("id", ids)), 1),
        path,
        rowGroupRows = count,
      )
      val file = new RandomAccessFile(path.toFile, "rw")
      try
        val meta = ParquetMeta.readFooter(file)
        val chunk = meta.rowGroups
          .lift(0)
          .flatMap(_.chunks.lift(0))
          .getOrElse(fail("expected a column chunk"))
        val index = chunk.pageIndex.getOrElse(fail("expected a page index"))
        val locations =
          ParquetMeta.parseOffsetIndex(readRange(file, index.offsetOffset, index.offsetLength))
        val second = locations.lift(1).map(_.offset).getOrElse(fail("expected a second page"))
        file.seek(second)
        file.write(0)
      finally file.close()
      val like = compare("id", TableCompareOp.Like, Cell.Int32(1))
      an[Exception] should be thrownBy {
        val _ = seen(path, Vector(ColumnField("id", ColumnKind.Int32)), like)
      }
    }
  }

  "statistics bounds" should "ignore truncated sides, unknown order, and a missing column order" in {
    val min = "apple".getBytes(StandardCharsets.UTF_8)
    val max = "banana".getBytes(StandardCharsets.UTF_8)
    val schema = textSchema
    val stats = Vector(ColumnStatistics("s", 2L, Some(0L), None, None))
    def decide(meta: ParquetMeta.FileMeta, value: String): Boolean =
      val chunk = meta.rowGroups
        .lift(0)
        .flatMap(_.chunks.lift(0))
        .flatMap(_.statistics)
        .getOrElse(fail("expected statistics"))
      val orderKnown = meta.columnOrders.lift(0).contains(true)
      val (low, high) = ParquetPredicateEval.usableText(chunk, orderKnown)
      ParquetPredicateEval.groupMayMatch(
        compare("s", TableCompareOp.Eq, Cell.Utf8(value)),
        schema,
        stats,
        Vector(ParquetPredicateEval.TextBound("s", low, high)),
      )
    val valuesOnly = footer(valueStats(min, max, exactMin = true), None)
    valuesOnly.columnOrders.isEmpty shouldBe true
    valuesOnly.rowGroups
      .lift(0)
      .flatMap(_.chunks.lift(0))
      .flatMap(_.pageIndex)
      .isEmpty shouldBe true
    decide(valuesOnly, "mango") shouldBe false
    decide(valuesOnly, "apricot") shouldBe true
    val deprecated = footer(deprecatedStats(min, max), None)
    decide(deprecated, "mango") shouldBe true
    val undefined = footer(deprecatedStats(min, max), Some(Vector(false)))
    decide(undefined, "mango") shouldBe true
    val ordered = footer(deprecatedStats(min, max), Some(Vector(true)))
    decide(ordered, "mango") shouldBe false
    val truncated = footer(valueStats(min, max, exactMin = false), Some(Vector(true)))
    decide(truncated, "zebra") shouldBe false
    decide(truncated, "aardvark") shouldBe true
    val idStats = Vector(ColumnStatistics("id", 10L, Some(0L), Some(1L), Some(10L)))
    val both = Vector(ColumnField("s", ColumnKind.Utf8), ColumnField("id", ColumnKind.Int32))
    val text = Vector(ParquetPredicateEval.TextBound("s", Some(min), Some(max)))
    val mixed = TablePredicate.Or(
      compare("s", TableCompareOp.Eq, Cell.Utf8("mango")),
      compare("id", TableCompareOp.Eq, Cell.Int32(1)),
    )
    ParquetPredicateEval.groupMayMatch(mixed, both, idStats ++ stats, text) shouldBe true
    val neither = TablePredicate.Or(
      compare("s", TableCompareOp.Eq, Cell.Utf8("mango")),
      compare("id", TableCompareOp.Eq, Cell.Int32(50)),
    )
    ParquetPredicateEval.groupMayMatch(neither, both, idStats ++ stats, text) shouldBe false
  }

  "a multi-group page file" should "return the same rows as a full filter" in {
    withPath { path =>
      val count = 40002
      val ids = Array.tabulate(count)(identity)
      val schema = Vector(ColumnField("id", ColumnKind.Int32))
      ParquetWriter.write(
        DatasetPlans.ofColumns(Vector(WideInput.ints("id", ids)), 1),
        path,
        rowGroupRows = 20001,
      )
      val predicate = TablePredicate.Or(
        compare("id", TableCompareOp.Lt, Cell.Int32(3)),
        compare("id", TableCompareOp.Gt, Cell.Int32(40000)),
      )
      val (rows, groups) = seen(path, schema, predicate)
      groups.sorted shouldBe Vector(0, 1)
      rows shouldBe Vector(0, 1, 2, 40001).map(i => Vector(Cell.Int32(i)))
    }
  }

  private def compare(column: String, op: TableCompareOp, value: Cell): TablePredicate =
    TablePredicate.Compare(column, op, value)

  private def seen(
      path: Path,
      schema: Vector[ColumnField],
      predicate: TablePredicate,
  ): (Vector[Vector[Cell]], Vector[Int]) =
    val seenGroups = new java.util.concurrent.atomic.AtomicReference(Vector.empty[Int])
    val batches = ParquetReaderInternal.openBatches(
      path,
      schema,
      None,
      Some(predicate),
      onDecode = (group, _) => {
        val _ = seenGroups.updateAndGet { found =>
          if found.contains(group) then found else found :+ group
        }
      },
    )
    val rows =
      try batches.toVector.flatMap(inputs => WideColumns(inputs).rows.map(_.cells))
      finally batches.close()
    (rows, seenGroups.get())

  private def valueStats(min: Array[Byte], max: Array[Byte], exactMin: Boolean)(
      statistics: ThriftStruct,
  ): Unit =
    statistics.longField(3, 0L)
    statistics.binaryField(5, max)
    statistics.binaryField(6, min)
    if !exactMin then statistics.boolField(8, false)

  private def deprecatedStats(min: Array[Byte], max: Array[Byte])(statistics: ThriftStruct): Unit =
    statistics.binaryField(1, max)
    statistics.binaryField(2, min)
    statistics.longField(3, 0L)

  private def footer(
      statistics: ThriftStruct => Unit,
      orders: Option[Vector[Boolean]],
  ): ParquetMeta.FileMeta =
    val out = ByteArrayOutputStream()
    val meta = ThriftStruct(out)
    meta.intField(1, 1L)
    meta.listHeader(2, 2, Thrift.StructType)
    meta.listStruct { root =>
      root.textField(4, "schema")
      root.intField(5, 1L)
    }
    meta.listStruct { leaf =>
      leaf.intField(1, ParquetFormat.TypeByteArray.toLong)
      leaf.intField(3, ParquetFormat.RepetitionOptional.toLong)
      leaf.textField(4, "s")
    }
    meta.longField(3, 2L)
    meta.listHeader(4, 1, Thrift.StructType)
    meta.listStruct { group =>
      group.listHeader(1, 1, Thrift.StructType)
      group.listStruct { column =>
        column.structField(3) { data =>
          data.intField(1, ParquetFormat.TypeByteArray.toLong)
          data.listHeader(2, 1, Thrift.I32)
          data.intElement(ParquetFormat.Plain.toLong)
          data.listHeader(3, 1, Thrift.Binary)
          data.stringElement("s")
          data.intField(4, 0L)
          data.longField(5, 2L)
          data.longField(6, 1L)
          data.longField(7, 1L)
          data.longField(9, 4L)
          data.structField(12)(statistics)
        }
      }
      group.longField(3, 2L)
    }
    orders.foreach { flags =>
      meta.listHeader(7, flags.length, Thrift.StructType)
      flags.foreach { defined =>
        meta.listStruct { order =>
          if defined then order.structField(1)(_ => ())
        }
      }
    }
    meta.stop()
    ParquetMeta.parse(out.toByteArray)

  private def readRange(file: RandomAccessFile, offset: Long, length: Int): Array[Byte] =
    file.seek(offset)
    val bytes = new Array[Byte](length)
    val read = file.read(bytes)
    if read != length then fail(s"read $read of $length index bytes")
    bytes

  private def withPath(body: Path => Unit): Unit =
    val path = Files.createTempFile("scarlet-parquet-stats", ".parquet")
    try body(path)
    finally
      val _ = Files.deleteIfExists(path)
