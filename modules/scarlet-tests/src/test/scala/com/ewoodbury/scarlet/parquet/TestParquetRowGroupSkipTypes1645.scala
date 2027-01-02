package com.ewoodbury.scarlet.parquet

import java.io.RandomAccessFile
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.nio.{ByteBuffer, ByteOrder}
import java.sql.DriverManager
import java.util.concurrent.atomic.AtomicReference

import org.scalatest.BeforeAndAfterEach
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
 * Assignment 1645: row-group and page pruning for UTF-8, binary, float/double, boolean, IN lists,
 * IS NOT NULL, and decimals whose literal scale differs. A bound is used only when it cannot hide
 * a matching row: truncated sides, deprecated bounds without a type-defined order, and NaN that a
 * writer may leave out of float statistics all keep the group. The file cases are checked against
 * DuckDB's own answers on the same DuckDB-written file.
 */
final class TestParquetRowGroupSkipTypes1645
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("s", ColumnKind.Utf8),
    ColumnField("bin", ColumnKind.Binary),
    ColumnField("d", ColumnKind.Float64),
    ColumnField("f", ColumnKind.Float32),
    ColumnField("b", ColumnKind.Bool),
    ColumnField("dec", ColumnKind.Decimal(10, 2)),
    ColumnField("opt", ColumnKind.Int32),
  )

  private def writeFile(path: Path): Unit =
    duckExecute(
      s"""COPY (
         |  SELECT CAST(i AS INT) AS id,
         |         'grp-' || LPAD(CAST((i // 4096) AS VARCHAR), 2, '0') AS s,
         |         CAST(('bin-' || LPAD(CAST((i // 4096) AS VARCHAR), 2, '0')) AS BLOB) AS bin,
         |         CAST(i AS DOUBLE) / 4096.0 AS d,
         |         CAST(CAST(i AS DOUBLE) / 4096.0 AS FLOAT) AS f,
         |         (i >= 8192) AS b,
         |         CAST(CAST(i AS DOUBLE) * 0.25 AS DECIMAL(10, 2)) AS dec,
         |         CASE WHEN i < 4096 THEN NULL ELSE CAST(i AS INT) END AS opt
         |  FROM range(20480) t(i)
         |) TO '${path.toString}'
         |(FORMAT PARQUET, COMPRESSION 'uncompressed', ROW_GROUP_SIZE 4096)""".stripMargin,
    )

  private def withFile(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-rowgroup-skip-1645")
    val path = dir.resolve("data.parquet")
    try
      writeFile(path)
      rowGroupCount(path) shouldBe 5
      body(path)
    finally
      val _ = Files.deleteIfExists(path)
      val _ = Files.deleteIfExists(dir)

  "binary and text bounds" should "skip only groups outside unsigned byte bounds" in {
    val min = utf8("apple")
    val max = utf8("mango")
    mayMatch(
      ColumnKind.Binary,
      TableCompareOp.Eq,
      Cell.Binary(BinaryBytes(utf8("kiwi"))),
      min = Some(min),
      max = Some(max),
    ) shouldBe true
    mayMatch(
      ColumnKind.Binary,
      TableCompareOp.Eq,
      Cell.Binary(BinaryBytes(utf8("zebra"))),
      min = Some(min),
      max = Some(max),
    ) shouldBe false
    mayMatch(
      ColumnKind.Binary,
      TableCompareOp.Gt,
      Cell.Binary(BinaryBytes(utf8("mango"))),
      min = Some(min),
      max = Some(max),
    ) shouldBe false
    mayMatch(
      ColumnKind.Binary,
      TableCompareOp.Lt,
      Cell.Binary(BinaryBytes(utf8("apple"))),
      min = Some(min),
      max = Some(max),
    ) shouldBe false
    mayMatch(
      ColumnKind.Binary,
      TableCompareOp.Ne,
      Cell.Binary(BinaryBytes(utf8("apple"))),
      min = Some(utf8("apple")),
      max = Some(utf8("apple")),
    ) shouldBe false
    val high = Array(0x80.toByte)
    val low = Array(0x7f.toByte)
    mayMatch(
      ColumnKind.Binary,
      TableCompareOp.Gt,
      Cell.Binary(BinaryBytes(low)),
      min = Some(high),
      max = Some(high),
    ) shouldBe true
    mayMatch(
      ColumnKind.Binary,
      TableCompareOp.Gt,
      Cell.Binary(BinaryBytes(high)),
      min = Some(low),
      max = Some(low),
    ) shouldBe false
    mayMatch(
      ColumnKind.Binary,
      TableCompareOp.Lt,
      Cell.Binary(BinaryBytes(high)),
      min = Some(low),
      max = Some(low),
    ) shouldBe true
  }

  it should "keep a group when a side is truncated or the deprecated order is unknown" in {
    val min = utf8("apple")
    val exact = ParquetMeta.ChunkStatistics(
      Some(0L),
      Some(min),
      Some(utf8("mango")),
      minExact = false,
      maxExact = true,
    )
    val (exactMin, exactMax) = ParquetPageEval.usableText(exact, orderKnown = true)
    exactMin.isEmpty shouldBe true
    exactMax.map(_.toVector) shouldBe Some(utf8("mango").toVector)
    val maxTruncated = exact.copy(minExact = true, maxExact = false)
    val (truncatedMin, truncatedMax) =
      ParquetPageEval.usableText(maxTruncated, orderKnown = true)
    truncatedMin.map(_.toVector) shouldBe Some(min.toVector)
    truncatedMax.isEmpty shouldBe true
    val deprecated = ParquetMeta.ChunkStatistics(
      Some(0L),
      Some(min),
      Some(utf8("mango")),
      minIsValue = false,
      maxIsValue = false,
    )
    val (deprecatedMin, deprecatedMax) =
      ParquetPageEval.usableText(deprecated, orderKnown = false)
    deprecatedMin.isEmpty shouldBe true
    deprecatedMax.isEmpty shouldBe true
    val (orderedMin, orderedMax) =
      ParquetPageEval.usableText(deprecated, orderKnown = true)
    orderedMin.map(_.toVector) shouldBe Some(min.toVector)
    orderedMax.map(_.toVector) shouldBe Some(utf8("mango").toVector)
    val binary = ColumnKind.Binary
    val schema = Vector(ColumnField("c", binary))
    val stats = Vector(ColumnStatistics("c", 10L, Some(0L), None, None))
    val unknownOrder = Vector(
      ParquetPageEval.TextBound("c", None, None),
    )
    ParquetPageEval.groupMayMatch(
      TablePredicate.Compare(
        "c",
        TableCompareOp.Eq,
        Cell.Binary(BinaryBytes(utf8("zebra"))),
      ),
      schema,
      stats,
      unknownOrder,
    ) shouldBe true
    val truncatedText = Vector(ParquetPageEval.TextBound("c", Some(min), None))
    mayMatch(
      ColumnKind.Binary,
      TableCompareOp.Gt,
      Cell.Binary(BinaryBytes(utf8("banana"))),
      min = Some(min),
      max = None,
    ) shouldBe true
    ParquetPageEval.groupMayMatch(
      TablePredicate.Compare(
        "c",
        TableCompareOp.Gt,
        Cell.Binary(BinaryBytes(utf8("banana"))),
      ),
      schema,
      stats,
      truncatedText,
    ) shouldBe true
  }

  "float and double bounds" should "follow NaN order and keep groups that may hide NaN" in {
    val low = doubleBytes(1.0)
    val high = doubleBytes(5.0)
    def check(op: TableCompareOp, value: Double): Boolean =
      mayMatch(
        ColumnKind.Float64,
        op,
        Cell.Float64(value),
        min = Some(low),
        max = Some(high),
      )
    check(TableCompareOp.Gt, 5.0) shouldBe true
    check(TableCompareOp.Gt, 1000.0) shouldBe true
    check(TableCompareOp.Ge, 5.0) shouldBe true
    check(TableCompareOp.Ge, 1000.0) shouldBe true
    check(TableCompareOp.Lt, 1.0) shouldBe false
    check(TableCompareOp.Lt, 2.0) shouldBe true
    check(TableCompareOp.Le, 1.0) shouldBe true
    check(TableCompareOp.Le, 0.5) shouldBe false
    check(TableCompareOp.Eq, 1.0) shouldBe true
    check(TableCompareOp.Eq, 5.0) shouldBe true
    check(TableCompareOp.Eq, 6.0) shouldBe false
    check(TableCompareOp.Ne, 5.0) shouldBe true
    check(TableCompareOp.Eq, Double.NaN) shouldBe true
    check(TableCompareOp.Gt, Double.NaN) shouldBe false
    check(TableCompareOp.Ge, Double.NaN) shouldBe true
    check(TableCompareOp.Lt, Double.NaN) shouldBe true
    check(TableCompareOp.Le, Double.NaN) shouldBe true
    check(TableCompareOp.Ne, Double.NaN) shouldBe true
    val nan = doubleBytes(Double.NaN)
    mayMatch(
      ColumnKind.Float64,
      TableCompareOp.Ne,
      Cell.Float64(Double.NaN),
      min = Some(nan),
      max = Some(nan),
    ) shouldBe false
    mayMatch(
      ColumnKind.Float64,
      TableCompareOp.Gt,
      Cell.Float64(1.0),
      min = Some(nan),
      max = Some(nan),
    ) shouldBe true
    mayMatch(
      ColumnKind.Float64,
      TableCompareOp.Eq,
      Cell.Float64(1.0),
      min = Some(nan),
      max = Some(nan),
    ) shouldBe false
    mayMatch(
      ColumnKind.Float64,
      TableCompareOp.Lt,
      Cell.Float64(1.0),
      min = Some(nan),
      max = Some(nan),
    ) shouldBe false
    mayMatch(
      ColumnKind.Float64,
      TableCompareOp.Gt,
      Cell.Float64(Double.NaN),
      min = Some(nan),
      max = Some(nan),
    ) shouldBe false
    mayMatch(
      ColumnKind.Float64,
      TableCompareOp.Eq,
      Cell.Float64(1.0),
      min = Some(doubleBytes(1.0)),
      max = Some(doubleBytes(1.0)),
      allNull = true,
    ) shouldBe false
    val fmin = floatBytes(1.0f)
    val fmax = floatBytes(4.0f)
    mayMatch(
      ColumnKind.Float32,
      TableCompareOp.Eq,
      Cell.Float32(5.0f),
      min = Some(fmin),
      max = Some(fmax),
    ) shouldBe false
    mayMatch(
      ColumnKind.Float32,
      TableCompareOp.Gt,
      Cell.Float32(5.0f),
      min = Some(fmin),
      max = Some(fmax),
    ) shouldBe true
    mayMatch(
      ColumnKind.Float32,
      TableCompareOp.Lt,
      Cell.Float32(0.5f),
      min = Some(fmin),
      max = Some(fmax),
    ) shouldBe false
  }

  "boolean bounds" should "skip values outside the group's false and true range" in {
    val falseOnly = boolBytes(false)
    mayMatch(
      ColumnKind.Bool,
      TableCompareOp.Eq,
      Cell.Bool(false),
      min = Some(falseOnly),
      max = Some(falseOnly),
    ) shouldBe true
    mayMatch(
      ColumnKind.Bool,
      TableCompareOp.Eq,
      Cell.Bool(true),
      min = Some(falseOnly),
      max = Some(falseOnly),
    ) shouldBe false
    mayMatch(
      ColumnKind.Bool,
      TableCompareOp.Gt,
      Cell.Bool(false),
      min = Some(falseOnly),
      max = Some(falseOnly),
    ) shouldBe false
    mayMatch(
      ColumnKind.Bool,
      TableCompareOp.Lt,
      Cell.Bool(true),
      min = Some(falseOnly),
      max = Some(falseOnly),
    ) shouldBe true
    mayMatch(
      ColumnKind.Bool,
      TableCompareOp.Ne,
      Cell.Bool(false),
      min = Some(falseOnly),
      max = Some(falseOnly),
    ) shouldBe false
    val trueOnly = boolBytes(true)
    mayMatch(
      ColumnKind.Bool,
      TableCompareOp.Ge,
      Cell.Bool(true),
      min = Some(trueOnly),
      max = Some(trueOnly),
    ) shouldBe true
    mayMatch(
      ColumnKind.Bool,
      TableCompareOp.Gt,
      Cell.Bool(true),
      min = Some(trueOnly),
      max = Some(trueOnly),
    ) shouldBe false
  }

  "decimal bounds" should "rescale an exact literal scale or keep every group" in {
    def check(op: TableCompareOp, value: Cell): Boolean =
      mayMatch(
        ColumnKind.Decimal(6, 2),
        op,
        value,
        longMin = Some(150L),
        longMax = Some(250L),
      )
    check(TableCompareOp.Eq, Cell.Decimal(3, 1, 15L)) shouldBe true
    check(TableCompareOp.Eq, Cell.Decimal(3, 1, 26L)) shouldBe false
    check(TableCompareOp.Gt, Cell.Decimal(3, 1, 25L)) shouldBe false
    check(TableCompareOp.Ge, Cell.Decimal(3, 1, 25L)) shouldBe true
    check(TableCompareOp.Lt, Cell.Decimal(3, 1, 15L)) shouldBe false
    check(TableCompareOp.Le, Cell.Decimal(3, 1, 15L)) shouldBe true
    check(TableCompareOp.Lt, Cell.Decimal(4, 3, 9999L)) shouldBe true
    check(TableCompareOp.Eq, Cell.Decimal(18, 0, 999999999999999999L)) shouldBe true
    PredicatePrune.mayMatch(
      TablePredicate.Compare("c", TableCompareOp.Eq, Cell.Decimal(3, 1, 26L)),
      Vector(ColumnField("c", ColumnKind.Decimal(6, 2))),
      Vector(ColumnStatistics("c", 10L, Some(0L), Some(150L), Some(250L))),
    ) shouldBe false
  }

  "page bounds" should "agree with row-group bounds for the new kinds" in {
    val binaryPredicate = TablePredicate.Compare(
      "c",
      TableCompareOp.Eq,
      Cell.Binary(BinaryBytes(utf8("b"))),
    )
    pageKeep(
      ParquetFormat.TypeByteArray,
      None,
      Vector((utf8("a"), utf8("b")), (utf8("m"), utf8("z"))),
      binaryPredicate,
    ) shouldBe Some(Vector(true, false))
    pageKeep(
      ParquetFormat.TypeByteArray,
      None,
      Vector((utf8("a"), utf8("b")), (utf8("m"), utf8("z"))),
      binaryPredicate,
      orders = Vector(false),
    ) shouldBe Option.empty[Vector[Boolean]]
    val floatPredicate =
      TablePredicate.Compare("c", TableCompareOp.Lt, Cell.Float64(5.0))
    pageKeep(
      ParquetFormat.TypeDouble,
      None,
      Vector(
        (doubleBytes(1.0), doubleBytes(2.0)),
        (doubleBytes(10.0), doubleBytes(20.0)),
      ),
      floatPredicate,
    ) shouldBe Some(Vector(true, false))
    val nanGroup = TablePredicate.Compare("c", TableCompareOp.Gt, Cell.Float64(20.0))
    pageKeep(
      ParquetFormat.TypeDouble,
      None,
      Vector(
        (doubleBytes(1.0), doubleBytes(2.0)),
        (doubleBytes(10.0), doubleBytes(20.0)),
      ),
      nanGroup,
    ) shouldBe Option.empty[Vector[Boolean]]
    val boolPredicate = TablePredicate.Compare("c", TableCompareOp.Eq, Cell.Bool(true))
    pageKeep(
      ParquetFormat.TypeBoolean,
      None,
      Vector((boolBytes(false), boolBytes(false)), (boolBytes(true), boolBytes(true))),
      boolPredicate,
    ) shouldBe Some(Vector(false, true))
    val decimalPredicate = TablePredicate.Compare(
      "c",
      TableCompareOp.Eq,
      Cell.Decimal(3, 1, 15L),
    )
    pageKeep(
      ParquetFormat.TypeInt64,
      Some(ParquetFormat.ConvertedDecimal),
      Vector((longBytes(100L), longBytes(200L)), (longBytes(300L), longBytes(400L))),
      decimalPredicate,
      precision = Some(6),
      scale = Some(2),
    ) shouldBe Some(Vector(true, false))
  }

  "a DuckDB file" should "skip row groups for text, binary, float, boolean, IN, and IS NOT NULL" in {
    withFile { path =>
      agreeCount(path, "s = 'grp-02'", "s = 'grp-02'", Vector(2)) shouldBe 4096L
      agreeCount(path, "s >= 'grp-03'", "s >= 'grp-03'", Vector(3, 4)) shouldBe 8192L
      agreeCount(
        path,
        "s in ('grp-01', 'grp-03')",
        "s in ('grp-01', 'grp-03')",
        Vector(1, 3),
      ) shouldBe 8192L
      agreeCount(path, "d < 0.5", "d < 0.5", Vector(0)) shouldBe 2048L
      agreeCount(path, "d = 2.25", "d = 2.25", Vector(2)) shouldBe 1L
      agreeCount(path, "d > 100.0", "d > 100.0", Vector(0, 1, 2, 3, 4)) shouldBe 0L
      agreeCount(path, "f < 0.5", "f < 0.5", Vector(0)) shouldBe 2048L
      agreeCount(path, "f = 2.25", "f = 2.25", Vector(2)) shouldBe 1L
      agreeCount(path, "b = true", "b = true", Vector(2, 3, 4)) shouldBe 12288L
      agreeCount(path, "b = false", "b = false", Vector(0, 1)) shouldBe 8192L
      agreeCount(
        path,
        "d in (0.25, 2.25, 4.25)",
        "d in (0.25, 2.25, 4.25)",
        Vector(0, 2, 4),
      ) shouldBe 3L
      agreeCount(path, "dec = 2500.00", "dec = 2500.00", Vector(2)) shouldBe 1L
      agreeCount(path, "opt is not null", "opt is not null", Vector(1, 2, 3, 4)) shouldBe
        16384L
      agreeCount(path, "opt is null", "opt is null", Vector(0)) shouldBe 4096L
      agreeCount(
        path,
        "id in (10, 9000, 20000)",
        "id in (10, 9000, 20000)",
        Vector(0, 2, 4),
      ) shouldBe 3L
    }
  }

  "a binary and float predicate end to end" should "skip groups and check rows directly" in {
    withFile { path =>
      val eq = TablePredicate.Compare(
        "bin",
        TableCompareOp.Eq,
        Cell.Binary(BinaryBytes(utf8("bin-02"))),
      )
      val (rows, groups) = seen(path, schema, eq, Some(Vector("bin")))
      groups shouldBe Vector(2)
      rows.size.toLong shouldBe duckCount(path, "bin = 'bin-02'::BLOB")
      rows.size shouldBe 4096
      rows.headOption shouldBe Some(Vector(Cell.Binary(BinaryBytes(utf8("bin-02")))))
      val range = TablePredicate.Compare(
        "bin",
        TableCompareOp.Ge,
        Cell.Binary(BinaryBytes(utf8("bin-03"))),
      )
      val (rangeRows, rangeGroups) = seen(path, schema, range, Some(Vector("bin")))
      rangeGroups shouldBe Vector(3, 4)
      rangeRows.size.toLong shouldBe duckCount(path, "bin >= 'bin-03'::BLOB")
      rangeRows.size shouldBe 8192
      val inList = TablePredicate.Or(
        eq,
        TablePredicate.Compare(
          "bin",
          TableCompareOp.Eq,
          Cell.Binary(BinaryBytes(utf8("bin-04"))),
        ),
      )
      val (inRows, inGroups) = seen(path, schema, inList, Some(Vector("bin")))
      inGroups shouldBe Vector(2, 4)
      inRows.size shouldBe 8192
      val decimalScale = TablePredicate.Compare(
        "dec",
        TableCompareOp.Eq,
        Cell.Decimal(5, 1, 25000L),
      )
      val (decRows, decGroups) = seen(path, schema, decimalScale, Some(Vector("dec")))
      decGroups shouldBe Vector(2)
      decRows shouldBe Vector(Vector(Cell.Decimal(10, 2, 250000L)))
      val float32 = TablePredicate.Compare(
        "f",
        TableCompareOp.Eq,
        Cell.Float32(2.25f),
      )
      val (fRows, fGroups) = seen(path, schema, float32, Some(Vector("id")))
      fGroups shouldBe Vector(2)
      fRows.size.toLong shouldBe duckCount(path, "f = 2.25")
      fRows.size shouldBe 1
    }
  }

  "a Scarlet-written binary file" should "skip a later data page" in {
    val count = 40000
    val values = Array.tabulate(count) { i =>
      BinaryBytes(utf8("value-" + ("00000" + i.toString).takeRight(5)))
    }
    val dir = Files.createTempDirectory("scarlet-rowgroup-binary-page")
    val path = dir.resolve("data.parquet")
    try
      ParquetWriter.write(
        DatasetPlans.ofColumns(Vector(WideInput.binaries("bin", values)), 1),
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
            .getOrElse(fail("expected a binary chunk"))
          val index = chunk.pageIndex.getOrElse(fail("expected a page index"))
          val locations =
            ParquetMeta.parseOffsetIndex(readRange(file, index.offsetOffset, index.offsetLength))
          locations.map(_.firstRow) shouldBe Vector(0L, 20000L)
          locations.lift(1).map(_.offset).getOrElse(fail("expected a second page"))
        finally file.close()
      val binarySchema = Vector(ColumnField("bin", ColumnKind.Binary))
      val predicate = TablePredicate.Compare(
        "bin",
        TableCompareOp.Eq,
        Cell.Binary(BinaryBytes(utf8("value-00010"))),
      )
      val (rows, groups) = seen(path, binarySchema, predicate)
      groups shouldBe Vector(0)
      rows shouldBe Vector(Vector(Cell.Binary(BinaryBytes(utf8("value-00010")))))
      val corrupt = new RandomAccessFile(path.toFile, "rw")
      try
        corrupt.seek(second)
        corrupt.write(0)
      finally corrupt.close()
      val (keptRows, keptGroups) = seen(path, binarySchema, predicate)
      keptGroups shouldBe Vector(0)
      keptRows shouldBe rows
    finally
      val _ = Files.deleteIfExists(path)
      val _ = Files.deleteIfExists(dir)
  }

  private def agreeCount(
      path: Path,
      where: String,
      sqlPredicate: String,
      groups: Vector[Int],
  ): Long =
    val expected = duckCount(path, where)
    val (actual, seenGroups) =
      sqlCountAndGroups(path, s"select count(*) from t where $sqlPredicate")
    actual shouldBe expected
    seenGroups shouldBe groups
    expected

  private def sqlCountAndGroups(path: Path, sql: String): (Long, Vector[Int]) =
    val seenGroups = new AtomicReference(Set.empty[Int])
    val source = ParquetCountingSource(
      path,
      schema,
      (group, _) => seenGroups.updateAndGet(_ + group),
    )
    Sql.run(sql, Map("t" -> Dataset.fromSource(source))) match
      case QueryResult.Value(Some(value: Number), _) =>
        (value.longValue(), seenGroups.get().toVector.sorted)
      case other => fail(s"expected a count for '$sql', got $other")

  private def duckCount(path: Path, where: String): Long =
    withQuery(
      s"SELECT count(*)::BIGINT FROM read_parquet('${path.toString}') WHERE $where",
    ).headOption
      .flatMap(_.headOption.flatten)
      .flatMap(_.toLongOption)
      .getOrElse(fail(s"no DuckDB count for $where"))

  private def seen(
      path: Path,
      fields: Vector[ColumnField],
      predicate: TablePredicate,
      projection: Option[Vector[String]] = None,
  ): (Vector[Vector[Cell]], Vector[Int]) =
    val seenGroups = new AtomicReference(Vector.empty[Int])
    val batches = ParquetReaderInternal.openBatches(
      path,
      fields,
      projection,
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
    (rows, seenGroups.get().sorted)

  private def rowGroupCount(path: Path): Int =
    val file = new RandomAccessFile(path.toFile, "r")
    try ParquetMeta.readFooter(file).rowGroups.length
    finally file.close()

  private def mayMatch(
      kind: ColumnKind,
      op: TableCompareOp,
      value: Cell,
      min: Option[Array[Byte]] = None,
      max: Option[Array[Byte]] = None,
      longMin: Option[Long] = None,
      longMax: Option[Long] = None,
      allNull: Boolean = false,
  ): Boolean =
    val rows = 10L
    val stats = Vector(
      ColumnStatistics("c", rows, Some(if allNull then rows else 0L), longMin, longMax),
    )
    ParquetPageEval.groupMayMatch(
      TablePredicate.Compare("c", op, value),
      Vector(ColumnField("c", kind)),
      stats,
      Vector(ParquetPageEval.TextBound("c", min, max)),
    )

  private def pageKeep(
      physical: Int,
      converted: Option[Int],
      pages: Vector[(Array[Byte], Array[Byte])],
      predicate: TablePredicate,
      orders: Vector[Boolean] = Vector(true),
      precision: Option[Int] = None,
      scale: Option[Int] = None,
  ): Option[Vector[Boolean]] =
    val leaf = LeafSchema(
      "c",
      physical,
      optional = true,
      typeLength = None,
      converted = converted,
      logical = None,
      decimalPrecision = precision,
      decimalScale = scale,
      timestampUnit = None,
    )
    val locations = pages.indices.map { index =>
      ParquetMeta.PageLocation(index.toLong, 1, (index * 2).toLong)
    }.toVector
    val stats = pages.map { (lo, hi) =>
      ParquetMeta.PageStats(false, lo, hi, Some(0L))
    }
    val indexed = ParquetPageEval.IndexedPages(
      Vector(leaf),
      orders,
      Vector(locations),
      Vector(stats),
      pages.length.toLong * 2L,
    )
    ParquetPageEval.pageKeep(predicate, indexed)

  private def utf8(value: String): Array[Byte] = value.getBytes(StandardCharsets.UTF_8)

  private def doubleBytes(value: Double): Array[Byte] =
    ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putDouble(value).array()

  private def floatBytes(value: Float): Array[Byte] =
    ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putFloat(value).array()

  private def longBytes(value: Long): Array[Byte] =
    ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(value).array()

  private def boolBytes(value: Boolean): Array[Byte] =
    Array(if value then 1.toByte else 0.toByte)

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
      val rows =
        try
          val columns = result.getMetaData.getColumnCount
          def readRow: Vector[Option[String]] =
            Vector.tabulate(columns)(index => Option(result.getString(index + 1)))
          def loop(acc: Vector[Vector[Option[String]]]): Vector[Vector[Option[String]]] =
            if result.next() then loop(acc :+ readRow) else acc
          loop(Vector.empty)
        finally result.close()
      statement.close()
      rows
    finally connection.close()

  private def readRange(file: RandomAccessFile, offset: Long, length: Int): Array[Byte] =
    file.seek(offset)
    val bytes = new Array[Byte](length)
    val read = file.read(bytes)
    if read != length then fail(s"read $read of $length index bytes")
    bytes
