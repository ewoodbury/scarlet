package com.ewoodbury.scarlet.execution

import java.nio.file.Files

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.columnar.internal.WideBatch
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideColumns, WideInput}
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** Assignment 1363: optimized row decoding for ResultRows, WideBatch and WideColumns. */
final class TestCollectRowDecode1363 extends AnyFlatSpec with SqlQueryCheck:

  private def account(): MemoryAccount =
    new MemoryAccount(() => 1L << 30, () => false, () => None)

  private def presentOf(rows: Int, mode: Int): Array[Boolean] =
    mode match
      case 0 => Array.fill(rows)(false)
      case 1 => Array.fill(rows)(true)
      case _ =>
        Array.tabulate(rows)(i => i % 5 != 0 && i != 63 && i != 64 && i != 127 && i != 128)

  private def allKinds(rows: Int, mode: Int): WideColumns =
    val present = presentOf(rows, mode)
    WideColumns(
      Vector(
        WideInput.nullableInts("i", Array.tabulate(rows)(identity), present),
        WideInput.nullableLongs("l", Array.tabulate(rows)(_.toLong * 3L), present),
        WideInput.nullableDoubles("d", Array.tabulate(rows)(_.toDouble / 2.0), present),
        WideInput.nullableFloats("f", Array.tabulate(rows)(_.toFloat), present),
        WideInput.nullableBools("b", Array.tabulate(rows)(_ % 2 == 0), present),
        WideInput.nullableStrings("s", Array.tabulate(rows)(i => s"v${i % 7}"), present),
        WideInput.nullableDecimals(
          "dec",
          10,
          2,
          Array.tabulate(rows)(i => i.toLong * 100L),
          present,
        ),
        WideInput.nullableDates("day", Array.tabulate(rows)(i => i % 900), present),
        WideInput.nullableTimestamps(
          "ts",
          Array.tabulate(rows)(i => i.toLong * 1000L),
          present,
        ),
        WideInput
          .nullableTimes("tm", Array.tabulate(rows)(i => (i % 86000).toLong * 1000L), present),
        WideInput.nullableBinaries(
          "bin",
          Array.tabulate(rows)(i => BinaryBytes.ofStored(Array((i & 255).toByte))),
          present,
        ),
        WideInput.nullableUuids(
          "u",
          Array.tabulate(rows)(_.toLong),
          Array.tabulate(rows)(i => -i.toLong),
          present,
        ),
      ),
    )

  private def check(wide: WideColumns): Unit =
    val mem = account()
    val fields = wide.fields
    val batch = WideBatch.encode(wide)
    val expected = wide.rows
    WideBatch.decode(batch, fields) shouldBe expected
    ResultRows.scoped(mem)(_.of(fields, batch)) shouldBe expected
    ResultRows.scoped(mem)(_.of(wide)) shouldBe expected
    mem.usedBytes shouldBe 0L

  "row decoding" should "cover every column kind, all-null, dense and boundary nulls" in {
    Vector(0, 1, 63, 64, 65).foreach { rows =>
      Vector(0, 1, 2).foreach { mode =>
        check(allKinds(rows, mode))
      }
    }
    check(allKinds(8192, 1))
    check(allKinds(8193, 2))
  }

  it should "keep nulls at word boundaries for every nullable kind" in {
    val rows = 130
    val present = Array.tabulate(rows)(i =>
      i != 0 && i != 31 && i != 32 && i != 63 && i != 64 && i != 127 && i != 128,
    )
    val wide = WideColumns(
      Vector(
        WideInput.nullableInts("i", Array.tabulate(rows)(identity), present),
        WideInput.nullableStrings("s", Array.tabulate(rows)(i => s"s$i"), present),
        WideInput.nullableBools("b", Array.tabulate(rows)(_ % 2 == 0), present),
      ),
    )
    check(wide)
  }

  it should "allow repeated output names and shared text dictionaries" in {
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3)),
        WideInput.strings("s", Array("alpha", "beta", "alpha")),
      ),
      1,
    )
    val result = Sql.run(
      "select s as a, s as a, id as a from t order by id",
      Map("t" -> table),
    )
    val collected = result match
      case QueryResult.Rows(found) => found.collect().map(_.cells).toVector
      case _ => fail("expected rows")
    collected shouldBe Vector(
      Vector(Cell.Utf8("alpha"), Cell.Utf8("alpha"), Cell.Int32(1)),
      Vector(Cell.Utf8("beta"), Cell.Utf8("beta"), Cell.Int32(2)),
      Vector(Cell.Utf8("alpha"), Cell.Utf8("alpha"), Cell.Int32(3)),
    )
  }

  it should "decode LEFT, RIGHT and FULL outer joins" in {
    val left = DatasetPlans.ofIntPairs(Array(1, 2, 3), Array(10, 20, 30), 1)
    val right = DatasetPlans.ofIntPairs(Array(2, 3, 4), Array(200, 300, 400), 1)
    left
      .leftOuterJoin(right)
      .collect()
      .toList
      .map { case (k, (v, w)) => (k, v, w) }
      .sortBy(_._1) shouldBe List(
      (1, 10, None),
      (2, 20, Some(200)),
      (3, 30, Some(300)),
    )
    left
      .rightOuterJoin(right)
      .collect()
      .toList
      .map { case (k, (v, w)) => (k, v, w) }
      .sortBy(_._1) shouldBe List(
      (2, Some(20), 200),
      (3, Some(30), 300),
      (4, None, 400),
    )
    left
      .fullOuterJoin(right)
      .collect()
      .toList
      .map { case (k, (v, w)) => (k, v, w) }
      .sortBy(_._1) shouldBe List(
      (1, Some(10), None),
      (2, Some(20), Some(200)),
      (3, Some(30), Some(300)),
      (4, None, Some(400)),
    )
  }

  it should "decode streamed Parquet scans" in {
    val path = Files.createTempFile("scarlet-decode", ".parquet")
    try
      val columns = Vector(
        WideInput.ints("k", Array(1, 2, 1, 2)),
        WideInput.strings("s", Array("a", "b", "c", "d")),
      )
      ParquetWriter.write(DatasetPlans.ofColumns(columns, 1), path, rowGroupRows = 2)
      val fields = Vector(ColumnField("k", ColumnKind.Int32), ColumnField("s", ColumnKind.Utf8))
      val source = Dataset.fromSource(ParquetReader.source(path, fields))
      val result = Sql.run("select k, s from t order by k, s", Map("t" -> source))
      result match
        case QueryResult.Rows(found) =>
          found.collect().map(_.cells).toVector shouldBe Vector(
            Vector(Cell.Int32(1), Cell.Utf8("a")),
            Vector(Cell.Int32(1), Cell.Utf8("c")),
            Vector(Cell.Int32(2), Cell.Utf8("b")),
            Vector(Cell.Int32(2), Cell.Utf8("d")),
          )
        case _ => fail("expected rows")
    finally
      val _ = Files.deleteIfExists(path)
  }

  it should "fail before decoding when the memory limit is too small and release reservations" in {
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array.tabulate(8192)(identity)),
        WideInput.strings("s", Array.tabulate(8192)(i => s"string-${i % 17}")),
        WideInput
          .nullableLongs("l", Array.tabulate(8192)(_.toLong), Array.tabulate(8192)(_ % 3 != 0)),
      ),
      1,
    )
    val result = Sql.run("select id, s, l from t", Map("t" -> table))
    val found = result match
      case QueryResult.Rows(rows) => rows
      case _ => fail("expected rows")
    val saved = EngineConfig.get
    try
      EngineConfig.set(saved.copy(columnarBatchSize = 8192))
      an[MemoryLimitExceededException] should be thrownBy {
        val _ = found.collect(QueryOptions(memoryLimitBytes = Some(64L << 10)))
      }
      MemoryPool.shared.usedBytes shouldBe 0L
    finally EngineConfig.set(saved)
  }
