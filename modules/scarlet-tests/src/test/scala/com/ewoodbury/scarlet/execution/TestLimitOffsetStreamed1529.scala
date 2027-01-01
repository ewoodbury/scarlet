package com.ewoodbury.scarlet.execution

import java.nio.file.Files

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{WideColumns, WideInput}
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}

final class TestLimitOffsetStreamed1529 extends AnyFlatSpec with SpillCheck:

  private val rows = 120000
  private lazy val dir = Files.createTempDirectory("scarlet-streamed-1529")

  private def columns = Vector(
    WideInput.ints("id", Array.tabulate(rows)(identity)),
    WideInput.nullableInts(
      "k",
      Array.tabulate(rows)(i => (i * 7919L % 997L).toInt),
      Array.tabulate(rows)(_ % 13 != 0),
    ),
    WideInput.nullableStrings(
      "w",
      Array.tabulate(rows)(i => s"wört ${i * 31L % 90001L}"),
      Array.tabulate(rows)(_ % 19 != 0),
    ),
    WideInput.doubles("x", Array.tabulate(rows)(i => (i % 2003) * 0.25)),
  )

  private lazy val file =
    val path = dir.resolve("t.parquet")
    ParquetWriter.write(DatasetPlans.ofColumns(columns, 1), path, rowGroupRows = 9000)
    path

  private def table: Map[String, Dataset[Row]] =
    Map("t" -> Dataset.fromSource(ParquetReader.source(file, WideColumns(columns).fields)))

  override def afterAll(): Unit =
    Files.deleteIfExists(file)
    Files.deleteIfExists(dir)
    super.afterAll()

  private def same(sql: String): Unit = withClue(s"$sql: ") {
    val wanted = inMemory(sql, table)
    val (small, files) = spilled(sql, table, Tiny)
    if wanted.nonEmpty then files should be > 1L
    small shouldBe wanted
    spilled(sql, table, Usual * 64L) shouldBe ((wanted, 0L))
  }

  "identity select with limit and offset" should "spill and agree" in {
    same("select id, k, w, x from t order by w, id limit 10 offset 70000")
    same("select id, k, w, x from t order by w desc, id limit 10 offset 70000")
    same("select id, k, w, x from t order by k, id limit 10 offset 70000")
    same("select id, k, w, x from t order by k nulls first, id limit 10 offset 70000")
    same("select id, k, w, x from t order by x, id limit 10 offset 70000")
    same("select id, k, w, x from t order by id limit 10 offset 70000")
    same("select id, k, w, x from t order by id desc limit 10 offset 70000")
    same("select id, k, w, x from t order by id limit 0 offset 70000")
    same("select id, k, w, x from t order by id limit 10 offset 130000")
  }

  "subset select with limit and offset" should "spill and agree" in {
    same("select id, w from t order by w, id limit 10 offset 70000")
    same("select id, k from t order by k desc, id limit 10 offset 70000")
  }

  "small offsets on a streamed file" should "spill and agree" in {
    same("select id, k, w, x from t order by w, id limit 10 offset 5")
    same("select id, k, w, x from t order by w, id limit 10 offset 1")
    same("select id, k, w, x from t order by id limit 10 offset 5")
    same("select id, k, w, x from t order by k, id limit 10 offset 5")
    same("select id, k, w, x from t order by x, id limit 10 offset 5")
    same("select id, k, w, x from t order by w, id limit 1 offset 1")
    same("select id, k, w, x from t order by w, id limit 10 offset 0")
  }

end TestLimitOffsetStreamed1529
