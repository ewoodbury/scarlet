package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.MemoryScope
import com.ewoodbury.scarlet.execution.MemoryAccount

/**
 * Assignment 1587: the int/long group table and the `HashAggregate` table charge the memory
 * account for their real size as they grow, in place of the flat estimate the caller used to hold.
 * A limit between the old estimate and the real table refuses; a generous limit still answers.
 */
final class TestCountGroupTables1587 extends AnyFlatSpec with Matchers:

  private def account(limit: Long): MemoryAccount =
    new MemoryAccount(() => 1L << 30, () => false, () => Some(limit))

  private def distinctBatch(rows: Int): ColumnBatch =
    val keys = Array.tabulate(rows)(i => i * 7919)
    val values = Array.fill(rows)(1L)
    new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int64),
      Vector(
        Int32Column.of(keys, Validity.allValid(keys.length), keys.length),
        Int64Column.of(values, Validity.allValid(values.length), values.length),
      ),
      keys.length,
    )

  private val fields =
    Vector(ColumnField("k", ColumnKind.Int32), ColumnField("v", ColumnKind.Int64))

  "a group table with one group per row" should "refuse at a limit the flat estimate allowed" in {
    val rows = 20000
    val batch = distinctBatch(rows)
    // The old flat estimate was rows * ((2 + 1) * 8 + 1) = 500,000 bytes. Twenty thousand
    // distinct keys size a 32,768-slot table at about 42 bytes per slot, roughly 1.4 MB.
    an[MemoryLimitExceededException] should be thrownBy
      MemoryScope.using(Some(account(600000L))) {
        WideGroup.aggregate(Seq(batch), fields, 0, 1)
      }
  }

  it should "answer under a generous limit" in {
    val batch = distinctBatch(20000)
    val (_, grouped) = MemoryScope.using(Some(account(1L << 30))) {
      WideGroup.aggregate(Seq(batch), fields, 0, 1)
    }
    grouped.length shouldBe 20000
  }

  it should "refuse a HashAggregate table at any tiny limit" in {
    val batch = distinctBatch(20000)
    an[MemoryLimitExceededException] should be thrownBy
      MemoryScope.using(Some(account(1L))) {
        HashAggregate.sumInt64(batch, 0, 1)
      }
  }

  it should "answer a HashAggregate under a generous limit" in {
    val batch = distinctBatch(20000)
    val grouped = MemoryScope.using(Some(account(1L << 30))) {
      HashAggregate.sumInt64(batch, 0, 1)
    }
    grouped.length shouldBe 20000
  }
