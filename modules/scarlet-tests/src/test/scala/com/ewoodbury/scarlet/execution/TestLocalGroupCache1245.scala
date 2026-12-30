package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*

/** The thread-local sample cache holds its entry through a weak reference (1245). */
final class TestLocalGroupCache1245 extends AnyFlatSpec with Matchers:

  private def keyBatch(values: Array[Int]): ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int64),
      Vector(
        Int32Column.of(values, Validity.allValid(values.length), values.length),
        Int64Column.of(
          values.map(_.toLong),
          Validity.allValid(values.length),
          values.length,
        ),
      ),
      values.length,
    )

  private def batchesOf(values: Array[Int], size: Int): Vector[ColumnBatch] =
    values.grouped(size).map(_.toArray).map(keyBatch).toVector

  /** The raw `ThreadLocal` entry: a weak reference, never the sample itself. */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def stored(): Option[java.lang.ref.WeakReference[?]] =
    val field = LocalGroup.getClass.getDeclaredField("sampleCache")
    field.setAccessible(true)
    val entry = field.get(LocalGroup).getClass.getMethod("get").invoke(field.get(LocalGroup))
    entry match
      case Some(ref: java.lang.ref.WeakReference[?]) => Some(ref)
      case _ => None

  /** Drops the thread-local entry, as if the weak referent had been collected. */
  private def clearCache(): Unit =
    val field = LocalGroup.getClass.getDeclaredField("sampleCache")
    field.setAccessible(true)
    val local = field.get(LocalGroup)
    local.getClass.getMethod("set", classOf[Object]).invoke(local, None)

  "the sample cache" should "hold the sample through a weak reference" in {
    val input = batchesOf(Array.tabulate(10000)(row => row % 3), 1000)
    LocalGroup.shrinks(input, Vector(0), 10000, 4) shouldBe true
    // The entry is a WeakReference, so a finished query's batches are not kept
    // alive by the thread-local; a strong entry would store the sample itself.
    stored().isDefined shouldBe true
  }

  it should "sample afresh and cache weakly again after the entry is dropped" in {
    val input = batchesOf(Array.tabulate(10000)(row => row % 3), 1000)
    LocalGroup.shrinks(input, Vector(0), 10000, 4) shouldBe true
    clearCache()
    stored().isEmpty shouldBe true
    LocalGroup.shrinks(input, Vector(0), 10000, 4) shouldBe true
    LocalGroup.spreads(input, 0, 4) shouldBe false
    stored().isDefined shouldBe true
  }

  it should "answer shrinks and spreads from one sample on the same input" in {
    val input = batchesOf(Array.tabulate(10000)(row => row % 5000), 1000)
    LocalGroup.shrinks(input, Vector(0), 10000, 4) shouldBe false
    LocalGroup.spreads(input, 0, 4) shouldBe true
    stored().isDefined shouldBe true
  }
