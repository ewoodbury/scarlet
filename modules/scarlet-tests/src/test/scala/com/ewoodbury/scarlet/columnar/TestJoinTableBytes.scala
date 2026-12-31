package com.ewoodbury.scarlet.columnar.internal

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.{MemoryScope, Reservation}
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, MemoryLimitExceededException}

/** A hashed join side reserves what it holds, and lets go of what it was copied from. */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
class TestJoinTableBytes extends AnyFlatSpec with Matchers:

  private val fields =
    Vector(ColumnField("k", ColumnKind.Int64), ColumnField("v", ColumnKind.Int64))

  private final class Memory(val limit: Long) extends MemoryScope:
    var used = 0L
    var most = 0L
    def free: Long = limit - used
    def reserve(bytes: Long): Long =
      if bytes > free then throw new MemoryLimitExceededException(limit, used + bytes)
      used += bytes
      most = math.max(most, used)
      used
    def release(bytes: Long): Long =
      used -= bytes
      used

  private def batch(from: Int, rows: Int, step: Long): ColumnBatch =
    val valid = Validity.allValid(rows)
    val columns = Vector(
      Int64Column.of(Array.tabulate(rows)(i => (from + i) * step), valid, rows),
      Int64Column.of(Array.tabulate(rows)(i => (from + i).toLong), valid, rows),
    )
    new ColumnBatch(columns.map(_.logicalType), columns, rows)

  private def probe(right: Seq[ColumnBatch], held: Reservation): JoinProbe =
    JoinProbe.of(right, fields, fields, 0, 0, Vector.empty, Vector(0), Vector(1), held)

  // Keys side by side, keys a little apart, and keys too far apart for either kind of slot.
  Vector(1L, 40L, 1L << 34).foreach { step =>
    s"a join side with keys $step apart" should "reserve its columns and its table" in {
      val parts = Vector.tabulate(4)(part => batch(part * 5000, 5000, step))
      val columns = HeldBytes.of(parts.iterator)
      val memory = new Memory(Long.MaxValue)
      val held = new Reservation(Some(memory))
      val table = probe(parts, held)
      memory.used should be > columns
      memory.used should be < columns + 20000L * 40L
      // One column of the two is held twice for a while, and never both.
      val alone = new Memory(Long.MaxValue)
      val _ = probe(Vector(ColumnBatches.concat(parts)), new Reservation(Some(alone)))
      // The columns of a small batch may share one map of nulls, which takes a bit for each row.
      alone.used shouldBe memory.used +- (20000L / 8L + 64L)
      memory.most should be < alone.most + columns * 6L / 10L
      val out = table.run(batch(19990, 20, step))
      out.length shouldBe 10
      held.close()
      memory.used shouldBe 0L
    }
  }

  "a join side that does not fit" should "be refused before its table is made" in {
    val memory = new Memory(200000L)
    val held = new Reservation(Some(memory))
    val _ = intercept[MemoryLimitExceededException](probe(Vector(batch(0, 20000, 1L)), held))
    held.close()
    memory.used shouldBe 0L
  }
