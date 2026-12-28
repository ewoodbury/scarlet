package com.ewoodbury.scarlet.columnar
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.execution.BatchColumns.int32

class TestParallelDirectScatter_776 extends AnyFlatSpec with Matchers:

  /** Renders every row of a part, column by column, including validity and absence bits. */
  private def render(part: ColumnBatch): Vector[String] =
    (0 until part.length).map { row =>
      part.columns
        .map {
          case c: Int32Column =>
            s"i32(${if c.isValid(row) then c.values(row).toString else "null"},abs=${c.absence.exists(_.isValid(row))})"
          case c: Int64Column =>
            s"i64(${if c.isValid(row) then c.values(row).toString else "null"},abs=${c.absence.exists(_.isValid(row))})"
          case c: Float64Column =>
            s"f64(${if c.isValid(row) then c.values(row).toString else "null"})"
          case c: Float32Column =>
            s"f32(${if c.isValid(row) then c.values(row).toString else "null"})"
          case c: BoolColumn =>
            s"bool(${if c.isValid(row) then (c.values(row) != 0).toString else "null"})"
          case c: DateColumn =>
            s"date(${if c.isValid(row) then c.values(row).toString else "null"})"
          case c: TimestampColumn =>
            s"ts(${if c.isValid(row) then c.values(row).toString else "null"})"
          case c: TimeColumn =>
            s"time(${if c.isValid(row) then c.values(row).toString else "null"})"
          case c: DecimalColumn =>
            s"dec(${if c.isValid(row) then c.values(row).toString else "null"})"
          case c: DictUtf8Column =>
            if c.isValid(row) then s"utf8(${c.dictionary(c.codes(row))})" else "utf8(null)"
          case c: BinaryColumn =>
            s"bin(${if c.isValid(row) then c.bytes.slice(c.offsets(row), c.offsets(row + 1)).toSeq.mkString(",") else "null"})"
          case c: UuidColumn =>
            s"uuid(${if c.isValid(row) then s"${c.msbs(row)}:${c.lssbs(row)}" else "null"})"
        }
        .mkString("|")
    }.toVector

  /** Parallel and serial fills must produce identical parts, row for row, in input order. */
  private def sameAtBothParallelisms(
      batches: Vector[ColumnBatch],
      numPartitions: Int,
      carryNullKeys: Boolean = false,
  ): Unit =
    val serial = HashExchange.partitionAll(batches, 0, numPartitions, parallelism = 1, carryNullKeys)
    val parallel = HashExchange.partitionAll(batches, 0, numPartitions, parallelism = 4, carryNullKeys)
    parallel.map(_.length) shouldBe serial.map(_.length)
    parallel.map(render) shouldBe serial.map(render)

  private def intBatch(keys: Seq[Option[Int]], payload: Seq[Option[Int]]): ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32),
      Vector(Int32Column.fromNullable(keys), Int32Column.fromNullable(payload)),
      keys.length,
    )

  private def emptyIntBatch: ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32),
      Vector(
        Int32Column.of(Array.empty[Int], Validity.allValid(0), 0),
        Int32Column.of(Array.empty[Int], Validity.allValid(0), 0),
      ),
      0,
    )

  "parallel direct scatter" should "match the serial fill for int keys with nulls and an empty batch" in {
    val batches = Vector(
      intBatch(Seq(Some(2), None, Some(1)), Seq(Some(20), Some(99), Some(10))),
      emptyIntBatch,
      intBatch(Seq(Some(2), Some(1), None), Seq(None, Some(11), Some(12))),
      emptyIntBatch,
    )
    sameAtBothParallelisms(batches, numPartitions = 3)
    // Null keys dropped by default; 4 of the 6 input rows survive.
    HashExchange.partitionAll(batches, 0, 3, parallelism = 4).map(_.length).sum shouldBe 4
  }

  it should "carry null keys to partition 0 identically at both parallelisms" in {
    val batches = Vector(
      intBatch(Seq(None, Some(1), Some(3)), Seq(Some(1), Some(2), Some(3))),
      intBatch(Seq(Some(2), None), Seq(Some(4), Some(5))),
    )
    sameAtBothParallelisms(batches, numPartitions = 4, carryNullKeys = true)
    val zero = HashExchange
      .partitionAll(batches, 0, 4, parallelism = 4, carryNullKeys = true)
      .headOption
      .getOrElse(fail("missing partition 0"))
    (0 until zero.length).map(row => (int32(zero, 0).isValid(row), int32(zero, 1).values(row))) shouldBe Seq(
      (false, 1),
      (false, 5),
    )
  }

  it should "match the serial fill with more partitions than rows and skewed keys" in {
    val batches = Vector(
      intBatch(Seq(Some(7), Some(7), Some(7)), Seq(Some(1), Some(2), Some(3))),
      intBatch(Seq(Some(7), Some(0)), Seq(Some(4), Some(5))),
    )
    sameAtBothParallelisms(batches, numPartitions = 8)
    val parts = HashExchange.partitionAll(batches, 0, 8, parallelism = 4)
    parts.length shouldBe 8
    parts.map(_.length).sum shouldBe 5
  }

  it should "preserve absence bits on int32 and int64 passengers" in {
    def int32WithAbsence(values: Array[Int], valid: Array[Boolean], absent: Array[Boolean]): Int32Column =
      def wordsOf(flags: Array[Boolean]): Array[Long] =
        val bits = Array(0L)
        flags.zipWithIndex.foreach { case (set, row) => if (set) Validity.setBit(bits, row) }
        bits
      Int32Column.withAbsence(
        values,
        Validity.fromWords(wordsOf(valid), valid.length),
        Validity.fromWords(wordsOf(absent), absent.length),
        valid.length,
      )
    val batches = Vector(
      new ColumnBatch(
        Vector(LogicalType.Int32, LogicalType.Int32),
        Vector(
          Int32Column.fromNullable(Seq(Some(1), Some(2), Some(3))),
          int32WithAbsence(Array(10, 20, 30), Array(true, false, true), Array(true, false, true)),
        ),
        3,
      ),
      new ColumnBatch(
        Vector(LogicalType.Int32, LogicalType.Int32),
        Vector(
          Int32Column.fromNullable(Seq(Some(1), Some(2))),
          int32WithAbsence(Array(40, 50), Array(true, true), Array(false, true)),
        ),
        2,
      ),
    )
    sameAtBothParallelisms(batches, numPartitions = 3)

    def int64Batch(keys: Seq[Long], payload: Seq[Long]): ColumnBatch =
      new ColumnBatch(
        Vector(LogicalType.Int32, LogicalType.Int64),
        Vector(
          Int32Column.of(keys.toArray.map(_.toInt), Validity.allValid(keys.length), keys.length),
          Int64Column.of(payload.toArray, Validity.allValid(payload.length), payload.length),
        ),
        keys.length,
      )
    sameAtBothParallelisms(
      Vector(int64Batch(Seq(1L, 2L), Seq(100L, 200L)), int64Batch(Seq(3L), Seq(300L))),
      numPartitions = 3,
    )
  }

  it should "match the serial fill for float, bool, date, timestamp, time, and decimal columns" in {
    def batch(
        keys: Array[Int],
        f64: Array[Double],
        f32: Array[Float],
        bool: Array[Byte],
        date: Array[Int],
        ts: Array[Long],
        time: Array[Long],
        dec: Array[Long],
    ): ColumnBatch =
      val n = keys.length
      new ColumnBatch(
        Vector(
          LogicalType.Int32,
          LogicalType.Float64,
          LogicalType.Float32,
          LogicalType.Bool,
          LogicalType.Date,
          LogicalType.Timestamp,
          LogicalType.Time,
          LogicalType.Decimal(10, 2),
        ),
        Vector(
          Int32Column.of(keys, Validity.allValid(n), n),
          Float64Column.of(f64, Validity.allValid(n), n),
          Float32Column.of(f32, Validity.allValid(n), n),
          BoolColumn.of(bool, Validity.allValid(n), n),
          DateColumn.of(date, Validity.allValid(n), n),
          TimestampColumn.of(ts, Validity.allValid(n), n),
          TimeColumn.of(time, Validity.allValid(n), n),
          DecimalColumn.trusted(10, 2, dec, Validity.allValid(n), n),
        ),
        n,
      )
    val batches = Vector(
      batch(
        Array(1, 2, 3, 4),
        Array(1.5, Double.NaN, -0.0, 4.25),
        Array(1.5f, 2.5f, Float.NaN, -0.0f),
        Array(1, 0, 1, 0),
        Array(19000, 19001, 19002, 19003),
        Array(1000L, 2000L, 3000L, 4000L),
        Array(3600L, 7200L, 10800L, 14400L),
        Array(150L, 250L, 350L, 450L),
      ),
      batch(
        Array(2, 5, 1),
        Array(5.5, 6.5, 7.5),
        Array(5.5f, 6.5f, 7.5f),
        Array(0, 1, 1),
        Array(19004, 19005, 19006),
        Array(5000L, 6000L, 7000L),
        Array(18000L, 21600L, 25200L),
        Array(550L, 650L, 750L),
      ),
    )
    sameAtBothParallelisms(batches, numPartitions = 4)
  }

  it should "match the serial fill for dictionary utf8 payloads with differing dictionaries" in {
    def batch(keys: Seq[Option[Int]], payload: Seq[Option[String]]): ColumnBatch =
      new ColumnBatch(
        Vector(LogicalType.Int32, LogicalType.Utf8Dict),
        Vector(Int32Column.fromNullable(keys), DictUtf8Column.fromNullable(payload)),
        keys.length,
      )
    val batches = Vector(
      batch(Seq(Some(1), Some(2), None), Seq(Some("red"), Some("blue"), Some("red"))),
      batch(Seq(Some(2), Some(3)), Seq(Some("green"), Some("red"))),
      batch(Seq(Some(1)), Seq(None)),
    )
    sameAtBothParallelisms(batches, numPartitions = 3)
  }

  it should "match the serial fill for binary and uuid passengers" in {
    def binaryBatch(keys: Array[Int], offsets: Array[Int], bytes: Array[Byte]): ColumnBatch =
      new ColumnBatch(
        Vector(LogicalType.Int32, LogicalType.Binary),
        Vector(
          Int32Column.of(keys, Validity.allValid(keys.length), keys.length),
          BinaryColumn.of(offsets, bytes, Validity.allValid(keys.length), keys.length),
        ),
        keys.length,
      )
    sameAtBothParallelisms(
      Vector(
        binaryBatch(Array(1, 2), Array(0, 2, 2), Array[Byte](1, 2)),
        binaryBatch(Array(3), Array(0, 3), Array[Byte](3, 4, 5)),
      ),
      numPartitions = 3,
    )
    def uuidBatch(keys: Array[Int], msbs: Array[Long], lssbs: Array[Long]): ColumnBatch =
      new ColumnBatch(
        Vector(LogicalType.Int32, LogicalType.Uuid),
        Vector(
          Int32Column.of(keys, Validity.allValid(keys.length), keys.length),
          UuidColumn.of(msbs, lssbs, Validity.allValid(keys.length), keys.length),
        ),
        keys.length,
      )
    sameAtBothParallelisms(
      Vector(
        uuidBatch(Array(1, 2), Array(10L, 20L), Array(100L, 200L)),
        uuidBatch(Array(3), Array(30L), Array(300L)),
      ),
      numPartitions = 3,
    )
  }

  it should "match the serial fill for the selected variants" in {
    val first = intBatch(
      Seq(Some(1), Some(2), Some(3), Some(4), Some(5)),
      Seq(Some(10), Some(20), Some(30), Some(40), Some(50)),
    )
    val second = intBatch(Seq(Some(2), Some(6)), Seq(Some(60), Some(70)))
    val selected = Vector(
      Selected(first, Array(0, 2, 4), 3),
      Selected(second, Array(0, 1), 2),
    )
    val serial = HashExchange.partitionAllSelected(selected, 0, 3, parallelism = 1)
    val parallel = HashExchange.partitionAllSelected(selected, 0, 3, parallelism = 4)
    parallel.map(_.length) shouldBe serial.map(_.length)
    parallel.map(render) shouldBe serial.map(render)

    val utf8First = new ColumnBatch(
      Vector(LogicalType.Utf8Dict, LogicalType.Int32),
      Vector(
        DictUtf8Column.fromNullable(Seq(Some("a"), Some("b"), Some("c"), Some("d"))),
        Int32Column.fromNullable(Seq(Some(1), Some(2), Some(3), Some(4))),
      ),
      4,
    )
    val utf8Selected = Vector(Selected(utf8First, Array(0, 1, 3), 3))
    val utf8Serial = HashExchange.partitionAllSelectedUtf8(utf8Selected, 0, 3, parallelism = 1)
    val utf8Parallel = HashExchange.partitionAllSelectedUtf8(utf8Selected, 0, 3, parallelism = 4)
    utf8Parallel.map(_.length) shouldBe utf8Serial.map(_.length)
    utf8Parallel.map(render) shouldBe utf8Serial.map(render)
  }

  it should "match the serial fill for multi-key partitionAllKeys" in {
    val batch = new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32, LogicalType.Int32),
      Vector(
        Int32Column.of(Array(1, 2, 3, 4), Validity.allValid(4), 4),
        Int32Column.of(Array(10, 20, 30, 40), Validity.allValid(4), 4),
        Int32Column.of(Array(100, 200, 300, 400), Validity.allValid(4), 4),
      ),
      4,
    )
    val serial = HashExchange.partitionAllKeys(Vector(batch), Vector(0, 1), 3, parallelism = 1, carryNullKeys = false)
    val parallel = HashExchange.partitionAllKeys(Vector(batch), Vector(0, 1), 3, parallelism = 4, carryNullKeys = false)
    parallel.map(_.length) shouldBe serial.map(_.length)
    parallel.map(render) shouldBe serial.map(render)
  }
