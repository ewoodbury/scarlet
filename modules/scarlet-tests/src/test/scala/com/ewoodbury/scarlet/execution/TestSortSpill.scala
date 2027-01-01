package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}
import java.util.UUID

import scala.jdk.CollectionConverters.*
import scala.util.Random

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, SortKey, Texts}
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/** A sort that spills gives the rows of the in-memory sort in the same order, ties included. */
class TestSortSpill extends AnyFlatSpec with Matchers:

  private val fan = 3

  private val awkward =
    Array("", "a", "A", "aa", "é", "e\u0301", "中文", "😀", "\uffff", "z", "a\u0000b", "a" * 300)

  /** One column of each kind that can be a key, with nulls and repeats, then the row number. */
  private def batch(random: Random, rows: Int, first: Int): ColumnBatch =
    def optional[A](value: => A): Vector[Option[A]] =
      Vector.fill(rows)(Option.when(random.nextInt(7) != 0)(value))
    def longs(cells: Vector[Option[Long]]) =
      (cells.map(_.getOrElse(0L)).toArray, Validity.packed(cells.map(_.isDefined).toArray))
    val wide = longs(optional(random.nextInt(9) - 4L + (random.nextInt(2).toLong << 40)))
    val cents = longs(optional(random.nextInt(9) - 4L))
    val stamps = longs(optional(random.nextInt(5) * 1000000L - 2000000L))
    val times = longs(optional(random.nextInt(5) * 1000000L))
    val days = optional(random.nextInt(9) - 4)
    val special = Array(0.0, -0.0, Double.NaN, Double.NegativeInfinity, 1.5, -1.5)
    val reals = optional(special(random.nextInt(special.length)))
    val blobs = optional(Array.fill(random.nextInt(3))((random.nextInt(4) - 2).toByte))
    val uuids = optional(new UUID(random.nextInt(3) - 1L, random.nextInt(3) - 1L))
    val columns = Vector[Column](
      Int32Column.fromNullable(optional(random.nextInt(9) - 4)),
      Int64Column.of(wide._1, wide._2, rows),
      DictUtf8Column.fromNullable(optional(awkward(random.nextInt(awkward.length)))),
      Float64Column.of(
        reals.map(_.getOrElse(0.0)).toArray,
        Validity.packed(reals.map(_.isDefined).toArray),
        rows,
      ),
      DecimalColumn.of(12, 2, cents._1, cents._2, rows),
      DateColumn.of(
        days.map(_.getOrElse(0)).toArray,
        Validity.packed(days.map(_.isDefined).toArray),
        rows,
      ),
      TimestampColumn.of(stamps._1, stamps._2, rows),
      TimeColumn.of(times._1, times._2, rows),
      BinaryColumn.of(
        blobs.scanLeft(0)((at, blob) => at + blob.fold(0)(_.length)).toArray,
        blobs.flatten.flatten.toArray,
        Validity.packed(blobs.map(_.isDefined).toArray),
        rows,
      ),
      UuidColumn.of(
        uuids.map(_.fold(0L)(_.getMostSignificantBits)).toArray,
        uuids.map(_.fold(0L)(_.getLeastSignificantBits)).toArray,
        Validity.packed(uuids.map(_.isDefined).toArray),
        rows,
      ),
      // These two cannot be keys.
      Float32Column.of(Array.tabulate(rows)(_.toFloat), Validity.allValid(rows), rows),
      BoolColumn.of(Array.tabulate(rows)(i => (i % 2).toByte), Validity.allValid(rows), rows),
      Int32Column.of(Array.range(first, first + rows), Validity.allValid(rows), rows),
    )
    new ColumnBatch(columns.map(_.logicalType), columns, rows)

  private val keyColumns = 10

  private def input(seed: Long, sizes: Int*): Vector[ColumnBatch] =
    val random = new Random(seed)
    sizes.toVector.zip(sizes.scanLeft(0)(_ + _)).map((rows, first) => batch(random, rows, first))

  /** Every cell as text that tells apart what differs, one row to a line. */
  private def cells(batches: Vector[ColumnBatch]): Vector[String] =
    batches.flatMap { batch =>
      Vector.tabulate(batch.length) { row =>
        batch.columns
          .map { column =>
            if !column.isValid(row) then "null"
            else
              column match
                case c: Int32Column => c.values(row).toString
                case c: Int64Column => c.values(row).toString
                case c: DictUtf8Column => s"'${c.texts(c.codes(row))}'"
                case c: Float64Column => c.values(row).toString
                case c: Float32Column => c.values(row).toString
                case c: DecimalColumn => s"${c.values(row)}/${c.scale}"
                case c: DateColumn => c.values(row).toString
                case c: TimestampColumn => c.values(row).toString
                case c: TimeColumn => c.values(row).toString
                case c: BoolColumn => c.values(row).toString
                case c: BinaryColumn =>
                  c.bytes.slice(c.offsets(row), c.offsets(row + 1)).mkString("[", ",", "]")
                case c: UuidColumn => new UUID(c.msbs(row), c.lssbs(row)).toString
                case c: NestedColumn => fail(s"${c.kind} cannot be sorted on disk")
          }
          .mkString(" ")
      }
    }

  private def inDirectory[A](body: Path => A): A =
    val directory = Files.createTempDirectory("scarlet-sort-spill")
    try
      val result = body(directory)
      SpillStore.listForTest(directory) shouldBe empty
      result
    finally
      SpillStore.listForTest(directory).foreach(Files.deleteIfExists(_))
      val _ = Files.deleteIfExists(directory)

  private def query(
      directory: Path,
      budget: Long,
      maxBytes: Long = 1L << 30,
      maxFiles: Int = 1024,
      options: QueryOptions = QueryOptions.default,
  ): QueryContext =
    QueryContext.of(
      EngineConfig(
        spillEnabled = true,
        spillBudgetBytes = budget,
        spillDirectory = directory.toString,
        spillFanIn = fan,
        spillMaxBytes = maxBytes,
        spillMaxFiles = maxFiles,
        columnarBatchSize = 300,
      ),
      ScarletRuntime.get,
      options,
    )

  private def files(query: QueryContext): Long =
    query.metrics match
      case counting: CountingSink => counting.spillFileCount
      case other => fail(s"not a counting sink: $other")

  private def spilled(
      batches: Vector[ColumnBatch],
      keys: Vector[SortKey],
      context: QueryContext,
      limit: Int = Int.MaxValue,
  ): Vector[ColumnBatch] =
    val sorted = SortSpill.sort(batches, keys, limit, context)(WideOrder.sort(batches, keys))
    context.memory.usedBytes shouldBe 0L
    sorted

  /** Small enough that the input below is cut into more runs than one merge reads. */
  private val tight = 64L * 1024L

  "a spilled sort" should "order every kind of key as the sort in memory does" in inDirectory {
    directory =>
      val batches = input(1L, 700, 0, 1, 2500, 64, 900)
      (0 until keyColumns).foreach { at =>
        Vector(false, true).foreach { descending =>
          withClue(s"key $at descending $descending: ") {
            val keys = Vector(SortKey(at, descending))
            val context = query(directory, tight)
            cells(spilled(batches, keys, context)) shouldBe
              cells(Vector(WideOrder.sort(batches, keys)))
            files(context) should be > fan.toLong
          }
        }
      }
  }

  it should "sort on text at a limit that the string estimate would refuse" in inDirectory {
    directory =>
      // 300 rows, each a different 200-byte text, held as bytes in one encoded dictionary
      // (as a scan makes it). The sort compares dictionary entries, so it makes no strings; the
      // old `keyStrings` estimate charged for making them all and refused at this limit. The
      // budget puts `leastSpill` between the two estimates.
      val texts = Array.tabulate(300)(at => ("text-" + at.toString).padTo(200, 'x'))
      val bytes = texts.flatMap(_.getBytes(java.nio.charset.StandardCharsets.US_ASCII))
      val starts = texts.scanLeft(0)(_ + _.length).toArray
      val dictionary = Texts.trusted(bytes, starts, texts.length, ascii = true)
      val codes = Array.tabulate(300)(at => (at * 37 + 11) % 300)
      val column = DictUtf8Column.of(dictionary, codes, Validity.allValid(300), 300)
      val batches = Vector(new ColumnBatch(Vector(column.logicalType), Vector(column), 300))
      val keys = Vector(SortKey(0, false))
      val context =
        query(directory, 1_600_000L, options = QueryOptions(memoryLimitBytes = Some(70_000L)))
      cells(spilled(batches, keys, context)) shouldBe cells(Vector(WideOrder.sort(batches, keys)))
      files(context) shouldBe 0L
  }

  it should "order by several keys" in inDirectory { directory =>
    val batches = input(2L, 1500, 1500, 1500)
    val random = new Random(3L)
    (0 until 12).foreach { _ =>
      val keys = random
        .shuffle(Vector.range(0, keyColumns))
        .take(2 + random.nextInt(3))
        .map(SortKey(_, random.nextBoolean()))
      withClue(s"$keys: ") {
        cells(spilled(batches, keys, query(directory, tight))) shouldBe
          cells(Vector(WideOrder.sort(batches, keys)))
      }
    }
  }

  it should "order pairs of ints, which memory sorts with a kernel of their own" in inDirectory {
    directory =>
      val random = new Random(4L)
      val batches = Vector.fill(4) {
        val columns = Vector(
          Int32Column.fromNullable(Vector.fill(5000)(Some(random.nextInt(50)))),
          Int32Column.fromNullable(Vector.fill(5000)(Some(random.nextInt()).filter(_ % 5 != 0))),
        )
        new ColumnBatch(columns.map(_.logicalType), columns, 5000)
      }
      val keys = Vector(SortKey(0, false))
      cells(spilled(batches, keys, query(directory, tight))) shouldBe
        cells(Vector(WideOrder.sort(batches, keys)))
  }

  it should "keep input order when all keys are equal or null" in inDirectory { directory =>
    val batches = input(5L, 2000, 2000)
    // The row number stands last, so sorting by an all-null key must leave it ascending.
    val rows = 4000
    val nulls = batches.map { batch =>
      val none = Validity.packed(new Array[Boolean](batch.length))
      val columns = Int32Column.of(new Array[Int](batch.length), none, batch.length) +:
        batch.columns.toVector.drop(1)
      new ColumnBatch(batch.schema, columns, batch.length)
    }
    Vector(false, true).foreach { descending =>
      val sorted = spilled(nulls, Vector(SortKey(0, descending)), query(directory, tight))
      sorted.flatMap(_.columns.lastOption).flatMap {
        case numbers: Int32Column => numbers.values.take(numbers.length).toVector
        case other => fail(s"unexpected $other")
      } shouldBe Vector.range(0, rows)
    }
  }

  it should "give only the first rows when a limit is known" in inDirectory { directory =>
    val batches = input(6L, 2000, 2000)
    val keys = Vector(SortKey(2, true), SortKey(0, false))
    val all = cells(Vector(WideOrder.sort(batches, keys)))
    Vector(1, 299, 300, 301, 3999, 4000, 9000).foreach { limit =>
      cells(spilled(batches, keys, query(directory, tight), limit)) shouldBe all.take(limit)
    }
  }

  it should "work with a budget far below one row" in inDirectory { directory =>
    val batches = input(7L, 1500)
    val keys = Vector(SortKey(1, false))
    cells(spilled(batches, keys, query(directory, 1L))) shouldBe
      cells(Vector(WideOrder.sort(batches, keys)))
  }

  "a sort that fits" should "write nothing" in inDirectory { directory =>
    val batches = input(8L, 500)
    val context = query(directory, 1L << 30)
    val keys = Vector(SortKey(2, false))
    cells(spilled(batches, keys, context)) shouldBe cells(Vector(WideOrder.sort(batches, keys)))
    files(context) shouldBe 0L
  }

  "an empty sort" should "stay in memory" in inDirectory { directory =>
    val context = query(directory, 1L)
    spilled(input(9L, 0, 0), Vector(SortKey(0, false)), context).map(_.length) shouldBe Vector(0)
    files(context) shouldBe 0L
  }

  "one run" should "come back as it was written" in inDirectory { directory =>
    merged(directory, Vector(input(10L, 1000)))
  }

  "many runs" should "stay far below the cap on files" in inDirectory { directory =>
    val batches = input(30L, 9000)
    val keys = Vector(SortKey(1, true))
    val context = query(directory, 1L, maxFiles = 16)
    cells(spilled(batches, keys, context)) shouldBe cells(Vector(WideOrder.sort(batches, keys)))
    files(context) should be > 36L
  }

  "runs of many lengths" should "merge in passes" in inDirectory { directory =>
    merged(directory, Vector(1, 900, 3, 3, 1200, 299, 300, 301, 1, 40).map(n => input(n + 11L, n)))
  }

  private def merged(directory: Path, runs: Vector[Vector[ColumnBatch]]): Unit =
    val keys = Vector(SortKey(2, false), SortKey(3, true))
    val made = new java.util.concurrent.ConcurrentLinkedQueue[ColumnBatch]
    SpillStore.withSpill(directory) { store =>
      val schema = runs.flatten.headOption.fold(Vector.empty[LogicalType])(_.schema.toVector)
      val sort =
        new SortRuns(store, schema, keys, 300, 1L, Int.MaxValue, _ => (), _ => (), () => ())
      sort.sort(runs.iterator, 1, fan) { batch =>
        val _ = made.add(batch)
      }
      // The merge deletes what it has read, before the store closes.
      SpillStore.listForTest(directory) shouldBe empty
    }
    cells(made.asScala.toVector) shouldBe cells(Vector(WideOrder.sort(runs.flatten, keys)))

  "a sort that fails" should "leave no file and no reservation" in inDirectory { directory =>
    val batches = input(12L, 3000, 3000)
    val keys = Vector(SortKey(2, false))
    val full = query(directory, tight, maxBytes = 100000L)
    intercept[IllegalStateException](
      SortSpill.sort(batches, keys, Int.MaxValue, full)(WideOrder.sort(batches, keys)),
    ).getMessage should include("maxBytes")
    full.memory.usedBytes shouldBe 0L
  }

  "a cancelled sort" should "leave no file and no reservation" in inDirectory { directory =>
    val token = new CancellationToken
    val stopped =
      query(directory, tight, options = QueryOptions(cancellation = Some(token)))
    token.cancel()
    val batches = input(13L, 3000, 3000)
    val keys = Vector(SortKey(2, false))
    an[Exception] should be thrownBy
      SortSpill.sort(batches, keys, Int.MaxValue, stopped)(WideOrder.sort(batches, keys))
    stopped.memory.usedBytes shouldBe 0L
  }

  it should "leave no file when it stops halfway through the merge" in inDirectory { directory =>
    val runs = Vector.tabulate(8)(at => input(20L + at, 900))
    val schema = runs.flatten.headOption.fold(Vector.empty[LogicalType])(_.schema.toVector)
    val held = new java.util.concurrent.atomic.AtomicLong
    // Three runs take 9 checks to write, so this one falls into their merge.
    val left = new java.util.concurrent.atomic.AtomicInteger(11)
    def check(): Unit =
      if left.decrementAndGet() < 0 then throw new IllegalStateException("cancelled")
    intercept[IllegalStateException] {
      SpillStore.withSpill(directory) { store =>
        val sort = new SortRuns(
          store,
          schema,
          Vector(SortKey(2, false)),
          300,
          1L,
          Int.MaxValue,
          _ => (),
          held.set,
          () => check(),
        )
        sort.sort(runs.iterator, 1, fan)(_ => fail("the merge was to stop first"))
      }
    }.getMessage shouldBe "cancelled"
    held.get() shouldBe 0L
  }
