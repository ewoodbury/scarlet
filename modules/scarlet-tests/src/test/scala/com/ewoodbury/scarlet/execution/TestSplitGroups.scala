package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}
import java.sql.DriverManager
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.{ConcurrentHashMap, CountDownLatch, TimeUnit}

import scala.collection.mutable.ArrayBuffer

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.{BeforeAndAfterAll, BeforeAndAfterEach}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.parquet.ParquetReader
import com.ewoodbury.scarlet.parquet.internal.{ChunkGather, SplitGroup}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Several workers read one row group. The rows, their order and the batches they come in must not
 * depend on how many do.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.MutableDataStructures",
  ),
)
class TestSplitGroups
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterAll
    with BeforeAndAfterEach:

  private val rows = 100000
  private val original = EngineConfig.get
  private var dir: Path = null

  private val fields = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("word", ColumnKind.Utf8),
    ColumnField("line", ColumnKind.Utf8),
    ColumnField("gap", ColumnKind.Int64),
    ColumnField("note", ColumnKind.Utf8),
    ColumnField("part", ColumnKind.Float64),
    ColumnField("flag", ColumnKind.Bool),
  )

  private val select =
    s"""select i::integer as id, 'w' || (i % 37) as word,
       |  'line ' || (i * 7919) || case when i % 5003 = 0 then ' needle ' else ' hay ' end || md5(i::varchar) as line,
       |  case when i % 7 = 0 then null else (i * 1000003)::bigint end as gap,
       |  case when i % 3 = 0 then null else md5((i * 3)::varchar) end as note,
       |  sqrt(i::double) as part, i % 2 = 0 as flag
       |from range($rows) t(i) order by i""".stripMargin.replace('\n', ' ')

  // DuckDB writes a whole column of a row group as one page.
  private val files = Vector(
    "one group" -> "COMPRESSION SNAPPY, ROW_GROUP_SIZE 200000",
    "three groups" -> "COMPRESSION SNAPPY, ROW_GROUP_SIZE 40960",
    "uncompressed" -> "COMPRESSION UNCOMPRESSED, ROW_GROUP_SIZE 200000",
    "zstd" -> "COMPRESSION ZSTD, ROW_GROUP_SIZE 200000",
  )

  override def beforeAll(): Unit =
    super.beforeAll()
    dir = Files.createTempDirectory("split-groups")
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      files.foreach { (name, options) =>
        val path = dir.resolve(s"$name.parquet")
        connection
          .createStatement()
          .execute(s"COPY ($select) TO '$path' (FORMAT PARQUET, $options)")
      }
      // Pages of 20000 rows, which do not end where a piece does.
      val whole = Dataset.fromSource(ParquetReader.source(dir.resolve("one group.parquet"), fields))
      com.ewoodbury.scarlet.parquet.ParquetWriter.write(
        whole,
        dir.resolve("many pages.parquet"),
        rowGroupRows = 70000,
        compression = com.ewoodbury.scarlet.parquet.ParquetCompression.Snappy,
      )
    finally connection.close()

  override def afterAll(): Unit =
    val held = Files.list(dir)
    try held.forEach(path => Files.delete(path))
    finally held.close()
    Files.delete(dir)
    super.afterAll()

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    SplitGroup.finest = true
    ChunkGather.scribble = true

  override def afterEach(): Unit =
    SplitGroup.finest = false
    ChunkGather.scribble = false
    EngineConfig.set(original)
    super.afterEach()

  private def names = files.map(_._1) :+ "many pages"

  private def source(name: String): ChunkedTableSource =
    ParquetReader.source(dir.resolve(s"$name.parquet"), fields) match
      case chunked: ChunkedTableSource => chunked
      case other => fail(s"not a chunked source: $other")

  private type Batch = (ChunkSpan, Vector[Vector[Cell]])

  private def cells(inputs: Vector[WideInput], count: Int): Vector[Vector[Cell]] =
    val columns = inputs.map(_.toColumn)
    Vector.tabulate(count)(row => columns.map(cell(_, row)))

  /** A scan gives text as codes, without the strings. */
  private def cell(column: WideColumn, row: Int): Cell = column match
    case text: WideUtf8 if text.isPresent(row) =>
      Cell.Utf8(text.coded.fold(text.values(row))(view => view.texts(view.codes(row))))
    case other => other.cell(row)

  private def fold(
      name: String,
      columns: Vector[String],
      predicate: Option[TablePredicate],
      workers: Int,
  ): Vector[Batch] =
    source(name)
      .foldChunks[ArrayBuffer[Batch]](
        Some(columns),
        predicate,
        None,
        None,
        Vector.empty,
        workers,
        () => ArrayBuffer.empty,
        (held, inputs, span) =>
          held += ((span, cells(inputs, span.rows)))
          true,
      )
      .flatten
      .sortBy((span, _) => (span.group, span.first))

  private val all = fields.map(_.name)

  private def expected(row: Int): String =
    s"$row w${row % 37} ${row % 7 == 0} ${row % 3 == 0} ${math.sqrt(row.toDouble)} ${row % 2 == 0}"

  private def shape(cells: Vector[Cell]): String = cells match
    case Vector(
          Cell.Int32(id),
          Cell.Utf8(word),
          _,
          gap,
          note,
          Cell.Float64(part),
          Cell.Bool(flag),
        ) =>
      s"$id $word ${gap == Cell.Null} ${note == Cell.Null} $part $flag"
    case other => fail(s"unexpected $other")

  "a split row group" should "give every row once, in order" in {
    names.foreach { name =>
      withClue(name) {
        val found = fold(name, all, None, 8).flatMap(_._2)
        found.map(shape) shouldBe Vector.tabulate(rows)(expected)
      }
    }
  }

  it should "give the same batches to any number of workers" in {
    val like = TablePredicate.Compare("line", TableCompareOp.Like, Cell.Utf8("%needle%"))
    val word = TablePredicate.Compare("word", TableCompareOp.Eq, Cell.Utf8("w8"))
    val late = TablePredicate.Compare("id", TableCompareOp.Ge, Cell.Int32(81920))
    val both = TablePredicate.And(word, like)
    for
      name <- names
      predicate <- Vector(None, Some(like), Some(word), Some(late), Some(both))
    do
      withClue(s"$name $predicate") {
        val one = fold(name, all, predicate, 1)
        one.exists(_._1.piece > 0) shouldBe true
        fold(name, all, predicate, 3) shouldBe one
        fold(name, all, predicate, 8) shouldBe one
      }
    fold("one group", Vector("id"), Some(like), 8).flatMap(_._2) shouldBe
      Vector.tabulate(rows)(identity).filter(_ % 5003 == 0).map(id => Vector(Cell.Int32(id)))
  }

  it should "be read by several workers at once" in {
    val met = new CountDownLatch(4)
    val seen = ConcurrentHashMap.newKeySet[String]()
    val _ = source("one group").foldChunks[Unit](
      Some(Vector("line")),
      None,
      None,
      None,
      Vector.empty,
      4,
      () => (),
      (_, _, _) =>
        if seen.add(Thread.currentThread().getName) then met.countDown()
        met.await(20, TimeUnit.SECONDS) shouldBe true
        true,
    )
    seen.size shouldBe 4
  }

  it should "give back all it reserved, also when a worker fails" in {
    final class Memory extends MemoryScope:
      val held = new AtomicLong
      def limit: Long = Long.MaxValue
      def free: Long = Long.MaxValue
      def reserve(bytes: Long): Long = held.addAndGet(bytes)
      def release(bytes: Long): Long = held.addAndGet(-bytes)
    names.foreach { name =>
      withClue(name) {
        val memory = new Memory
        MemoryScope.using(Some(memory))(fold(name, all, None, 8).size) should be > 0
        memory.held.get shouldBe 0L
        val error = intercept[IllegalStateException] {
          MemoryScope.using(Some(memory)) {
            source(name).foldChunks[Unit](
              Some(all),
              None,
              None,
              None,
              Vector.empty,
              8,
              () => (),
              (_, _, span) =>
                if span.piece == 3 then throw new IllegalStateException("planted") else true,
            )
          }
        }
        error.getMessage shouldBe "planted"
        memory.held.get shouldBe 0L
      }
    }
  }

  "queries over a split row group" should "answer the same with one thread and with eight" in {
    val sqls = Vector(
      "select sum(part) as s, count(*) as n from t where word <> 'w5'",
      "select word, sum(id) as s, count(gap) as n, max(note) as m from t group by word order by word",
      "select line, count(*) as n from t group by line order by line limit 50",
      "select t.id, t.note, u.word from t join u on t.id = u.id where u.line like '%needle%'",
      "select id, note from t where line like '%needle%'",
      "select id, part from t order by part desc limit 10",
    )
    def run(name: String, sql: String, threads: Int): List[Vector[Cell]] =
      EngineConfig.set(original.copy(columnarExecution = true, threadPoolSize = threads))
      val table = Dataset.fromSource(source(name))
      Sql.run(sql, Map("t" -> table, "u" -> table)) match
        case QueryResult.Rows(found) => found.collect().toList.map(_.cells)
        case other => fail(s"unexpected $other")
    for
      name <- names
      sql <- sqls
    do
      withClue(s"$name: $sql") {
        val one = run(name, sql, 1)
        one.nonEmpty shouldBe true
        run(name, sql, 8) shouldBe one
        SplitGroup.finest = false
        val whole = run(name, sql, 8)
        SplitGroup.finest = true
        // A float sum may differ in its last digits when the batches differ.
        if !sql.contains("sum(part)") then whole shouldBe one
      }
  }
