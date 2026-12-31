package com.ewoodbury.scarlet.parquet

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicReference

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.columnar.internal.{
  BatchCodec,
  DictUtf8Column,
  StringHashJoin,
  WideBatch,
}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{WideColumns, WideInput, WideUtf8}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.*
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Pins the dictionary-aware Parquet read path: a dictionary page is decoded once into shared
 * strings, equality/IN/prefix predicates skip a dictionary-only group without touching its data
 * pages, a subset match is evaluated on codes, a mixed dictionary/PLAIN chunk falls back to the
 * full decode, and SQL grouping, distinct, and joins over dictionary-encoded string columns match
 * the expanded path across row groups with different dictionaries.
 */
class TestParquetDictionaryReads extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val pairSchema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("s", ColumnKind.Utf8),
  )
  private val textSchema = pairSchema :+ ColumnField("n", ColumnKind.Int32)

  "dictionary filtering" should "skip a dictionary-only group on equality, IN, and prefix" in {
    withTempPath { path =>
      writeParquet(
        path,
        Vector(
          Vector(
            int32Chunk("id", Array(1, 2, 3)),
            dictUtf8Chunk("s", Vector("alpha", "beta"), Array(0, 1, -1)),
          ),
          Vector(
            int32Chunk("id", Array(4, 5)),
            dictUtf8Chunk("s", Vector("gamma", "delta"), Array(0, 1)),
          ),
        ),
      )
      val seen = new AtomicReference[Vector[(Int, Int)]](Vector.empty)
      val batches = ParquetReaderInternal.openBatches(
        path,
        pairSchema,
        Some(Vector("id")),
        Some(TablePredicate.Compare("s", TableCompareOp.Eq, Cell.Utf8("alpha"))),
        onDecode = (group, leaf) => {
          val _ = seen.updateAndGet(found => found :+ (group, leaf))
        },
      )
      val rows =
        try batches.toVector.flatMap(inputs => WideColumns(inputs).rows.map(_.cells))
        finally batches.close()
      rows shouldBe Vector(Vector(Cell.Int32(1)))
      seen.get() shouldBe Vector((0, 1), (0, 0))
      val _ = seen.set(Vector.empty)
      val prefix = ParquetReaderInternal.openBatches(
        path,
        pairSchema,
        Some(Vector("id")),
        Some(TablePredicate.Compare("s", TableCompareOp.Like, Cell.Utf8("gam%"))),
        onDecode = (group, leaf) => {
          val _ = seen.updateAndGet(found => found :+ (group, leaf))
        },
      )
      val prefixed =
        try prefix.toVector.flatMap(inputs => WideColumns(inputs).rows.map(_.cells))
        finally prefix.close()
      prefixed shouldBe Vector(Vector(Cell.Int32(4)))
      seen.get() shouldBe Vector((1, 1), (1, 0))
      val _ = seen.set(Vector.empty)
      val none = ParquetReaderInternal.openBatches(
        path,
        pairSchema,
        Some(Vector("id")),
        Some(
          TablePredicate.Or(
            TablePredicate.Compare("s", TableCompareOp.Eq, Cell.Utf8("missing")),
            TablePredicate.Compare("s", TableCompareOp.Eq, Cell.Utf8("absent")),
          ),
        ),
        onDecode = (group, leaf) => {
          val _ = seen.updateAndGet(found => found :+ (group, leaf))
        },
      )
      try none.toVector shouldBe empty
      finally none.close()
      seen.get() shouldBe empty
    }
  }

  it should "skip every group for a prefix that matches no dictionary entry" in {
    withTempPath { path =>
      writeParquet(
        path,
        Vector(
          Vector(
            int32Chunk("id", Array(1, 2)),
            dictUtf8Chunk("s", Vector("alpha", "beta"), Array(0, 1)),
          ),
          Vector(
            int32Chunk("id", Array(3, 4)),
            dictUtf8Chunk("s", Vector("gamma", "delta"), Array(0, 1)),
          ),
        ),
      )
      val seen = new AtomicReference[Vector[(Int, Int)]](Vector.empty)
      val batches = ParquetReaderInternal.openBatches(
        path,
        pairSchema,
        Some(Vector("id", "s")),
        Some(TablePredicate.Compare("s", TableCompareOp.Like, Cell.Utf8("zz%"))),
        onDecode = (group, leaf) => {
          val _ = seen.updateAndGet(found => found :+ (group, leaf))
        },
      )
      try batches.toVector shouldBe empty
      finally batches.close()
      seen.get() shouldBe empty
    }
  }

  it should "evaluate a subset match on codes and keep shared dictionary references" in {
    withTempPath { path =>
      writeParquet(
        path,
        Vector(
          Vector(
            int32Chunk("id", Array(1, 2, 3)),
            dictUtf8Chunk("s", Vector("alpha", "beta"), Array(0, 1, 0)),
          ),
        ),
      )
      val seen = new AtomicReference[Vector[(Int, Int)]](Vector.empty)
      val batches = ParquetReaderInternal.openBatches(
        path,
        pairSchema,
        Some(Vector("s")),
        Some(TablePredicate.Compare("s", TableCompareOp.Eq, Cell.Utf8("alpha"))),
        onDecode = (group, leaf) => {
          val _ = seen.updateAndGet(found => found :+ (group, leaf))
        },
      )
      val inputs =
        try batches.next()
        finally batches.close()
      val utf8 = WideColumns(inputs).columns.headOption.getOrElse(fail("no column")) match
        case found: WideUtf8 => found
        case other => fail(s"expected a Utf8 column, got ${other.field.kind}")
      utf8.length shouldBe 2
      (utf8.values(0) eq utf8.values(1)) shouldBe true
      utf8.values(0) shouldBe "alpha"
      seen.get() shouldBe Vector((0, 1))
    }
  }

  it should "keep a group when a PLAIN page holds the only match" in {
    withTempPath { path =>
      val dictionary = Vector("alpha", "beta")
      val pages = Vector(
        utf8DictDataPage(Array(0, 1), dictionary.length),
        utf8PlainDataPage(Array(Some("target"), None, Some("other"))),
      )
      writeParquet(
        path,
        Vector(
          Vector(
            int32Chunk("id", Array(1, 2, 3, 4, 5)),
            RawChunk("s", ColumnKind.Utf8, Some(utf8DictPage(dictionary)), pages, 5),
          ),
        ),
      )
      val seen = new AtomicReference[Vector[(Int, Int)]](Vector.empty)
      val batches = ParquetReaderInternal.openBatches(
        path,
        pairSchema,
        Some(Vector("id", "s")),
        Some(TablePredicate.Compare("s", TableCompareOp.Eq, Cell.Utf8("target"))),
        onDecode = (group, leaf) => {
          val _ = seen.updateAndGet(found => found :+ (group, leaf))
        },
      )
      val rows =
        try batches.toVector.flatMap(inputs => WideColumns(inputs).rows.map(_.cells))
        finally batches.close()
      rows shouldBe Vector(Vector(Cell.Int32(3), Cell.Utf8("target")))
      seen.get() shouldBe Vector((0, 1), (0, 0))
    }
  }

  it should "not skip a plain-only chunk or a non-text predicate" in {
    withTempPath { path =>
      writeParquet(
        path,
        Vector(
          Vector(
            int32Chunk("id", Array(1, 2)),
            plainUtf8Chunk("s", Array(Some("alpha"), None)),
          ),
        ),
      )
      val seen = new AtomicReference[Vector[(Int, Int)]](Vector.empty)
      val batches = ParquetReaderInternal.openBatches(
        path,
        pairSchema,
        Some(Vector("id", "s")),
        Some(TablePredicate.Compare("s", TableCompareOp.Eq, Cell.Utf8("alpha"))),
        onDecode = (group, leaf) => {
          val _ = seen.updateAndGet(found => found :+ (group, leaf))
        },
      )
      val rows =
        try batches.toVector.flatMap(inputs => WideColumns(inputs).rows.map(_.cells))
        finally batches.close()
      rows shouldBe Vector(Vector(Cell.Int32(1), Cell.Utf8("alpha")))
      seen.get() shouldBe Vector((0, 1), (0, 0))
      val byId = ParquetReaderInternal.openBatches(
        path,
        pairSchema,
        Some(Vector("id", "s")),
        Some(TablePredicate.Compare("id", TableCompareOp.Eq, Cell.Int32(2))),
      )
      val kept =
        try byId.toVector.flatMap(inputs => WideColumns(inputs).rows.map(_.cells))
        finally byId.close()
      kept shouldBe Vector(Vector(Cell.Int32(2), Cell.Null))
    }
  }

  "dictionary-preserving reads" should "match the expanded path for SQL filters, LIMIT, grouping, and distinct" in {
    withTempPath { path =>
      writeParquet(path, textGroups())
      val source = ParquetReader.source(path, textSchema)
      val eager = ParquetReader.read(path, textSchema)
      val lazyTables: Map[String, Dataset[Row]] = Map("t" -> Dataset.fromSource(source))
      val eagerTables: Map[String, Dataset[Row]] = Map("t" -> eager)
      def check(sql: String): Unit =
        withClue(sql) {
          comparable(Sql.run(sql, lazyTables)) shouldBe comparable(Sql.run(sql, eagerTables))
        }
      check("select id, s from t where s = 'café' order by id")
      check("select id, s from t where s in ('café', 'beta') order by id")
      check("select id, s from t where s like 'ca%' order by id")
      check("select id from t where s is null order by id")
      check("select id, s from t where s = 'beta' order by id limit 2")
      check("select s, count(*) as c, sum(n) as total from t group by s order by s")
      check("select distinct s from t order by s")
    }
  }

  it should "join dictionary-encoded Parquet string keys like the expanded path" in {
    withTempPath { leftPath =>
      withTempPath { rightPath =>
        writeParquet(leftPath, joinGroups())
        writeParquet(rightPath, joinGroups(true))
        val leftBatches = dictionaryPairBatches(leftPath)
        val rightBatches = dictionaryPairBatches(rightPath)
        val joined = StringHashJoin
          .inner(leftBatches, rightBatches, 1, 1)
          .flatMap(BatchCodec.decodeStringJoin)
          .sorted
        val expandedLeft = expandedPairBatches(leftPath)
        val expandedRight = expandedPairBatches(rightPath)
        val expanded = StringHashJoin
          .inner(expandedLeft, expandedRight, 1, 1)
          .flatMap(BatchCodec.decodeStringJoin)
          .sorted
        joined shouldBe expanded
        joined shouldBe Vector(
          ("alpha", (2, 10)),
          ("beta", (1, 13)),
          ("beta", (6, 13)),
          ("café", (4, 11)),
          ("é", (5, 12)),
        )
      }
    }
  }

  it should "join dictionary and plain Parquet chunks, filter strings, and project literals" in {
    withTempPath { leftPath =>
      withTempPath { rightPath =>
        writeParquet(
          leftPath,
          Vector(
            Vector(
              int32Chunk("id", Array(1, 2, 3)),
              dictUtf8Chunk("s", Vector("alpha", "beta"), Array(0, 1, -1)),
              plainUtf8Chunk("p", Array(Some("x"), None, Some("x"))),
            ),
            Vector(
              int32Chunk("id", Array(4, 5)),
              dictUtf8Chunk("s", Vector("alpine", "beta"), Array(0, 1)),
              plainUtf8Chunk("p", Array(Some("y"), Some("x"))),
            ),
          ),
        )
        writeParquet(
          rightPath,
          Vector(
            Vector(
              int32Chunk("id", Array(1, 2, 3, 4, 5)),
              dictUtf8Chunk("tag", Vector("keep", "drop"), Array(0, 0, 1, 0, 1)),
            ),
          ),
        )
        val leftSchema = Vector(
          ColumnField("id", ColumnKind.Int32),
          ColumnField("s", ColumnKind.Utf8),
          ColumnField("p", ColumnKind.Utf8),
        )
        val rightSchema = Vector(
          ColumnField("id", ColumnKind.Int32),
          ColumnField("tag", ColumnKind.Utf8),
        )
        val lazyTables: Map[String, Dataset[Row]] = Map(
          "l" -> Dataset.fromSource(ParquetReader.source(leftPath, leftSchema)),
          "r" -> Dataset.fromSource(ParquetReader.source(rightPath, rightSchema)),
        )
        val eagerTables: Map[String, Dataset[Row]] = Map(
          "l" -> ParquetReader.read(leftPath, leftSchema),
          "r" -> ParquetReader.read(rightPath, rightSchema),
        )
        List(
          "select l.id, l.s, l.p, 1 as one from l join r on l.id = r.id where l.s like 'al%' order by l.id",
          "select l.id, l.s, l.p, 1 as one from l join r on l.id = r.id where l.s = 'beta' order by l.id",
          "select l.id, l.p, 1 as one from l join r on l.id = r.id where l.p = 'x' order by l.id",
          "select l.id, l.s, l.p from l join r on l.id = r.id where l.s is null order by l.id",
        ).foreach { sql =>
          withClue(sql) {
            comparable(Sql.run(sql, lazyTables)) shouldBe comparable(Sql.run(sql, eagerTables))
          }
        }
        comparable(
          Sql.run(
            "select l.id, l.s, l.p, 1 as one from l join r on l.id = r.id where l.s like 'al%' order by l.id",
            lazyTables,
          ),
        ) shouldBe Vector(
          Vector(Cell.Int32(1), Cell.Utf8("alpha"), Cell.Utf8("x"), Cell.Int32(1)),
          Vector(Cell.Int32(4), Cell.Utf8("alpine"), Cell.Utf8("y"), Cell.Int32(1)),
        )
      }
    }
  }

  it should "filter dictionary and plain chunks with nulls and late-materialized columns" in {
    withTempPath { path =>
      writeParquet(
        path,
        Vector(
          Vector(
            int32Chunk("id", Array(1, 2, 3, 4)),
            dictUtf8Chunk("s", Vector("alpha", "beta"), Array(0, -1, 1, 0)),
            plainUtf8Chunk("p", Array(Some("x"), Some("y"), None, Some("x"))),
            int32Chunk("extra", Array(10, 20, 30, 40)),
          ),
          Vector(
            int32Chunk("id", Array(5, 6, 7)),
            plainUtf8Chunk("s", Array(Some("alpha"), None, Some("gamma"))),
            dictUtf8Chunk("p", Vector("x", "z"), Array(1, 0, -1)),
            int32Chunk("extra", Array(50, 60, 70)),
          ),
        ),
      )
      val schema = Vector(
        ColumnField("id", ColumnKind.Int32),
        ColumnField("s", ColumnKind.Utf8),
        ColumnField("p", ColumnKind.Utf8),
        ColumnField("extra", ColumnKind.Int32),
      )
      def filtered(
          predicate: TablePredicate,
          projection: Vector[String],
      ): Vector[Vector[Cell]] =
        val batches =
          ParquetReaderInternal.openBatches(path, schema, Some(projection), Some(predicate))
        try batches.toVector.flatMap(inputs => WideColumns(inputs).rows.map(_.cells))
        finally batches.close()
      filtered(
        TablePredicate.Compare("s", TableCompareOp.Eq, Cell.Utf8("alpha")),
        Vector("id", "p"),
      ) shouldBe Vector(
        Vector(Cell.Int32(1), Cell.Utf8("x")),
        Vector(Cell.Int32(4), Cell.Utf8("x")),
        Vector(Cell.Int32(5), Cell.Utf8("z")),
      )
      filtered(
        TablePredicate.Compare("p", TableCompareOp.Eq, Cell.Utf8("x")),
        Vector("id", "s"),
      ) shouldBe Vector(
        Vector(Cell.Int32(1), Cell.Utf8("alpha")),
        Vector(Cell.Int32(4), Cell.Utf8("alpha")),
        Vector(Cell.Int32(6), Cell.Null),
      )
      filtered(TablePredicate.IsNull("s"), Vector("id", "extra")) shouldBe Vector(
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(6), Cell.Int32(60)),
      )
      filtered(TablePredicate.IsNull("p"), Vector("id", "s")) shouldBe Vector(
        Vector(Cell.Int32(3), Cell.Utf8("beta")),
        Vector(Cell.Int32(7), Cell.Utf8("gamma")),
      )
      filtered(
        TablePredicate.Compare("s", TableCompareOp.Like, Cell.Utf8("a%")),
        Vector("extra", "id"),
      ) shouldBe Vector(
        Vector(Cell.Int32(10), Cell.Int32(1)),
        Vector(Cell.Int32(40), Cell.Int32(4)),
        Vector(Cell.Int32(50), Cell.Int32(5)),
      )
    }
  }

  it should "return the same cells for eager and batched dictionary reads" in {
    withTempPath { path =>
      writeParquet(path, textGroups())
      val eager = ParquetReader.read(path, textSchema).collect().map(_.cells).toVector
      val batches = ParquetReader.batches(path, textSchema)
      val batched =
        try
          batches.toVector.flatMap(columns => Dataset.fromColumns(columns).collect().map(_.cells))
        finally batches.close()
      batched shouldBe eager
    }
  }

  "coded string columns" should "reach the engine with their codes and encode as their text" in {
    withTempPath { path =>
      val entries = Vector("b", "unused", "a", "b")
      val long = Array.tabulate(70)(row =>
        if row % 7 == 0 then -1 else Vector(2, 0, 3).lift(row % 3).getOrElse(0),
      )
      writeParquet(
        path,
        Vector(
          Vector(
            int32Chunk("id", Array.tabulate(70)(identity)),
            dictUtf8Chunk("s", entries, long),
          ),
          Vector(int32Chunk("id", Array(70, 71)), dictUtf8Chunk("s", entries, Array(-1, -1))),
          Vector(int32Chunk("id", Array(72)), plainUtf8Chunk("s", Array(Some("z")))),
          Vector(
            int32Chunk("id", Array(73, 74)),
            dictUtf8Chunk("s", entries, Array(0)).copy(
              dataPages = Vector(
                utf8DictDataPage(Array(0), entries.length),
                utf8PlainDataPage(Array(Some("y"))),
              ),
              numValues = 2,
            ),
          ),
        ),
      )
      def columns(predicate: Option[TablePredicate]): Vector[WideUtf8] =
        val batches = ParquetReaderInternal.openBatches(path, pairSchema, None, predicate)
        try
          batches.toVector.flatMap(inputs =>
            WideColumns(inputs).columns.collect { case column: WideUtf8 => column },
          )
        finally batches.close()
      def checked(column: WideUtf8): Unit =
        column.coded.foreach { view =>
          (0 until column.length).filter(column.present(_)).foreach { row =>
            column.values(row) shouldBe view.dictionary(view.codes(row))
          }
        }
        def described(wide: WideInput) =
          WideBatch.encode(WideColumns(Vector(wide))).columns.collect {
            case found: DictUtf8Column =>
              (
                found.dictionary.toVector,
                found.codes.toVector,
                Vector.tabulate(found.length)(found.validity.isValid),
              )
          }
        val coded =
          WideInput.ownedCodedStrings("s", column.values, column.present, column.coded)
        val text = WideInput.ownedNullableStrings("s", column.values, column.present)
        described(coded) shouldBe described(text)

      val all = columns(None)
      // Text with no dictionary in the file gets one. Only a column of nulls has none.
      all.map(_.coded.isDefined) shouldBe Vector(true, false, true, true)
      all.foreach(checked)
      val filtered = columns(Some(TablePredicate.Compare("id", TableCompareOp.Gt, Cell.Int32(9))))
      filtered.headOption.map(column => (column.length, column.coded.isDefined)) shouldBe
        Some((60, true))
      filtered.foreach(checked)
    }
  }

  it should "answer every operator like a PLAIN copy of the same rows" in {
    withTempPath { codedPath =>
      withTempPath { plainPath =>
        writeParquet(codedPath, operatorGroups(coded = true))
        writeParquet(plainPath, operatorGroups(coded = false))
        def tables(path: Path): Map[String, Dataset[Row]] =
          Map("t" -> Dataset.fromSource(ParquetReader.source(path, textSchema)))
        Vector(
          "select id, s, n from t order by id",
          "select id, s from t where s <> 'beta' order by id",
          "select id, s from t where n > 20 order by s, id",
          "select s, count(*) as c, sum(n) as total from t group by s order by s",
          "select s, count(*) as c from t where n > 10 group by s order by s",
          "select distinct s from t order by s",
          "select count(distinct s) as c from t",
          "select id, row_number() over (partition by s order by id) as r from t order by id",
          "select id, s from t order by id limit 5",
        ).foreach { sql =>
          withClue(sql) {
            comparable(Sql.run(sql, tables(codedPath))) shouldBe
              comparable(Sql.run(sql, tables(plainPath)))
          }
        }
      }
    }
  }

  private def operatorGroups(coded: Boolean): Vector[Vector[RawChunk]] =
    Vector(
      (Vector("beta", "alpha", "beta", "unused"), Array(2, 1, 0, -1, 1, 0)),
      (Vector("alpha", "gamma"), Array(-1, -1, -1)),
      (Vector("", "gamma", "beta"), Array(1, 0, 2, 2, 1)),
    ).zipWithIndex.map { case ((entries, indices), group) =>
      val ids = Array.tabulate(indices.length)(row => group * 10 + row)
      val text =
        if coded then dictUtf8Chunk("s", entries, indices)
        else plainUtf8Chunk("s", indices.map(entries.lift))
      Vector(int32Chunk("id", ids), text, int32Chunk("n", ids.map(_ * 3 + 1)))
    }

  private def textGroups(): Vector[Vector[RawChunk]] =
    Vector(
      Vector(
        int32Chunk("id", Array(1, 2, 3)),
        dictUtf8Chunk(
          "s",
          Vector("alpha", "beta", "café"),
          Array(0, 1, -1),
        ),
        int32Chunk("n", Array(10, 20, 30)),
      ),
      Vector(
        int32Chunk("id", Array(4, 5, 6)),
        dictUtf8Chunk(
          "s",
          Vector("beta", "café", "e\u0301", "é"),
          Array(3, 1, 2),
        ),
        int32Chunk("n", Array(40, 50, 60)),
      ),
    )

  private def joinGroups(right: Boolean = false): Vector[Vector[RawChunk]] =
    if right then
      Vector(
        Vector(
          int32Chunk("id", Array(10, 11)),
          dictUtf8Chunk("s", Vector("alpha", "café"), Array(0, 1)),
        ),
        Vector(
          int32Chunk("id", Array(12, 13, 14)),
          dictUtf8Chunk("s", Vector("é", "beta", "alpha"), Array(0, 1, -1)),
        ),
      )
    else
      Vector(
        Vector(
          int32Chunk("id", Array(1, 2, 3)),
          dictUtf8Chunk("s", Vector("beta", "alpha"), Array(0, 1, -1)),
        ),
        Vector(
          int32Chunk("id", Array(4, 5, 6)),
          dictUtf8Chunk("s", Vector("é", "café", "beta"), Array(1, 0, 2)),
        ),
      )

  /** The batched Parquet dictionary read as `(Utf8Dict, Int32)` columnar join inputs. */
  private def dictionaryPairBatches(
      path: Path,
  ): Vector[com.ewoodbury.scarlet.columnar.internal.ColumnBatch] =
    val batches = ParquetReaderInternal.openBatches(path, pairSchema, Some(Vector("s", "id")))
    try batches.toVector.map(inputs => WideBatch.encode(WideColumns(inputs)))
    finally batches.close()

  /** The eager expanded read packed back into `(Utf8Dict, Int32)` batches. */
  private def expandedPairBatches(
      path: Path,
  ): Vector[com.ewoodbury.scarlet.columnar.internal.ColumnBatch] =
    val rows =
      ParquetReader
        .read(path, pairSchema, projection = Some(Vector("s", "id")))
        .collect()
        .map(_.cells)
        .toVector
    val values = new Array[String](rows.length)
    val present = new Array[Boolean](rows.length)
    val ids = new Array[Int](rows.length)
    rows.zipWithIndex.foreach { (row, index) =>
      row match
        case Vector(Cell.Utf8(text), Cell.Int32(id)) =>
          values(index) = text
          present(index) = true
          ids(index) = id
        case Vector(Cell.Null, Cell.Int32(id)) =>
          values(index) = ""
          ids(index) = id
        case other => fail(s"unexpected row $other")
    }
    val idPresent = Array.fill(rows.length)(true)
    val wide = WideColumns(
      Vector(
        WideInput.nullableStrings("s", values, present),
        WideInput.nullableInts("id", ids, idPresent),
      ),
    )
    Vector(WideBatch.encode(wide))

  private def comparable(result: QueryResult): Vector[Vector[Cell]] = result match
    case QueryResult.Rows(rows) => rows.collect().map(_.cells).toVector
    case QueryResult.Value(Some(value), _) => Vector(Vector(Cell.Int64(value)))
    case QueryResult.Value(None, _) => Vector(Vector(Cell.Null))
  private def withTempPath(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-dict-reads")
    val file = dir.resolve("data.parquet")
    try body(file)
    finally
      val _ = Files.deleteIfExists(file)
      val _ = Files.deleteIfExists(dir)

  // ----- hand-built dictionary fixture -----

  private final case class RawChunk(
      name: String,
      kind: ColumnKind,
      dictionaryPage: Option[Array[Byte]],
      dataPages: Vector[Array[Byte]],
      numValues: Int,
  ):
    def physical: Int = kind match
      case ColumnKind.Utf8 => ParquetFormat.TypeByteArray
      case ColumnKind.Int32 => ParquetFormat.TypeInt32
      case other => throw new IllegalArgumentException(s"unsupported fixture kind $other")

  private final case class WrittenChunk(
      chunk: RawChunk,
      dictionaryOffset: Option[Long],
      dataOffset: Long,
      totalSize: Int,
  )

  private def dictUtf8Chunk(
      name: String,
      dictionary: Vector[String],
      indices: Array[Int],
  ): RawChunk =
    RawChunk(
      name,
      ColumnKind.Utf8,
      Some(utf8DictPage(dictionary)),
      Vector(utf8DictDataPage(indices, dictionary.length)),
      indices.length,
    )

  private def plainUtf8Chunk(name: String, values: Array[Option[String]]): RawChunk =
    RawChunk(
      name,
      ColumnKind.Utf8,
      None,
      Vector(utf8PlainDataPage(values)),
      values.length,
    )

  private def int32Chunk(name: String, values: Array[Int]): RawChunk =
    RawChunk(
      name,
      ColumnKind.Int32,
      None,
      Vector(int32PlainDataPage(values.map(Some(_)))),
      values.length,
    )

  private def writeParquet(path: Path, groups: Vector[Vector[RawChunk]]): Unit =
    val out = ByteArrayOutputStream()
    out.write("PAR1".getBytes(StandardCharsets.US_ASCII))
    val written = groups.map { chunks =>
      chunks.map { chunk =>
        val start = out.size().toLong
        val dictBytes = chunk.dictionaryPage.getOrElse(Array.empty[Byte])
        val dataBytes =
          chunk.dataPages.foldLeft(Array.empty[Byte])((acc, page) => acc ++ page)
        out.write(dictBytes)
        out.write(dataBytes)
        val dataOffset = start + dictBytes.length.toLong
        val dictionaryOffset = if chunk.dictionaryPage.isDefined then Some(start) else None
        WrittenChunk(chunk, dictionaryOffset, dataOffset, dictBytes.length + dataBytes.length)
      }
    }
    val footer = footerOf(written)
    out.write(footer)
    out.write(littleEndianInt(footer.length))
    out.write("PAR1".getBytes(StandardCharsets.US_ASCII))
    val _ = Files.write(path, out.toByteArray)

  private def footerOf(groups: Vector[Vector[WrittenChunk]]): Array[Byte] =
    require(groups.nonEmpty, "the fixture needs a row group")
    val first = groups.headOption.getOrElse(throw new IllegalArgumentException("no row group"))
    val metaOut = ByteArrayOutputStream()
    val meta = ThriftStruct(metaOut)
    meta.intField(1, 1L)
    meta.listHeader(2, first.length + 1, Thrift.StructType)
    meta.listStruct { root =>
      root.textField(4, "schema")
      root.intField(5, first.length.toLong)
    }
    first.foreach { written =>
      meta.listStruct { element =>
        schemaElement(element, written.chunk)
      }
    }
    meta.longField(3, groups.flatten.map(_.chunk.numValues.toLong).sum)
    meta.listHeader(4, groups.length, Thrift.StructType)
    groups.foreach { group =>
      meta.listStruct { rowGroup =>
        rowGroup.listHeader(1, group.length, Thrift.StructType)
        group.foreach { written =>
          rowGroup.listStruct { columnChunk =>
            columnChunk.longField(2, written.dataOffset)
            columnChunk.structField(3) { metaData =>
              val chunk = written.chunk
              metaData.intField(1, chunk.physical.toLong)
              val encodings =
                if written.dictionaryOffset.isDefined then
                  Vector(ParquetFormat.Plain, ParquetFormat.Rle, ParquetFormat.RleDictionary)
                else Vector(ParquetFormat.Plain, ParquetFormat.Rle)
              metaData.listHeader(2, encodings.length, Thrift.I32)
              encodings.foreach(code => metaData.intElement(code.toLong))
              metaData.listHeader(3, 1, Thrift.Binary)
              metaData.stringElement(chunk.name)
              metaData.intField(4, ParquetFormat.Uncompressed.toLong)
              metaData.longField(5, chunk.numValues.toLong)
              metaData.longField(6, written.totalSize.toLong)
              metaData.longField(7, written.totalSize.toLong)
              metaData.longField(9, written.dataOffset)
              written.dictionaryOffset.foreach(offset => metaData.longField(11, offset))
            }
          }
        }
        rowGroup.longField(2, group.map(_.totalSize.toLong).sum)
        rowGroup.longField(3, group.map(_.chunk.numValues.toLong).sum)
      }
    }
    meta.textField(6, "scarlet-dictionary-read-test")
    meta.stop()
    meta.bytes

  private def schemaElement(element: ThriftStruct, chunk: RawChunk): Unit =
    element.intField(1, chunk.physical.toLong)
    element.intField(3, ParquetFormat.RepetitionOptional.toLong)
    element.textField(4, chunk.name)
    chunk.kind match
      case ColumnKind.Utf8 =>
        element.intField(6, ParquetFormat.ConvertedUtf8.toLong)
        element.unionField(10, ParquetFormat.LogicalString)(_ => ())
      case _ => ()

  private def utf8DictPage(entries: Vector[String]): Array[Byte] =
    val bodyOut = ByteArrayOutputStream()
    entries.foreach { entry =>
      val bytes = entry.getBytes(StandardCharsets.UTF_8)
      bodyOut.write(littleEndianInt(bytes.length))
      bodyOut.write(bytes)
    }
    val body = bodyOut.toByteArray
    pageHeader(
      ParquetFormat.DictionaryPage,
      body.length,
      entries.length,
      ParquetFormat.Plain,
    ) ++ body

  private def utf8DictDataPage(indices: Array[Int], dictSize: Int): Array[Byte] =
    val present = indices.map(_ >= 0)
    val levels = Rle.encode(present.map(flag => if flag then 1 else 0), 1)
    val nonNull = indices.filter(_ >= 0)
    val width = Rle.widthFor(dictSize)
    val encoded = Rle.encode(nonNull, width)
    val bodyOut = ByteArrayOutputStream()
    bodyOut.write(littleEndianInt(levels.length))
    bodyOut.write(levels)
    bodyOut.write(width)
    bodyOut.write(encoded)
    val body = bodyOut.toByteArray
    pageHeader(
      ParquetFormat.DataPage,
      body.length,
      indices.length,
      ParquetFormat.RleDictionary,
    ) ++ body

  private def utf8PlainDataPage(values: Array[Option[String]]): Array[Byte] =
    val present = values.map(_.isDefined)
    val levels = Rle.encode(present.map(flag => if flag then 1 else 0), 1)
    val bodyOut = ByteArrayOutputStream()
    bodyOut.write(littleEndianInt(levels.length))
    bodyOut.write(levels)
    values.foreach {
      case Some(text) =>
        val bytes = text.getBytes(StandardCharsets.UTF_8)
        bodyOut.write(littleEndianInt(bytes.length))
        bodyOut.write(bytes)
      case None => ()
    }
    val body = bodyOut.toByteArray
    pageHeader(ParquetFormat.DataPage, body.length, values.length, ParquetFormat.Plain) ++ body

  private def int32PlainDataPage(values: Array[Option[Int]]): Array[Byte] =
    val present = values.map(_.isDefined)
    val levels = Rle.encode(present.map(flag => if flag then 1 else 0), 1)
    val valueOut = ByteArrayOutputStream()
    PlainCodecs.int32(valueOut, values.collect { case Some(value) => value })
    val bodyOut = ByteArrayOutputStream()
    bodyOut.write(littleEndianInt(levels.length))
    bodyOut.write(levels)
    bodyOut.write(valueOut.toByteArray)
    val body = bodyOut.toByteArray
    pageHeader(ParquetFormat.DataPage, body.length, values.length, ParquetFormat.Plain) ++ body

  private def pageHeader(
      pageType: Int,
      bodySize: Int,
      numValues: Int,
      encoding: Int,
  ): Array[Byte] =
    val out = ByteArrayOutputStream()
    val header = ThriftStruct(out)
    header.intField(1, pageType.toLong)
    header.intField(2, bodySize.toLong)
    header.intField(3, bodySize.toLong)
    if pageType == ParquetFormat.DictionaryPage then
      header.structField(7) { dictionary =>
        dictionary.intField(1, numValues.toLong)
      }
    else
      header.structField(5) { data =>
        data.intField(1, numValues.toLong)
        data.intField(2, encoding.toLong)
        data.intField(3, ParquetFormat.Rle.toLong)
        data.intField(4, ParquetFormat.Rle.toLong)
      }
    header.stop()
    header.bytes

  private def littleEndianInt(value: Int): Array[Byte] =
    Array(
      (value & 0xff).toByte,
      ((value >>> 8) & 0xff).toByte,
      ((value >>> 16) & 0xff).toByte,
      ((value >>> 24) & 0xff).toByte,
    )

end TestParquetDictionaryReads
