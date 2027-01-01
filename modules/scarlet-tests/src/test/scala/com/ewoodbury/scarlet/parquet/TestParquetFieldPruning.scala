package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}

import com.ewoodbury.scarlet.parquet.internal.ParquetFiles

/** A query that reads only some parts of a struct, list or map does not read the others. */
final class TestParquetFieldPruning extends NestedAgainstDuckDb:

  private lazy val file: Path =
    val path = dir.resolve("parts.parquet")
    execute(s"""copy (
      select i as id,
        case when i % 11 = 0 then null else {
          'a': case when i % 5 = 0 then null else (i % 13)::int end,
          'name': 'n' || (i % 17),
          'deep': case when i % 3 = 0 then null
            else {'x': i * 10, 'words': ['w' || i, null, 'v']} end
        } end as s,
        case when i % 6 = 0 then null
          else list_transform(range(i % 4),
            lambda v: {'pid': v * 3 + i % 5, 'qty': v + 1, 'tag': 'y' || i}) end as items,
        case when i % 7 = 0 then null
          else map_from_entries(list_transform(range(i % 5),
            lambda v: {'k': 'k' || v, 'v': {'p': v * i, 'q': 'q' || v}})) end as m
      from range(1, 3000) r(i)
    ) to '$path' (format parquet, row_group_size 2048)""")
    path

  /** The place of the pages of each leaf, by its path. */
  private def leaves(path: Path): Vector[(String, Long, Long)] =
    val opened = new java.io.RandomAccessFile(path.toFile, "r")
    try
      val meta = ParquetFiles.footer(path, opened)
      meta.rowGroups.flatMap { group =>
        meta.leaves.zip(group.chunks).flatMap { (leaf, chunk) =>
          val names = leaf.shape.fold(Vector(leaf.name))(_.leaves.map(_.schema.name))
          val parts = if leaf.shape.isEmpty then Vector(chunk) else chunk.parts
          names.zip(parts).map { (name, part) =>
            val from = part.dictionaryPageOffset.fold(part.dataPageOffset)(
              math.min(_, part.dataPageOffset),
            )
            (name, from, part.totalCompressedSize)
          }
        }
      }
    finally opened.close()

  /** The file with every byte of the leaves overwritten, except those named. */
  private def only(kept: String*): Path =
    val bytes = Files.readAllBytes(file)
    val places = leaves(file)
    kept.foreach(name => withClue(places.map(_._1))(places.map(_._1) should contain(name)))
    places.filterNot((name, _, _) => kept.contains(name)).foreach { (_, from, size) =>
      java.util.Arrays.fill(bytes, from.toInt, (from + size).toInt, 0xff.toByte)
    }
    Files.write(Files.createTempFile(dir, "only", ".parquet"), bytes)

  /**
   * The query gives DuckDB's rows when only `kept` can be read, and fails when one of it cannot.
   */
  private def reads(sql: String, kept: String*): Unit =
    withClue(sql) {
      run(sql, only(kept*)) shouldBe duck(sql, file)
      kept.foreach { name =>
        withClue(s"without $name: ") {
          val thrown = intercept[IllegalArgumentException](
            run(sql, only(kept.filterNot(_ == name)*)),
          )
          thrown.getMessage should include("unknown thrift compact type")
        }
      }
    }

  test("fields of a struct") {
    reads("select s.a from t", "s.a")
    reads("select id, s.a from t where s.name = 'n3' order by id", "id", "s.a", "s.name")
    reads("select s.deep.x from t", "s.deep.x")
    reads("select sum(s.a), max(s.deep.x) from t", "s.a", "s.deep.x")
    reads("select s.name, count(*) from t group by s.name order by s.name", "s.name")
    reads("select a from (select s.a, s.name, id from t) z", "s.a")
    reads("select y.x from (select s.deep as y from t) z", "s.deep.x")
    reads("select a.s.a from t a join t b on a.id = b.id order by a.id", "id", "s.a")
    reads(
      "select id, a from (select id, s.a from t union all select id, s.a from t) z" +
        " order by id, a",
      "id",
      "s.a",
    )
  }

  test("parts of lists and maps") {
    val lists = leaves(file).map(_._1).distinct
    def leaf(start: String, end: String): String =
      lists.find(name => name.startsWith(start) && name.endsWith(end)).getOrElse(fail(s"$lists"))
    reads("select items[1]['qty'] from t", leaf("items", "qty"))
    reads(
      "select sum(i.qty * i.pid) from t, unnest(items) i",
      leaf("items", "qty"),
      leaf("items", "pid"),
    )
    reads(
      "select id, i.tag from t left join unnest(items) i on true order by id, i.tag",
      "id",
      leaf("items", "tag"),
    )
    reads("select (m['k1'])['p'] from t", leaf("m", "key"), leaf("m", "p"))
  }

  test("only the sizes, or a whole column") {
    same(
      file,
      "select id, len(items), cardinality(m) from t order by id",
      "select sum(len(items)) from t",
      "select count(*) from t, unnest(items) i",
      "select id, s, s.a from t order by id",
      "select id, s.deep, s.deep.x from t order by id",
      "select id, items, len(items), items[2]['pid'] from t order by id",
      "select id, s.a from t where s is null order by id",
      "select id, s.a is null, s.deep is null from t order by id",
      "select count(s), count(s.deep), count(s.deep.x) from t",
      "select id, m, m['k0'] from t order by id",
      "select * from t where s.a = 3 order by id",
      "select id, s.a from t order by s.deep.x desc, id limit 20",
      "select id, i from t, unnest(items) i where i.qty = 2 order by id",
    )
  }

  test("the same table with other parts in each query") {
    val table = Map(
      "t" -> com.ewoodbury.scarlet.api.Dataset.fromSource(ParquetReader.source(file)),
    )
    def rows(sql: String): Vector[String] =
      com.ewoodbury.scarlet.sql.Sql.run(sql, table) match
        case com.ewoodbury.scarlet.sql.QueryResult.Rows(found) =>
          found.collect().map(_.cells.map(cell).mkString("|")).toVector
        case other => fail(s"unexpected $other")
    Seq(
      "select id, s.a from t order by id",
      "select id, s from t order by id",
      "select id, s.name from t order by id",
      "select id, s.a from t order by id",
    ).foreach(sql => withClue(sql)(rows(sql) shouldBe duck(sql, file)))
  }
