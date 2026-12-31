package com.ewoodbury.scarlet.parquet

import java.nio.file.Path

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*

/** Structs, lists and maps that Scarlet writes, read by DuckDB and by Scarlet. */
final class TestParquetNestedWrite extends NestedAgainstDuckDb:

  /** Writes the rows of a file again, and compares the two files. */
  private def again(
      source: Path,
      name: String,
      rowGroupRows: Int,
      compression: ParquetCompression = ParquetCompression.Uncompressed,
  ): Unit =
    val path = dir.resolve(name)
    ParquetWriter.write(
      Dataset.fromSource(ParquetReader.source(source)),
      path,
      rowGroupRows,
      compression,
    )
    val all = "select * from t order by id"
    val kinds = "select distinct typeof(columns(*)) from t"
    withClue(s"$source as $name: ") {
      duck(all, path) shouldBe duck(all, source)
      duck(kinds, path) shouldBe duck(kinds, source)
      run(all, path) shouldBe duck(all, source)
    }

  test("every small file reads the same after Scarlet writes it") {
    Vector(
      "list-list",
      "list-maps",
      "list-scalars",
      "list-struct",
      "map-list-values",
      "map-scalar",
      "map-struct-values",
      "mixed",
      "struct-list",
      "struct-scalars",
      "struct-struct",
    ).foreach(name => again(resource(s"$name.parquet"), s"$name-written.parquet", 3))
  }

  test("large columns with several pages, row groups and codecs") {
    // More than 20,000 rows make a second page. One CI step has a heap of 128 MB for them.
    val source = dir.resolve("large.parquet")
    execute(s"""copy (
      select i::int as id,
        case when i % 11 = 0 then null else {
          'a': case when i % 5 = 0 then null else (i % 13)::int end,
          'name': 'n' || (i % 17),
          'inner': {'x': i::bigint * 1000000007, 'd': (i / 4)::decimal(12, 2), 'l': [i % 3, i], 'on': i % 2 = 0}
        } end as s,
        case when i % 9 = 0 then null else list_transform(range(i % 6),
          lambda v: case when (v + i) % 4 = 0 then null else (v * 10 + i % 3)::int end) end as l,
        case when i % 8 = 0 then null
          else list_transform(range(i % 3), lambda v: range(v + i % 2)) end as ll,
        case when i % 7 = 0 then null else map_from_entries(list_transform(range(i % 5),
          lambda v: {'k': 'k' || v, 'v': {'t': make_timestamp(v * i * 1000000),
            'f': v / 3::double, 'e': date '2020-01-01' + v::int}})) end as m
      from range(22000) r(i)
    ) to '$source' (format parquet)""")
    again(source, "one-group.parquet", 30000)
    again(source, "groups.parquet", 7001, ParquetCompression.Zstd)
    again(source, "small-groups.parquet", 999, ParquetCompression.Snappy)
  }

  private def write(field: ColumnField, cells: Cell*): Path =
    val path = dir.resolve("cells.parquet")
    val rows = cells.map(cell => Row(Vector(field), Vector(cell)))
    ParquetWriter.write(Dataset.from(rows), path)
    path

  test("a map key of several fields, and columns with only nulls or only empty lists") {
    val point = ColumnKind.Struct(
      Vector(ColumnField("x", ColumnKind.Int32), ColumnField("y", ColumnKind.Utf8)),
    )
    def at(x: Int, y: Cell): Cell =
      Cell.Struct(
        Row(
          Vector(ColumnField("x", ColumnKind.Int32), ColumnField("y", ColumnKind.Utf8)),
          Vector(Cell.Int32(x), y),
        ),
      )
    val keyed = write(
      ColumnField("m", ColumnKind.Map(point, ColumnKind.List(ColumnKind.Int64))),
      Cell.Map(
        Vector(
          at(1, Cell.Utf8("a")) -> Cell.Null,
          at(2, Cell.Null) -> Cell.List(Vector.empty[Cell]),
        ),
      ),
      Cell.Map(Vector.empty[(Cell, Cell)]),
      Cell.Null,
    )
    run("select * from t", keyed) shouldBe duck("select * from t", keyed)
    duck("select * from t", keyed) shouldBe Vector("<{1, 'a'}=null, {2, null}=[]>", "<>", "null")
    val ints = ColumnField("l", ColumnKind.List(ColumnKind.Int32))
    duck("select * from t", write(ints, Cell.Null, Cell.Null)) shouldBe Vector("null", "null")
    duck("select * from t", write(ints, Cell.List(Vector.empty[Cell]))) shouldBe Vector("[]")
    duck("select * from t", write(ints, Cell.List(Vector(Cell.Null)))) shouldBe Vector("[null]")
  }

  test("a value that does not fit its column is refused by name") {
    def refusal(field: ColumnField, cell: Cell): String =
      String.valueOf(intercept[IllegalArgumentException](write(field, cell)).getMessage)
    val map = ColumnField("m", ColumnKind.Map(ColumnKind.Utf8, ColumnKind.Int32))
    refusal(map, Cell.Map(Vector(Cell.Null -> Cell.Int32(1)))) should include("null key")
    refusal(ColumnField("l", ColumnKind.List(ColumnKind.Int32)), Cell.List(Vector(Cell.Utf8("a"))))
      .should(include("l stores"))
    refusal(ColumnField("s", ColumnKind.Struct(Vector.empty[ColumnField])), Cell.Null) should
      include("struct without fields")
  }
