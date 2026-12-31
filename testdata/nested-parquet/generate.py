#!/usr/bin/env python3
"""Generate the nested-Parquet fixtures for assignment 1441.

Run from anywhere with a DuckDB Python module installed:

    pip install duckdb
    python3 testdata/nested-parquet/generate.py [output-dir]

The committed files were generated with DuckDB v2.0.1 (duckdb_jdbc 2.0.1.0)
using exactly the SQL below; the script only rewrites it for the duckdb
Python module. It writes small *.parquet files and one expected.json into
the output directory (default: this script's own folder), recording for
each file its schema, the full rows ordered by id, and the outputs of
queries over nested fields. Null and empty values are kept distinct in
the JSON. The folder stays under 1 MB; no 1M-row datasets are written.

Legacy two-level lists and a bare repeated top-level field need pyarrow
and are not included.
"""

import json
import os
import sys

import duckdb


def add_file(con, out_dir, name, copy_options, ddl, dml, queries):
    path = os.path.join(out_dir, name)
    con.execute("drop table if exists t")
    con.execute(ddl)
    for statement in dml:
        con.execute(statement)
    con.execute(
        f"copy t to '{path}' (FORMAT PARQUET{copy_options})"
    )
    schema = []
    for column in con.execute(
        f"select * from read_parquet('{path}') limit 0"
    ).description:
        schema.append({"name": column[0], "type": column[1]})
    recorded = []
    for sql in queries:
        recorded.append(
            {"sql": sql, "rows": con.execute(sql.replace("FILE", path)).fetchall()}
        )
    return {
        "file": name,
        "copy_options": copy_options,
        "schema": schema,
        "queries": recorded,
    }


def main():
    out_dir = sys.argv[1] if len(sys.argv) > 1 else os.path.dirname(os.path.abspath(__file__))
    os.makedirs(out_dir, exist_ok=True)
    con = duckdb.connect()
    files = []

    files.append(add_file(
        con, out_dir, "struct-scalars.parquet", "",
        "create table t(id integer, a struct(x integer, y varchar))",
        [
            "insert into t values (1, {'x': 1, 'y': 'one'})",
            "insert into t values (2, NULL)",
            "insert into t values (3, {'x': NULL, 'y': NULL})",
            "insert into t values (4, {'x': 4, 'y': NULL})",
            "insert into t values (5, {'x': NULL, 'y': 'five'})",
        ],
        [
            "select * from read_parquet('FILE') order by id",
            "select id, a.x, a.y, a['x'] from read_parquet('FILE') order by id",
            "select * from read_parquet('FILE') where a.x > 1 order by id",
        ],
    ))

    files.append(add_file(
        con, out_dir, "struct-struct.parquet", "",
        "create table t(id integer, a struct(b struct(x integer, y varchar), z integer))",
        [
            "insert into t values (1, {'b': {'x': 1, 'y': 'one'}, 'z': 10})",
            "insert into t values (2, NULL)",
            "insert into t values (3, {'b': NULL, 'z': 30})",
            "insert into t values (4, {'b': {'x': NULL, 'y': 'four'}, 'z': NULL})",
            "insert into t values (5, {'b': {'x': 5, 'y': NULL}, 'z': 50})",
        ],
        [
            "select * from read_parquet('FILE') order by id",
            "select id, a.b.x, a.b.y, a.b['x'], a.z from read_parquet('FILE') order by id",
            "select * from read_parquet('FILE') where a.b.x > 1 order by id",
        ],
    ))

    files.append(add_file(
        con, out_dir, "list-scalars.parquet", "",
        "create table t(id integer, l integer[])",
        [
            "insert into t values (1, [1, 2, 3])",
            "insert into t values (2, NULL)",
            "insert into t values (3, [])",
            "insert into t values (4, [NULL, 2])",
            "insert into t values (5, [5])",
        ],
        [
            "select * from read_parquet('FILE') order by id",
            "select id, l[1], l[0], l[-1], l[99], len(l) from read_parquet('FILE') order by id",
            "select id, unnest(l) as v from read_parquet('FILE') order by id",
        ],
    ))

    files.append(add_file(
        con, out_dir, "list-struct.parquet", "",
        "create table t(id integer, l struct(x integer, y varchar)[])",
        [
            "insert into t values (1, [{'x': 1, 'y': 'a'}])",
            "insert into t values (2, NULL)",
            "insert into t values (3, [])",
            "insert into t values (4, [{'x': NULL, 'y': 'b'}])",
            "insert into t values (5, [{'x': 5, 'y': NULL}])",
        ],
        [
            "select * from read_parquet('FILE') order by id",
            "select id, l[1].x, l[1].y, l[1]['x'], len(l) from read_parquet('FILE') order by id",
            "select id, unnest(l) as v from read_parquet('FILE') order by id",
        ],
    ))

    files.append(add_file(
        con, out_dir, "struct-list.parquet", "",
        "create table t(id integer, a struct(l integer[], y varchar))",
        [
            "insert into t values (1, {'l': [1, 2], 'y': 'one'})",
            "insert into t values (2, NULL)",
            "insert into t values (3, {'l': NULL, 'y': 'three'})",
            "insert into t values (4, {'l': [], 'y': NULL})",
            "insert into t values (5, {'l': [NULL, 5], 'y': 'five'})",
        ],
        [
            "select * from read_parquet('FILE') order by id",
            "select id, a.l[1], len(a.l), a.y from read_parquet('FILE') order by id",
            "select * from read_parquet('FILE') where a.l[1] > 1 order by id",
        ],
    ))

    files.append(add_file(
        con, out_dir, "list-list.parquet", "",
        "create table t(id integer, ll integer[][])",
        [
            "insert into t values (1, [[1, 2], [3]])",
            "insert into t values (2, NULL)",
            "insert into t values (3, [])",
            "insert into t values (4, [[]])",
            "insert into t values (5, [[NULL, 5]])",
        ],
        [
            "select * from read_parquet('FILE') order by id",
            "select id, ll[1], ll[1][1], ll[1][-1], ll[99] from read_parquet('FILE') order by id",
            "select id, unnest(ll) as sub from read_parquet('FILE') order by id",
        ],
    ))

    files.append(add_file(
        con, out_dir, "map-scalar.parquet", "",
        "create table t(id integer, m map(varchar, integer))",
        [
            "insert into t values (1, {'a': 1, 'b': 2})",
            "insert into t values (2, NULL)",
            "insert into t values (3, map(CAST([] AS VARCHAR[]), CAST([] AS INTEGER[])))",
            "insert into t values (4, {'a': NULL})",
            "insert into t values (5, {'c': 3})",
        ],
        [
            "select * from read_parquet('FILE') order by id",
            "select id, m['a'], m['missing'], cardinality(m) from read_parquet('FILE') order by id",
            "select * from read_parquet('FILE') where m['a'] > 0 order by id",
        ],
    ))

    files.append(add_file(
        con, out_dir, "map-list-values.parquet", "",
        "create table t(id integer, m map(varchar, integer[]))",
        [
            "insert into t values (1, {'a': [1, 2]})",
            "insert into t values (2, NULL)",
            "insert into t values (3, map(CAST([] AS VARCHAR[]), CAST([] AS INTEGER[][])))",
            "insert into t values (4, {'a': NULL})",
            "insert into t values (5, {'b': []})",
        ],
        [
            "select * from read_parquet('FILE') order by id",
            "select id, m['a'], m['a'][1], cardinality(m) from read_parquet('FILE') order by id",
        ],
    ))

    files.append(add_file(
        con, out_dir, "map-struct-values.parquet", "",
        "create table t(id integer, m map(varchar, struct(x integer, y varchar)))",
        [
            "insert into t values (1, {'a': {'x': 1, 'y': 'a'}})",
            "insert into t values (2, NULL)",
            "insert into t values (3, map(CAST([] AS VARCHAR[]), CAST([] AS STRUCT(x INTEGER, y VARCHAR)[])))",
            "insert into t values (4, {'a': NULL})",
            "insert into t values (5, {'b': {'x': NULL, 'y': NULL}})",
        ],
        [
            "select * from read_parquet('FILE') order by id",
            "select id, m['a'].x, m['a']['y'] from read_parquet('FILE') order by id",
        ],
    ))

    files.append(add_file(
        con, out_dir, "list-maps.parquet", "",
        "create table t(id integer, lm map(varchar, integer)[])",
        [
            "insert into t values (1, [{'a': 1}])",
            "insert into t values (2, NULL)",
            "insert into t values (3, [])",
            "insert into t values (4, [{'a': NULL}])",
            "insert into t values (5, [map(CAST([] AS VARCHAR[]), CAST([] AS INTEGER[]))])",
        ],
        [
            "select * from read_parquet('FILE') order by id",
            "select id, lm[1], lm[1]['a'], len(lm) from read_parquet('FILE') order by id",
            "select id, unnest(lm) as v from read_parquet('FILE') order by id",
        ],
    ))

    files.append(add_file(
        con, out_dir, "mixed.parquet", "",
        "create table t(id integer, flat integer, s varchar, "
        "a struct(x integer), l integer[], m map(varchar, integer))",
        [
            "insert into t values (1, 10, 'one', {'x': 1}, [1, 2], {'k': 7})",
            "insert into t values (2, 20, NULL, NULL, NULL, NULL)",
            "insert into t values (3, 30, 'three', {'x': NULL}, [], "
            "map(CAST([] AS VARCHAR[]), CAST([] AS INTEGER[])))",
            "insert into t values (4, 40, 'four', {'x': 4}, [NULL, 4], {'k': NULL})",
            "insert into t values (5, 50, 'five', {'x': 5}, [5], {'k': 50})",
        ],
        [
            "select * from read_parquet('FILE') order by id",
            "select id, flat, s, a.x, l[1], m['k'] from read_parquet('FILE') order by id",
            "select * from read_parquet('FILE') where a.x > 1 order by id",
        ],
    ))

    files.append(add_file(
        con, out_dir, "empty.parquet", "",
        "create table t(id integer, a struct(x integer), l integer[])",
        [],
        ["select * from read_parquet('FILE') order by id"],
    ))

    encoding_ddl = (
        "create table t(id integer, a struct(x integer, y varchar), "
        "l integer[], m map(varchar, integer))"
    )
    encoding_dml = [
        "insert into t values (1, {'x': 1, 'y': 'same'}, [1, 2], {'k': 7})",
        "insert into t values (2, {'x': 1, 'y': 'same'}, [1, 2], {'k': 7})",
        "insert into t values (3, {'x': 1, 'y': 'same'}, [1, 2], {'k': 7})",
        "insert into t values (4, NULL, NULL, NULL)",
        "insert into t values (5, {'x': 5, 'y': 'other'}, [5], {'k': 50})",
    ]
    encoding_queries = [
        "select * from read_parquet('FILE') order by id",
        "select id, a.x, l[1], m['k'] from read_parquet('FILE') order by id",
    ]
    files.append(add_file(
        con, out_dir, "encoding-v1-snappy.parquet",
        ", PARQUET_VERSION 'V1', COMPRESSION 'snappy'",
        encoding_ddl, encoding_dml, encoding_queries,
    ))
    files.append(add_file(
        con, out_dir, "encoding-v2-zstd.parquet",
        ", PARQUET_VERSION 'V2', COMPRESSION 'zstd'",
        encoding_ddl, encoding_dml, encoding_queries,
    ))

    doc = {
        "generated_by": "DuckDB v2.0.1 (duckdb_jdbc 2.0.1.0); regenerate with generate.py",
        "files": files,
    }
    with open(os.path.join(out_dir, "expected.json"), "w") as handle:
        json.dump(doc, handle, indent=1)
        handle.write("\n")
    print(f"wrote {len(files)} files to {out_dir}")


if __name__ == "__main__":
    main()
