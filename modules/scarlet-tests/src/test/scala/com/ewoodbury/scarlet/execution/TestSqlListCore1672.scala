package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1672: LIST values in SQL, list literals, list_value/list_pack, and casts to and from
 * lists. Each query runs on the columnar path, with the row engine, and against DuckDB. The parser
 * cases come from `cast/string_to_list_cast.test`, `string_to_list_escapes.test`,
 * `string_to_list_roundtrip.test`, `array_to_varchar_quoting.test`, and the list case and
 * list_value DuckDB files.
 */
final class TestSqlListCore1672 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val listTexts = Vector(
    "[hello, world]",
    "[hello\\ world, world]",
    "[\"hello\\ world\", world]",
    "[hello\\,world, test]",
    "[\"hello\\,world\", test]",
    "[\"hello, world\"]",
    "[\"NULL\", NULL, 'null', NuLl]",
    "[quote\\'in\\'string, test]",
    "[hello\\\"quoted\\\"text, more]",
    "[\"escaped\\\\backslash\", test]",
    "[escaped\\\\backslash, test]",
    "[\"backslash at end\\\\\", \"\\\\\"]",
    "[[1,2],[3]]",
    "[[1, 2], [], NULL, [NULL], [4, NULL]]",
    "[]",
    "[\"\"]",
    "[\" \"]",
    "[\"\\\\\"]",
    "[\"\\\"\"]",
    "[\\,]",
    "[\",\"]",
    "[nested[brackets], test]",
    "[ 1 , 2 ]",
    "[a,,b]",
    "[1,]",
    "[NULL, , NULL]",
    "[hello\\,world, test]",
    "[[1,2],[3]]",
    "[    [ \"   hello\"]  ,[\"            world\"        ],[ \"!        \"           ]      ]",
    "[[1, 2], [], [\t], [  ]]",
    "[nested\"[\"bracket, test]",
    "[\"mix\\ of\\ special\\,\"chars]",
    "[mix\\ of\\ special\\,chars]",
    "[\"ends with space \", \"trailing space \"]",
    "[\" space at start\", \" leading space\"]",
    "[\"\\\"quote at start\", \"\\\"leading quote\"]",
  )

  private def tables =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("i", Array(1, 2, 3)),
          WideInput.strings("s", Array("a", "b", "c")),
        ),
        1,
      ),
      "u" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("i", Array(1, 2, 3)),
          WideInput.strings("s", Array("[1,2]", "[NULL, 3]", "[]")),
        ),
        1,
      ),
      "p" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("i", Array.tabulate(listTexts.size)(_ + 1)),
          WideInput.strings("s", listTexts.toArray),
        ),
        1,
      ),
    )

  private def agree(sql: String): Unit =
    val _ = duckPaths(sql, tables)

  private val literals = Vector(
    "select [1, 2, 3] from t order by i",
    "select [] from t order by i",
    "select ARRAY[1, 2] from t where i = 1",
    "select [1, null, 3] from t where i = 1",
    "select [NULL] from t where i = 1",
    "select [1, 2.5] from t where i = 1",
    "select [1, 2.5::DECIMAL(4,1)] from t where i = 1",
    "select [1, 2::BIGINT] from t where i = 1",
    "select [1::BIGINT, 2.5] from t where i = 1",
    "select [[1, 2], [3]] from t where i = 1",
    "select [[1], NULL] from t where i = 1",
    "select [NULL, [1]] from t where i = 1",
    "select [NULL, []] from t where i = 1",
    "select [[], [1]] from t where i = 1",
    "select list_value() from t where i = 1",
    "select list_pack(1, 2) from t where i = 1",
    "select list_value(1, null, 2) from t where i = 1",
    "select list_value(NULL, NULL) from t where i = 1",
    "select list_value(NULL::INT, NULL::INT) from t where i = 1",
    "select list_value(NULL::INT[], [1]) from t where i = 1",
    "select list_value([], [1]) from t where i = 1",
    "select list_value(i, i + 1) from t order by i",
    "select list_value(i, null, i + 1) from t order by i",
    "select list_value([i], [i + 1]) from t order by i",
    "select [i, i + 1] from t order by i",
    "select [i % 2 = 0, null] from t order by i",
    "select [1,2,3][2] from t where i = 1",
    "select [1,2,3][0] from t where i = 1",
    "select [1,2,3][-1] from t where i = 1",
    "select [1,2,3][4] from t where i = 1",
    "select [1, 2, 3][i] from t order by i",
    "select [[1], [2, 3]][2][1] from t where i = 1",
    "select list_value(i)[1] from t order by i",
    "select len([1,2,3]) from t where i = 1",
    "select list_contains([1,2,3], 2) from t where i = 1",
  )

  private val casts = Vector(
    "select [1, 2, 3]::varchar from t order by i",
    "select ['a','b']::varchar from t where i = 1",
    "select ['a,b','x\"y']::varchar from t where i = 1",
    "select ['NULL', NULL]::varchar from t where i = 1",
    "select [[1,2],[3]]::varchar from t where i = 1",
    "select [['a b',''],[ '[x]', NULL]]::varchar from t where i = 1",
    "select [1, NULL]::int[]::varchar from t where i = 1",
    "select [true, false]::varchar from t where i = 1",
    "select [1,2]::int[] from t where i = 1",
    "select []::INT[] from t where i = 1",
    "select []::VARCHAR[]::VARCHAR from t where i = 1",
    "select CAST(NULL AS INT[]) from t where i = 1",
    "select NULL::INT[]::VARCHAR from t where i = 1",
    "select '[8,7,6]'::INT[] from t where i = 1",
    "select '[]'::INT[] from t where i = 1",
    "select '[NULL]'::INT[] from t where i = 1",
    "select '[1, NULL, 3]'::INT[] from t where i = 1",
    "select ' [1, 2] '::INT[] from t where i = 1",
    "select '[NULL]'::INT[][] from t where i = 1",
    "select '[[12,13,14], [8, 9], NULL, [2, 1]]'::INT[][] from t where i = 1",
    "select '[1,2]'::INT[]::VARCHAR from t where i = 1",
    "select list_value()::VARCHAR from t where i = 1",
    "select '[[1,2],[3]]'::INT[][] from t where i = 1",
    "select '[[1,2],[3]]'::INT[][]::VARCHAR from t where i = 1",
    "select '[[1,2]]'::VARCHAR[] from t where i = 1",
    "select '[[1, 2], [3]]'::VARCHAR[] from t where i = 1",
    "select '[NULL, , NULL]'::VARCHAR[] from t where i = 1",
    "select '[a,,b]'::VARCHAR[] from t where i = 1",
    "select '[ 1 , 2 ]'::INT[] from t where i = 1",
    "select '[nested[brackets], test]'::VARCHAR[] from t where i = 1",
    "select s::INT[] from u order by i",
    "select try_cast(s as INT[]) from u order by i",
    "select try_cast('[1,x,3]' as INT[]) from t where i = 1",
    "select try_cast('[bad' as INT[]) from t where i = 1",
    "select try_cast('[[1,2],[x,4]]' as INT[][]) from t where i = 1",
    "select try_cast('[1,[2]]' as INT[][]) from t where i = 1",
    "select ['1','2']::INT[] from t where i = 1",
    "select [1,2]::BIGINT[] from t where i = 1",
    "select [1,2.5]::DOUBLE[] from t where i = 1",
    "select [1,2]::DECIMAL(10,2)[] from t where i = 1",
    "select [1, 2::FLOAT] from t where i = 1",
    "select [1::BIGINT, 2.5]::DOUBLE[] from t where i = 1",
    "select cast('[[True,False], [true], [FALSE], [false, true]]' as BOOL[][]) from t where i = 1",
    "select cast('[2020-01-01, 2020-01-02]' as DATE[]) from t where i = 1",
    "select cast('[03:04:05, null]' as TIME[]) from t where i = 1",
    "select cast('[1.25, 2.50]' as DECIMAL(5,2)[]) from t where i = 1",
    "select [date '2020-01-01', date '2020-01-02'] from t where i = 1",
    "select cast([date '2020-01-01', date '2020-01-02'] as VARCHAR) from t where i = 1",
    "select [timestamp '2020-01-02 03:04:05', null] from t where i = 1",
    "select case when i = 1 then [1] else [2] end from t order by i",
    "select case when i = 1 then [i] else [-i] end from t order by i",
    "select case when i = 1 then [1] else null end from t order by i",
    "select case when i = 1 then null else [i] end from t order by i",
    "select coalesce([1], [2]) from t where i = 1",
    "select coalesce([i], [i + 1]) from t order by i",
    "select coalesce(null, [i]) from t order by i",
    "select nullif([i], null) from t order by i",
    "select nullif(null, [i]) from t order by i",
    "select [1,2] is null from t where i = 1",
  )

  "list literals, list_value, and list casts" should "agree with DuckDB on both paths" in {
    literals.foreach(agree)
    casts.foreach(agree)
    (1 to listTexts.size).foreach(id => agree(s"select s::VARCHAR[] from p where i = $id"))
    agree("select try_cast(s as INT[]) from p order by i")
  }

  it should "refuse mixed element types, fixed-size arrays, and whole-list compare by name" in {
    refused(
      "select [1, 'a'] from t where i = 1",
      "list elements must share one type",
      tables,
    )
    refused(
      "select [1, 2]::INT[2] from t where i = 1",
      "a fixed-size array type is not supported",
      tables,
    )
    refused(
      "select [1, 2] = [1, 2] from t where i = 1",
      "Compare of List",
      tables,
    )
    refusedAtCollect(
      "select '[1,2'::INT[] from t where i = 1",
      "can't be cast to a list",
      tables,
    )
    refusedAtCollect(
      "select '[1,[2]]'::INT[][] from t where i = 1",
      "can't be cast to the destination type",
      tables,
    )
    refused(
      "select [1, 2, 3][1:2:0] from t where i = 1",
      "a slice step of 0",
      tables,
    )
  }
