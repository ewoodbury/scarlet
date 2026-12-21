package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * SQL over BINARY and UUID: a canonical uuid string literal beside a uuid column folds to
 * [[ColumnLiteral.Uuid]] at bind time, equality and IN filter on it, CAST is the identity for
 * binary/bytea and uuid only, count of a column counts non-null values, and ordering, sort, group
 * keys, join keys, and the other aggregates refuse by name.
 */
class TestSqlBinaryUuid extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val uuid1 = "00000000-0000-0000-0000-000000000001"
  private val uuid2 = "123e4567-e89b-12d3-a456-426614174000"
  private val uuid3 = "ffffffff-ffff-ffff-ffff-ffffffffffff"

  private val events: DistCollection[WideRow] = DistCollection.ofColumns(
    Vector(
      WideInput.ints("k", Array(1, 2, 3, 4)),
      WideInput.nullableBinaries(
        "b",
        Array(
          BinaryBytes(Array[Byte](1, 2, 3)),
          BinaryBytes.empty,
          BinaryBytes.empty,
          BinaryBytes(Array[Byte](-1, 0)),
        ),
        Array(true, true, false, true),
      ),
      WideInput.nullableUuids(
        "u",
        Array(
          UuidRule.parse(uuid1)._1,
          UuidRule.parse(uuid2)._1,
          UuidRule.parse(uuid3)._1,
          0L,
        ),
        Array(
          UuidRule.parse(uuid1)._2,
          UuidRule.parse(uuid2)._2,
          UuidRule.parse(uuid3)._2,
          0L,
        ),
        Array(true, true, true, false),
      ),
    ),
    1,
  )

  private val pairs: DistCollection[WideRow] = DistCollection.ofColumns(
    Vector(
      WideInput.ints("kk", Array(10, 20)),
      WideInput.uuids(
        "uu",
        Array(UuidRule.parse(uuid2)._1, UuidRule.parse(uuid1)._1),
        Array(UuidRule.parse(uuid2)._2, UuidRule.parse(uuid1)._2),
      ),
      WideInput.binaries(
        "bb",
        Array(BinaryBytes(Array[Byte](9)), BinaryBytes(Array[Byte](1, 2, 3))),
      ),
    ),
    1,
  )

  private val tables: Map[String, DistCollection[WideRow]] =
    Map("events" -> events, "pairs" -> pairs)

  "a uuid literal" should "match by equality, inequality, and IN" in {
    samePaths(
      s"select k from events where u = '$uuid1' order by k",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(1)))
    samePaths(
      "select k from events where u = '123E4567-E89B-12D3-A456-426614174000' order by k",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(2)))
    samePaths(
      s"select k from events where u <> '$uuid2' order by k",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(3)))
    samePaths(
      s"select k from events where u in ('$uuid1', '$uuid3') order by k",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(3)))
    samePaths(
      s"select k from events where u in ('$uuid1', null) order by k",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(1)))
    samePaths(
      s"select k from events where (u = '$uuid1' or k = 2) order by k",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)))
  }

  "a malformed uuid literal" should "name its text at bind time" in {
    refused(
      "select k from events where u = 'not-a-uuid' order by k",
      "not a canonical UUID text",
      tables,
    )
    refused(
      "select k from events where u = '00000000000000000000000000000001' order by k",
      "not a canonical UUID text",
      tables,
    )
    refused(
      "select k from events where u in ('not-a-uuid') order by k",
      "not a canonical UUID text",
      tables,
    )
  }

  "ordering a uuid or binary" should "refuse by name" in {
    refused(
      s"select k from events where u > '$uuid1' order by k",
      "Gt on Uuid is not supported",
      tables,
    )
    refused(
      "select k from events where u = 1 order by k",
      "Uuid is not supported",
      tables,
    )
    refused(
      "select k from events where u between '00000000-0000-0000-0000-000000000000' and " +
        s"'$uuid3' order by k",
      "between on Uuid is not supported",
      tables,
    )
  }

  "binary and uuid CAST" should "be the identity only" in {
    val uuids = UuidRule.parse(uuid1)
    val u2 = UuidRule.parse(uuid2)
    val u3 = UuidRule.parse(uuid3)
    samePaths("select k, cast(u as uuid) as same from events order by k", tables)._1 shouldBe List(
      Vector(Cell.Int32(1), Cell.Uuid(uuids._1, uuids._2)),
      Vector(Cell.Int32(2), Cell.Uuid(u2._1, u2._2)),
      Vector(Cell.Int32(3), Cell.Uuid(u3._1, u3._2)),
      Vector(Cell.Int32(4), Cell.Null),
    )
    val third = BinaryBytes(Array[Byte](1, 2, 3))
    val fourth = BinaryBytes(Array[Byte](-1, 0))
    samePaths(
      "select k, cast(b as binary) as same from events order by k",
      tables,
    )._1 shouldBe List(
      Vector(Cell.Int32(1), Cell.Binary(third)),
      Vector(Cell.Int32(2), Cell.Binary(BinaryBytes.empty)),
      Vector(Cell.Int32(3), Cell.Null),
      Vector(Cell.Int32(4), Cell.Binary(fourth)),
    )
    samePaths(
      "select k, cast(b as bytea) as same from events order by k",
      tables,
    )._1 shouldBe List(
      Vector(Cell.Int32(1), Cell.Binary(third)),
      Vector(Cell.Int32(2), Cell.Binary(BinaryBytes.empty)),
      Vector(Cell.Int32(3), Cell.Null),
      Vector(Cell.Int32(4), Cell.Binary(fourth)),
    )
    refused(
      "select k, cast(b as varchar) as txt from events order by k",
      "CastExpression is not supported",
      tables,
    )
    refused(
      "select k, cast(u as varchar) as txt from events order by k",
      "CastExpression is not supported",
      tables,
    )
    refused(
      "select k, cast(k as binary) as x from events order by k",
      "CastExpression is not supported",
      tables,
    )
    refused(
      s"select k, cast('$uuid1' as uuid) as x from events order by k",
      "CastExpression is not supported",
      tables,
    )
  }

  "count" should "count present binary and uuid values in a scalar and a group" in {
    scalarValue("select count(b) as c from events", tables) shouldBe 3L
    scalarValue("select count(u) as c from events", tables) shouldBe 3L
    samePaths(
      "select k, count(b) as cb, count(u) as cu from events group by k order by k",
      tables,
    )._1 shouldBe List(
      Vector(Cell.Int32(1), Cell.Int64(1L), Cell.Int64(1L)),
      Vector(Cell.Int32(2), Cell.Int64(1L), Cell.Int64(1L)),
      Vector(Cell.Int32(3), Cell.Int64(0L), Cell.Int64(1L)),
      Vector(Cell.Int32(4), Cell.Int64(1L), Cell.Int64(0L)),
    )
    samePaths(
      "select k, count(u) as c from events group by k having count(u) >= 1 order by k",
      tables,
    )._1 shouldBe List(
      Vector(Cell.Int32(1), Cell.Int64(1L)),
      Vector(Cell.Int32(2), Cell.Int64(1L)),
      Vector(Cell.Int32(3), Cell.Int64(1L)),
    )
  }

  "other aggregates, sort, group keys, and join keys" should "refuse by name" in {
    refused("select sum(b) as s from events", "sum of Binary is not supported", tables)
    refused("select sum(u) as s from events", "sum of Uuid is not supported", tables)
    refused("select min(b) as m from events", "min of Binary is not supported", tables)
    refused("select max(u) as m from events", "max of Uuid is not supported", tables)
    refused(
      "select count(distinct b) as c from events",
      "distinct of Binary is not supported",
      tables,
    )
    refused(
      "select count(distinct u) as c from events",
      "distinct of Uuid is not supported",
      tables,
    )
    refused(
      "select b, count(*) as c from events group by b",
      "group key Binary is not supported",
      tables,
    )
    refused(
      "select u, count(*) as c from events group by u",
      "group key Uuid is not supported",
      tables,
    )
    refused(
      "select k from events order by b",
      "sort by Binary is not supported",
      tables,
    )
    refused(
      "select k from events order by u",
      "sort by Uuid is not supported",
      tables,
    )
    refused(
      "select a.k as x, p.kk as y from events a join pairs p on a.u = p.uu",
      "found Uuid and Uuid",
      tables,
    )
    refused(
      "select a.k as x, p.kk as y from events a join pairs p on a.b = p.bb",
      "found Binary and Binary",
      tables,
    )
  }

  private def scalarValue(
      sql: String,
      input: Map[String, DistCollection[WideRow]],
  ): Long =
    Sql.run(sql, input) match
      case SqlResult.Value(value, _) => value
      case SqlResult.Rows(_) => fail("expected a scalar")

end TestSqlBinaryUuid
