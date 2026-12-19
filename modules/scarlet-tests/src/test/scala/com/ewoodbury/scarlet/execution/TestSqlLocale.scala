package com.ewoodbury.scarlet.execution

import java.util.Locale

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.{Cell, WideRow}
import com.ewoodbury.scarlet.execution.SqlFixtures.ints

/**
 * SQL keywords, aggregate names, window names, and column identifiers with ASCII `I` must fold
 * with `Locale.ROOT` rather than the JVM default locale (under `tr-TR`, `"I".toLowerCase` produces
 * dotless `ı`).
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals"))
class TestSqlLocale extends AnyFlatSpec with SqlBatch with SqlFixtureCheck:

  private def withTurkishLocale[A](body: => A): A =
    val previous = Locale.getDefault
    Locale.setDefault(Locale.forLanguageTag("tr-TR"))
    try body
    finally Locale.setDefault(previous)

  "SQL planning under Turkish locale" should "handle uppercase MIN and MAX aggregates" in {
    withTurkishLocale {
      same("SELECT MIN(id), MAX(id) FROM ids", List(Vector(Cell.Int32(1), Cell.Int32(8))))
    }
  }

  it should "handle FETCH FIRST ... ROWS ONLY and reject WITH TIES" in {
    withTurkishLocale {
      same("SELECT id FROM ids ORDER BY id FETCH FIRST 3 ROWS ONLY", ints(1, 2, 3))
      refused("SELECT id FROM ids ORDER BY id FETCH FIRST 3 ROWS WITH TIES", "Fetch", tables)
    }
  }

  it should "handle named windows whose name contains uppercase I" in {
    withTurkishLocale {
      val sql =
        "SELECT id, ROW_NUMBER() OVER WIN AS rn FROM ids WINDOW win AS (ORDER BY id) ORDER BY id FETCH FIRST 3 ROWS ONLY"
      same(
        sql,
        List(
          Vector(Cell.Int32(1), Cell.Int64(1L)),
          Vector(Cell.Int32(2), Cell.Int64(2L)),
          Vector(Cell.Int32(3), Cell.Int64(3L)),
        ),
      )
    }
  }

  it should "handle qualified column lookups with uppercase I in comma-join OR predicates" in {
    withTurkishLocale {
      val sql =
        "SELECT A.ID FROM ids A, ids B WHERE (A.ID = B.ID AND A.ID <= 2) OR (a.id = b.id AND A.ID = 3) ORDER BY A.ID"
      same(sql, ints(1, 2, 3))
    }
  }

  protected def tables: Map[String, DistCollection[WideRow]] =
    Map("ids" -> SqlTables.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8)))
