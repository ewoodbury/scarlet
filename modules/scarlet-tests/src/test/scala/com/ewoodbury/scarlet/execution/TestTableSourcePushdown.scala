package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicReference

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Pins the projection pushdown across SQL shapes over a wide [[TableSource]]: select subsets,
 * filters, grouping, joins, ordering, limits, and the narrowest-column count(*) path.
 */
class TestTableSourcePushdown extends AnyFlatSpec with Matchers:

  ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("a", ColumnKind.Int32),
    ColumnField("b", ColumnKind.Utf8),
    ColumnField("c", ColumnKind.Int32),
    ColumnField("d", ColumnKind.Int64),
  )

  "scan projection pushdown" should "name only the columns each SQL shape reads" in {
    val seen = new AtomicReference[Option[Seq[String]]](None)
    val source = wideSource(seen)
    val tables = Map("t" -> Dataset.fromSource(source))

    Sql.explain("select b from t where a > 1", tables) should
      include("projection: a, b")
    Sql.explain("select b from t order by a", tables) should
      include("projection: a, b")
    Sql.explain("select b from t limit 2", tables) should include("projection: b")
    Sql.explain("select c, count(*) as n from t group by c", tables) should
      include("projection: c")
    Sql.explain("select c, sum(a) as total from t group by c", tables) should
      include("projection: a, c")
  }

  it should "split join output columns back to each side and keep the keys" in {
    val left = new AtomicReference[Option[Seq[String]]](None)
    val right = new AtomicReference[Option[Seq[String]]](None)
    val explained = Sql.explain(
      "select x.b, y.c from t as x join u as y on x.a = y.a",
      Map(
        "t" -> Dataset.fromSource(wideSource(left)),
        "u" -> Dataset.fromSource(wideSource(right)),
      ),
    )
    explained should include("projection: a, b")
    explained should include("projection: a, c")
  }

  it should "push predicates into both sides of an inner join" in {
    val left = new AtomicReference[Option[TablePredicate]](None)
    val right = new AtomicReference[Option[TablePredicate]](None)
    val explained = Sql.explain(
      "select x.b, y.c from t as x join u as y on x.a = y.a where x.c > 10 and y.c < 30",
      Map(
        "t" -> Dataset.fromSource(predicateSource(left)),
        "u" -> Dataset.fromSource(predicateSource(right)),
      ),
    )
    explained should include("predicates: c > 10")
    explained should include("predicates: c < 30")
    Sql.run(
      "select x.b, y.c from t as x join u as y on x.a = y.a where x.c > 10 and y.c < 30",
      Map(
        "t" -> Dataset.fromSource(predicateSource(left)),
        "u" -> Dataset.fromSource(predicateSource(right)),
      ),
    ) match
      case QueryResult.Rows(rows) =>
        rows.collect().map(_.cells) shouldBe Vector(Vector(Cell.Utf8("v2"), Cell.Int32(20)))
      case other => fail(s"expected rows, got $other")
    def contains(predicate: Option[TablePredicate], wanted: TablePredicate): Boolean =
      predicate match
        case Some(found) =>
          found == wanted || (found match
            case TablePredicate.And(left, right) =>
              contains(Some(left), wanted) || contains(Some(right), wanted)
            case _ => false)
        case None => false
    contains(
      left.get(),
      TablePredicate.Compare("c", TableCompareOp.Gt, Cell.Int32(10)),
    ) shouldBe true
    contains(
      right.get(),
      TablePredicate.Compare("c", TableCompareOp.Lt, Cell.Int32(30)),
    ) shouldBe true
  }

  private def predicateSource(seen: AtomicReference[Option[TablePredicate]]): TableSource =
    new TableSource:
      val schema: Vector[ColumnField] = TestTableSourcePushdown.this.schema

      override def scan(
          projection: Option[Seq[String]],
          limit: Option[Long],
          predicate: Option[TablePredicate],
      ): ColumnarCursor =
        val _ = seen.set(predicate)
        scan(projection, limit)

      def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
        val names = projection.map(_.toVector).getOrElse(schema.map(_.name))
        val ids = (1 to 3).toArray
        val columns = names.map {
          case "a" => Column.int32("a", ids)
          case "b" => Column.utf8("b", ids.map(id => s"v$id"))
          case "c" => Column.int32("c", ids.map(_ * 10))
          case "d" => Column.int64("d", ids.map(_.toLong * 100L))
          case other => throw new IllegalArgumentException(s"column $other is not in the table")
        }
        ColumnarCursor.of(Vector(Column.batch(columns)))

  it should "push a narrowest single column for count(*) and its filter column" in {
    val countSeen = new AtomicReference[Option[Seq[String]]](None)
    val countSource = wideSource(countSeen)
    Sql.run("select count(*) from t", Map("t" -> Dataset.fromSource(countSource))) match
      case QueryResult.Value(value, _) => value shouldBe 3L
      case QueryResult.Rows(_) => fail("expected a scalar count")
    countSeen.get() shouldBe Some(Seq("a"))

    val filteredSeen = new AtomicReference[Option[Seq[String]]](None)
    val filteredSource = wideSource(filteredSeen)
    Sql.run(
      "select count(*) from t where c > 10",
      Map("t" -> Dataset.fromSource(filteredSource)),
    ) match
      case QueryResult.Value(value, _) => value shouldBe 2L
      case QueryResult.Rows(_) => fail("expected a scalar count")
    filteredSeen.get() shouldBe Some(Seq("c"))
  }

  it should "keep every column under distinct and union distinct" in {
    val seen = new AtomicReference[Option[Seq[String]]](None)
    val source = pairSource(seen)
    val tables = Map("t" -> Dataset.fromSource(source))
    def firsts(sql: String): Vector[Int] =
      Sql.run(sql, tables) match
        case QueryResult.Rows(rows) =>
          rows.collect().toVector.map {
            case Row(_, Vector(Cell.Int32(a), _)) => a
            case Row(_, Vector(Cell.Int32(a))) => a
            case other => fail(s"unexpected row $other")
          }
        case QueryResult.Value(value, _) => fail(s"expected rows, got $value")
    firsts("select distinct a, b from t").sorted shouldBe Vector(1, 1, 2)
    firsts("select a from (select distinct a, b from t) s").sorted shouldBe Vector(1, 1, 2)
    firsts("select a from (select a, b from t union select a, b from t) s").sorted shouldBe
      Vector(1, 1, 2)
    Sql.explain("select a from (select distinct a, b from t) s", tables) should
      include("projection: none")
  }

  private def pairSource(seen: AtomicReference[Option[Seq[String]]]): TableSource =
    new TableSource:
      val schema: Vector[ColumnField] = Vector(
        ColumnField("a", ColumnKind.Int32),
        ColumnField("b", ColumnKind.Int32),
      )

      def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
        val _ = seen.set(projection)
        val _ = limit
        val rows = Vector((1, 10), (1, 20), (2, 30))
        val columns = projection match
          case None =>
            Vector(
              Column.int32("a", rows.map(_._1).toArray),
              Column.int32("b", rows.map(_._2).toArray),
            )
          case Some(names) =>
            names.toVector.map {
              case "a" => Column.int32("a", rows.map(_._1).toArray)
              case "b" => Column.int32("b", rows.map(_._2).toArray)
              case other =>
                throw new IllegalArgumentException(s"column $other is not in the table")
            }
        ColumnarCursor.of(Vector(Column.batch(columns)))

  private def wideSource(seen: AtomicReference[Option[Seq[String]]]): TableSource =
    new TableSource:
      val schema: Vector[ColumnField] = TestTableSourcePushdown.this.schema

      def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
        val _ = seen.set(projection)
        val names = projection.map(_.toVector).getOrElse(schema.map(_.name))
        val rows = limit match
          case Some(cap) if cap < 3L => cap.toInt
          case _ => 3
        val ids = (1 to rows).toArray
        val columns = names.map {
          case "a" => Column.int32("a", ids)
          case "b" => Column.utf8("b", ids.map(id => s"v$id"))
          case "c" => Column.int32("c", ids.map(_ * 10))
          case "d" => Column.int64("d", ids.map(_.toLong * 100L))
          case other => throw new IllegalArgumentException(s"column $other is not in the table")
        }
        ColumnarCursor.of(Vector(Column.batch(columns)))
