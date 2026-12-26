package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/** A reordered multi-way inner join returns the written columns and rows. */
class TestJoinChain extends AnyFlatSpec with Matchers:

  private def ints(row: Row): Vector[Int] = row.cells.collect { case Cell.Int32(value) => value }

  "a three-way inner join" should "keep the written output after a post-filter reorder" in {
    val a = DatasetPlans.ofColumns(
      Vector(WideInput.ints("n", Array(1, 2, 3)), WideInput.ints("m", Array(10, 20, 30))),
      1,
    )
    val b = DatasetPlans.ofColumns(
      Vector(WideInput.ints("n", Array(1, 2)), WideInput.ints("p", Array(100, 200))),
      1,
    )
    val c = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("p", Array(100, 200, 999)),
        WideInput.ints("q", Array(1000, 2000, 9999)),
      ),
      1,
    )
    // A join B on n, then C on B's p column (index 2 of the joined output).
    val joined = a.joinColumns(b, 0, 0).joinColumns(c, 2, 0)
    val rows = joined.collect().toVector.sortBy(row => ints(row).headOption)
    rows.map(ints) shouldBe Vector(
      Vector(1, 10, 100, 1000),
      Vector(2, 20, 200, 2000),
    )
    rows.headOption.flatMap(_.fields.headOption.map(_.name)) shouldBe Some("n")
  }

  it should "keep the written output when a larger leaf joins a smaller accumulated side" in {
    val a = DatasetPlans.ofColumns(
      Vector(WideInput.ints("n", Array(1, 2, 3)), WideInput.ints("m", Array(10, 20, 30))),
      1,
    )
    val b = DatasetPlans.ofColumns(
      Vector(WideInput.ints("n", Array(1, 2)), WideInput.ints("p", Array(100, 200))),
      1,
    )
    val c = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("p", Array(100, 200, 999)),
        WideInput.ints("q", Array(1000, 2000, 9999)),
      ),
      1,
    )
    val d = DatasetPlans.ofColumns(
      Vector(WideInput.ints("q", Array(1000, 2000)), WideInput.ints("r", Array(7, 8))),
      1,
    )
    // A join B on n, then C on p (index 2), then D on q (index 3). B and D are the smallest
    // leaves, so the chain starts at B and joins the larger A next: the build side must stay
    // the smaller side, with the output projected back to written order.
    val joined = a.joinColumns(b, 0, 0).joinColumns(c, 2, 0).joinColumns(d, 3, 0)
    val rows = joined.collect().toVector.sortBy(row => ints(row).headOption)
    rows.map(ints) shouldBe Vector(
      Vector(1, 10, 100, 1000, 7),
      Vector(2, 20, 200, 2000, 8),
    )
    rows.headOption.map(_.fields.map(_.name)) shouldBe Some(
      Vector("n", "m", "p", "q", "r"),
    )
  }

  it should "keep a filter between joins when the chain is reordered" in {
    val a = DatasetPlans.ofColumns(
      Vector(WideInput.ints("n", Array(1, 2, 3)), WideInput.ints("m", Array(10, 20, 30))),
      1,
    )
    val b = DatasetPlans.ofColumns(
      Vector(WideInput.ints("n", Array(1, 2)), WideInput.ints("p", Array(100, 200))),
      1,
    )
    val c = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("p", Array(100, 200, 999)),
        WideInput.ints("q", Array(1000, 2000, 9999)),
      ),
      1,
    )
    // Filter the A-B join on m > 15 before joining C: the residual must survive reordering.
    val filtered = a
      .joinColumns(b, 0, 0)
      .filterColumn(
        1,
        ColumnCompare(CompareOp.Gt, ColumnLiteral.Int32(15)),
      )
    val rows = filtered.joinColumns(c, 2, 0).collect().toVector.sortBy(row => ints(row).headOption)
    rows.map(ints) shouldBe Vector(Vector(2, 20, 200, 2000))
  }

  "JoinChain.chainJoin" should "join a selectively filtered leaf first" in {
    def scanOp(fields: Vector[ColumnField], rows: Int): PhysicalOp =
      val inputs = fields.map(field => WideInput.ints(field.name, Array.tabulate(rows)(identity)))
      PhysicalOp.Scan(PhysicalOp.Kind.Columns, Seq(Partition(WideColumns(inputs))))
    def physical(
        rel: Rel,
        sources: Vector[Plan[?]],
    ): (Option[PhysicalOp], Vector[Plan[?]]) =
      rel match
        case Rel.Scan(schema, _) =>
          val fields = schema.fields
          val rows = fields.headOption.map(_.name).getOrElse("") match
            case "k" => 100
            case "p" => 100
            case _ => 1000
          (Some(scanOp(fields, rows)), sources)
        case Rel.Filter(input, column, compare) =>
          physical(input, sources) match
            case (Some(op), rest) => (Some(PhysicalOp.WideFilter(op, column, compare)), rest)
            case other => other
        case _ => (None, sources)
    val fact = Rel.Scan(
      Schema(Vector(ColumnField("k", ColumnKind.Int32), ColumnField("v", ColumnKind.Int32))),
    )
    val dim = Rel.Scan(
      Schema(Vector(ColumnField("k", ColumnKind.Int32), ColumnField("p", ColumnKind.Int32))),
    )
    val filtered = Rel.Filter(
      Rel.Scan(
        Schema(Vector(ColumnField("p", ColumnKind.Int32), ColumnField("q", ColumnKind.Int32))),
      ),
      1,
      ColumnCompare(CompareOp.Eq, ColumnLiteral.Int32(1)),
    )
    val written: Rel.Join = Rel.Join(
      Rel.Join(fact, dim, JoinKey(0), JoinKey(0), None, false),
      filtered,
      JoinKey(2),
      JoinKey(0),
      None,
      false,
    )
    val joined = JoinChain.chainJoin(written, Vector.empty, physical).flatMap(_._1)
    def unwrap(op: PhysicalOp): PhysicalOp = op match
      case PhysicalOp.WideProject(child, _, _) => unwrap(child)
      case other => other
    def containsFilter(op: PhysicalOp): Boolean = op match
      case PhysicalOp.WideFilter(_, _, _) => true
      case PhysicalOp.WideJoin(left, right, _, _, _) =>
        containsFilter(left) || containsFilter(right)
      case PhysicalOp.WideProject(child, _, _) => containsFilter(child)
      case _ => false
    joined.map(unwrap) match
      case Some(PhysicalOp.WideJoin(inner, _, _, _, _)) =>
        // The innermost join must be the filtered leaf joined to a dimension, not fact+dim.
        inner match
          case _: PhysicalOp.WideJoin => containsFilter(inner) shouldBe true
          case _ => fail(s"expected a reordered inner join, got $inner")
      case other => fail(s"expected a WideJoin, got $other")
  }

  "JoinChain.chainJoin" should "not reorder two unfiltered leaves through a low-cardinality edge" in {
    def scanOp(fields: Vector[ColumnField], rows: Int): PhysicalOp =
      val inputs = fields.map(field => WideInput.ints(field.name, Array.tabulate(rows)(identity)))
      PhysicalOp.Scan(PhysicalOp.Kind.Columns, Seq(Partition(WideColumns(inputs))))
    def physical(
        rel: Rel,
        sources: Vector[Plan[?]],
    ): (Option[PhysicalOp], Vector[Plan[?]]) =
      rel match
        case Rel.Scan(schema, _) =>
          val fields = schema.fields
          val rows = fields.lift(1).map(_.name).getOrElse("") match
            case "v" => 1000
            case "s" => 100
            case _ => 10
          (Some(scanOp(fields, rows)), sources)
        case _ => (None, sources)
    val fact = Rel.Scan(
      Schema(Vector(ColumnField("k", ColumnKind.Int32), ColumnField("v", ColumnKind.Int32))),
    )
    val supplier = Rel.Scan(
      Schema(Vector(ColumnField("k", ColumnKind.Int32), ColumnField("s", ColumnKind.Int32))),
    )
    val dim = Rel.Scan(
      Schema(Vector(ColumnField("k", ColumnKind.Int32), ColumnField("d", ColumnKind.Int32))),
    )
    // Written order joins fact to supplier on k, then dim on k. Neither fact nor supplier is
    // filtered, so the fact-supplier edge is many-to-many and must not be estimated as
    // shrinking; the written order must be kept.
    val written: Rel.Join = Rel.Join(
      Rel.Join(fact, supplier, JoinKey(0), JoinKey(0), None, false),
      dim,
      JoinKey(0),
      JoinKey(0),
      None,
      false,
    )
    val joined = JoinChain.chainJoin(written, Vector.empty, physical).flatMap(_._1)
    def unwrap(op: PhysicalOp): PhysicalOp = op match
      case PhysicalOp.WideProject(child, _, _) => unwrap(child)
      case other => other
    def secondField(op: PhysicalOp): Option[String] = unwrap(op) match
      case PhysicalOp.Scan(_, Seq(partition)) =>
        partition.data match
          case columns: WideColumns => columns.fields.lift(1).map(_.name)
          case _ => None
      case _ => None
    joined.map(unwrap) match
      case Some(PhysicalOp.WideJoin(inner, right, _, _, _)) =>
        inner match
          case PhysicalOp.WideJoin(_, innerRight, _, _, _) =>
            secondField(innerRight) shouldBe Some("s")
            secondField(right) shouldBe Some("d")
          case _ => fail(s"expected the written inner join, got $inner")
      case other => fail(s"expected a WideJoin, got $other")
  }

  "JoinCost.estimatedRows" should "not charge equality selectivity for a boolean flag filter" in {
    val table = WideColumns(Vector(WideInput.ints("n", Array(1, 2, 3, 4))))
    val scan = PhysicalOp.Scan(PhysicalOp.Kind.Columns, Seq(Partition(table)))
    val flagged = PhysicalOp.WideFilter(
      scan,
      0,
      ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)),
    )
    JoinCost.estimatedRows(flagged) shouldBe Some(4L)
    val equality = PhysicalOp.WideFilter(
      scan,
      0,
      ColumnCompare(CompareOp.Eq, ColumnLiteral.Int32(2)),
    )
    JoinCost.estimatedRows(equality) shouldBe Some(1L)
  }
