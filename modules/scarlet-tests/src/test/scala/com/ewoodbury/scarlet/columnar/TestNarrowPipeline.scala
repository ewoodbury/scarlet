package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.columnar.internal.NarrowPipeline.Step
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * The chunked narrow pass against a row-at-a-time reference: nulls, three-valued logic, divide by
 * zero on exactly the rows reached, null slots stored as 0, chunk edges, and row ranges.
 */
@SuppressWarnings(
  Array("org.wartremover.warts.SeqApply", "org.wartremover.warts.IterableOps"),
)
class TestNarrowPipeline extends AnyFlatSpec with Matchers:

  private val rows = 10_003 // more than two chunks, with a ragged tail

  private def table: WideColumns =
    val random = new scala.util.Random(7)
    val k = Array.fill(rows)(random.nextInt(2001) - 1000)
    val v = Array.tabulate(rows)(_ => random.nextInt(7) - 3)
    val kPresent = Array.tabulate(rows)(row => row % 11 != 0)
    val vPresent = Array.tabulate(rows)(row => row % 13 != 0)
    val b = Array.tabulate(rows)(row => row % 3 == 0)
    val bPresent = Array.tabulate(rows)(row => row % 5 != 0)
    WideColumns(
      Vector(
        WideInput.nullableInts("k", k, kPresent),
        WideInput.nullableInts("v", v, vPresent),
        WideInput.nullableBools("b", b, bPresent),
        WideInput.doubles("d", Array.tabulate(rows)(row => row * 0.5 - 100.0)),
      ),
    )

  private def run(steps: Vector[Step], from: Int = 0, until: Int = rows): Vector[Row] =
    val source = table
    val (fields, batch) =
      NarrowPipeline.run(source.fields, WideBatch.encode(source), steps, from, until)
    WideBatch.decode(batch, fields)

  private def int(cell: Cell): Option[Int] = cell match
    case Cell.Int32(value) => Some(value)
    case _ => None

  private def bool(cell: Cell): Option[Boolean] = cell match
    case Cell.Bool(value) => Some(value)
    case _ => None

  private def source: Vector[Row] = table.rows

  "the narrow pass" should "compute WHERE k - k / 3 * 3 <> 0 AND v >= 0 like the reference" in {
    import ColumnExpr.*
    val three = ColumnLiteral.Int32(3)
    val steps = Vector(
      Step.Compute(Lit(three), "e0"), // 4
      Step.Compute(Div(0, 4), "e1"), // 5
      Step.Compute(Mul(5, 4), "e2"), // 6
      Step.Compute(Sub(0, 6), "e3"), // 7
      Step.Compute(Lit(ColumnLiteral.Int32(0)), "e4"), // 8
      Step.Compute(Compare(CompareOp.Ne, 7, 8), "e5"), // 9
      Step.Filter(9, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true))),
      Step.Filter(1, ColumnCompare(CompareOp.Ge, ColumnLiteral.Int32(0))),
      Step.Project(Vector((0, "k"), (7, "rem"), (9, "flag"))),
    )
    def expected(rows: Vector[Row]) = rows.flatMap { row =>
      val k = int(row.cells(0))
      val v = int(row.cells(1))
      val rem = k.map(x => x - x / 3 * 3)
      if rem.exists(_ != 0) && v.exists(_ >= 0) then
        Some(Vector(row.cells(0), Cell.Int32(rem.getOrElse(0)), Cell.Bool(true)))
      else None
    }
    run(steps).map(_.cells) shouldBe expected(source)
    run(steps, 4000, 9000).map(_.cells) shouldBe expected(source.slice(4000, 9000))
  }

  it should "keep every column right when a filter first drops a row late, or never" in {
    val source = WideColumns(
      Vector(
        WideInput.nullableInts(
          "k",
          Array.tabulate(rows)(row => if row % 11 == 0 then 0 else row * 3),
          Array.tabulate(rows)(_ % 11 != 0),
        ),
        WideInput.nullableBools(
          "b",
          Array.tabulate(rows)(row => row % 5 != 0 && row % 3 == 0),
          Array.tabulate(rows)(_ % 5 != 0),
        ),
        WideInput.doubles("d", Array.tabulate(rows)(_ * 0.5)),
        WideInput.strings("t", Array.tabulate(rows)(row => s"t${row % 50}")),
        WideInput.ints("at", Array.tabulate(rows)(identity)),
      ),
    )
    val batch = WideBatch.encode(source)
    val expected = WideBatch.decode(batch, source.fields).map(_.cells)
    Vector(1, 4095, 4096, 4097, 8192, 9000, rows - 1, rows).foreach { first =>
      val step =
        Step.Filter(4, ColumnCompare(CompareOp.Lt, ColumnLiteral.Int32(first)))
      val (fields, kept) = NarrowPipeline.run(source.fields, batch, Vector(step), 0, rows)
      withClue(s"first $first rows: ") {
        kept.length shouldBe first
        WideBatch.decode(kept, fields).map(_.cells) shouldBe expected.take(first)
      }
    }
    val holes = Step.Filter(4, ColumnCompare(CompareOp.Ne, ColumnLiteral.Int32(5000)))
    val (fields, kept) = NarrowPipeline.run(source.fields, batch, Vector(holes), 0, rows)
    WideBatch.decode(kept, fields).map(_.cells) shouldBe expected.patch(5000, Nil, 1)
  }

  it should "split into ranges whose union is the whole run" in {
    import ColumnExpr.*
    val steps = Vector(
      Step.Compute(Add(0, 1), "s"),
      Step.Filter(1, ColumnCompare(CompareOp.Ne, ColumnLiteral.Int32(0))),
      Step.Project(Vector((4, "s"), (2, "b"))),
    )
    val whole = run(steps)
    val pieces = Vector((0, 1), (1, 4096), (4096, 4097), (4097, 8200), (8200, rows))
    pieces.flatMap((from, until) => run(steps, from, until)) shouldBe whole
    val source = table
    val counts = pieces.map((from, until) =>
      NarrowPipeline.count(source.fields, WideBatch.encode(source), steps, from, until),
    )
    counts.flatten.sum shouldBe whole.size.toLong
    NarrowPipeline
      .count(source.fields, WideBatch.encode(source), Vector.empty, 0, rows)
      .isEmpty shouldBe true
    run(Vector.empty, 5, 4100).map(_.cells) shouldBe source.slice(5, 4100).map(_.cells)
  }

  it should "use three-valued AND, OR and NOT, and keep only true in WHERE" in {
    import ColumnExpr.*
    val steps = Vector(
      Step.Compute(Lit(ColumnLiteral.Int32(0)), "zero"), // 4
      Step.Compute(Compare(CompareOp.Gt, 0, 4), "pos"), // 5
      Step.Compute(And(5, 2), "and"), // 6
      Step.Compute(Or(5, 2), "or"), // 7
      Step.Compute(Not(2), "not"), // 8
    )
    val out = run(steps)
    out.zip(source).foreach { (got, row) =>
      val pos = int(row.cells(0)).map(_ > 0)
      val b = bool(row.cells(2))
      val and = (pos, b) match
        case (Some(false), _) | (_, Some(false)) => Some(false)
        case (Some(true), Some(true)) => Some(true)
        case _ => None
      val or = (pos, b) match
        case (Some(true), _) | (_, Some(true)) => Some(true)
        case (Some(false), Some(false)) => Some(false)
        case _ => None
      bool(got.cells(6)) shouldBe and
      bool(got.cells(7)) shouldBe or
      bool(got.cells(8)) shouldBe b.map(!_)
    }
    val kept = run(steps :+ Step.Filter(6, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true))))
    kept.size shouldBe out.count(row => bool(row.cells(6)).contains(true))
    val notKept =
      run(steps :+ Step.Filter(8, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true))))
    notKept.size shouldBe source.count(row => bool(row.cells(2)).contains(false))
  }

  it should "store 0 in a null slot of a computed column" in {
    val (fields, batch) = {
      val source = table
      NarrowPipeline.run(
        source.fields,
        WideBatch.encode(source),
        Vector(
          Step.Compute(ColumnExpr.Add(0, 1), "s"),
          Step.Filter(3, ColumnCompare(CompareOp.Gt, ColumnLiteral.Float64(-1e9))),
        ),
      )
    }
    fields.last shouldBe ColumnField("s", ColumnKind.Int32)
    batch.columns.last match
      case sums: Int32Column =>
        (0 until batch.length).filterNot(sums.isValid).foreach(row => sums.values(row) shouldBe 0)
        (0 until batch.length).count(row => !sums.isValid(row)) should be > 0
      case other => fail(s"expected ints, found $other")
  }

  it should "refuse a present zero divisor only on rows it reaches" in {
    import ColumnExpr.*
    val zeroRow = (0 until rows).find { row =>
      source(row).cells(1) == Cell.Int32(0) && int(source(row).cells(0)).isDefined
    }
    zeroRow.isDefined shouldBe true
    val divide = Vector(Step.Compute(Div(0, 1), "q"))
    the[IllegalArgumentException] thrownBy run(divide) should have message "divide by zero"
    // A filter that drops every zero divisor first: no throw.
    val guarded = Step.Filter(1, ColumnCompare(CompareOp.Ne, ColumnLiteral.Int32(0))) +: divide
    run(guarded).size shouldBe source.count(row => int(row.cells(1)).exists(_ != 0))
    // A literal zero divisor throws once a row is selected, and not on an empty selection.
    val byZero =
      Vector(Step.Compute(Lit(ColumnLiteral.Int32(0)), "z"), Step.Compute(Div(0, 4), "q"))
    the[IllegalArgumentException] thrownBy run(byZero) should have message "divide by zero"
    val none = Step.Filter(3, ColumnCompare(CompareOp.Gt, ColumnLiteral.Float64(1e9))) +: byZero
    run(none) shouldBe empty
  }

  it should "divide by a literal exactly like Java division, except MinValue by -1" in {
    val edges = Array(
      Int.MinValue,
      Int.MinValue + 1,
      -65537,
      -7,
      -6,
      -1,
      0,
      1,
      5,
      6,
      7,
      65536,
      Int.MaxValue - 1,
      Int.MaxValue,
    )
    val random = new scala.util.Random(11)
    val values = edges ++ Array.fill(5000)(random.nextInt())
    val divisors = Vector(
      2,
      -2,
      3,
      -3,
      7,
      10,
      64,
      -64,
      1000,
      65537,
      1 << 30,
      Int.MinValue,
      Int.MaxValue,
      -Int.MaxValue,
      1,
      -1,
    )
    val source = WideColumns(Vector(WideInput.ints("x", values)))
    divisors.foreach { divisor =>
      if divisor == -1 then
        // `Int.MinValue / -1` overflows and raises, unlike Java's wrap.
        the[IllegalArgumentException] thrownBy NarrowPipeline.run(
          source.fields,
          WideBatch.encode(source),
          Vector(
            Step.Compute(ColumnExpr.Lit(ColumnLiteral.Int32(divisor)), "d"),
            Step.Compute(ColumnExpr.Div(0, 1), "q"),
          ),
        )
        val rest = WideColumns(Vector(WideInput.ints("x", values.filter(_ != Int.MinValue))))
        val (fields, batch) = NarrowPipeline.run(
          rest.fields,
          WideBatch.encode(rest),
          Vector(
            Step.Compute(ColumnExpr.Lit(ColumnLiteral.Int32(divisor)), "d"),
            Step.Compute(ColumnExpr.Div(0, 1), "q"),
          ),
        )
        WideBatch.decode(batch, fields).map(row => row.cells(2)) shouldBe
          values.filter(_ != Int.MinValue).toVector.map(x => Cell.Int32(x / divisor))
      else
        val (fields, batch) = NarrowPipeline.run(
          source.fields,
          WideBatch.encode(source),
          Vector(
            Step.Compute(ColumnExpr.Lit(ColumnLiteral.Int32(divisor)), "d"),
            Step.Compute(ColumnExpr.Div(0, 1), "q"),
          ),
        )
        WideBatch.decode(batch, fields).map(row => row.cells(2)) shouldBe
          values.toVector.map(x => Cell.Int32(x / divisor))
    }
  }

  it should "test an int remainder against zero like Java, either product order, null or not" in {
    val random = new scala.util.Random(19)
    val edges =
      Array(Int.MinValue, Int.MinValue + 1, -6, -1, 0, 1, 6, Int.MaxValue - 1, Int.MaxValue)
    val values =
      edges ++ Array.fill(5000)(random.nextInt()) ++ Array.fill(5000)(random.nextInt(99))
    val present = Array.tabulate(values.length)(row => row % 17 != 5)
    val source = WideColumns(Vector(WideInput.nullableInts("x", values, present)))
    for
      divisor <- Vector(2, -2, 3, -7, 1000, 1 << 30, Int.MinValue, Int.MaxValue)
      swapped <- Vector(false, true)
      op <- Vector(CompareOp.Ne, CompareOp.Eq)
    do
      val steps = Vector(
        Step.Compute(ColumnExpr.Lit(ColumnLiteral.Int32(divisor)), "d"), // 1
        Step.Compute(ColumnExpr.Div(0, 1), "q"), // 2
        Step.Compute(if swapped then ColumnExpr.Mul(1, 2) else ColumnExpr.Mul(2, 1), "m"), // 3
        Step.Compute(ColumnExpr.Sub(0, 3), "rem"), // 4
        Step.Compute(ColumnExpr.Lit(ColumnLiteral.Int32(0)), "z"), // 5
        Step.Compute(ColumnExpr.Compare(op, 4, 5), "t"), // 6
      )
      def pass(r: Int) = (values(r) % divisor == 0) == (op == CompareOp.Eq)
      val (fields, batch) = NarrowPipeline.run(source.fields, WideBatch.encode(source), steps)
      WideBatch.decode(batch, fields).map(row => (row.cells(4), row.cells(6))) shouldBe
        values.indices.toVector.map { r =>
          if present(r) then (Cell.Int32(values(r) % divisor), Cell.Bool(pass(r)))
          else (Cell.Null, Cell.Null)
        }
      val where = steps :+ Step.Filter(6, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
      val (keptFields, kept) = NarrowPipeline.run(source.fields, WideBatch.encode(source), where)
      val survivors = values.indices.filter(r => present(r) && pass(r))
      WideBatch.decode(kept, keptFields).map(row => (row.cells(0), row.cells(2))) shouldBe
        survivors.toVector.map(r => (Cell.Int32(values(r)), Cell.Int32(values(r) / divisor)))
      NarrowPipeline.count(
        source.fields,
        WideBatch.encode(source),
        where,
        0,
        values.length,
      ) shouldBe
        Some(survivors.length.toLong)
  }

  it should "divide a long by a literal exactly like Java division, and filter on its remainder" in {
    val random = new scala.util.Random(13)
    val edges = Array(Long.MinValue, Long.MinValue + 1, -1L, 0L, 1L, Long.MaxValue, Int.MinValue)
    val values =
      edges ++ Array.fill(5000)(random.nextLong()) ++ Array.fill(5000)(random.nextInt(200) - 100L)
    val present = Array.tabulate(values.length)(row => row % 17 != 5)
    val source = WideColumns(Vector(WideInput.nullableLongs("x", values, present)))
    val divisors = Vector(2L, -2L, 3L, -7L, 1000L, 1L << 40, Long.MinValue, Long.MaxValue)
    divisors.foreach { divisor =>
      val steps = Vector(
        Step.Compute(ColumnExpr.Lit(ColumnLiteral.Int64(divisor)), "d"), // 1
        Step.Compute(ColumnExpr.Div(0, 1), "q"), // 2
        Step.Compute(ColumnExpr.Mul(2, 1), "m"), // 3
        Step.Compute(ColumnExpr.Sub(0, 3), "rem"), // 4
        Step.Compute(ColumnExpr.Lit(ColumnLiteral.Int64(0L)), "z"), // 5
        Step.Compute(ColumnExpr.Compare(CompareOp.Ne, 4, 5), "odd"), // 6
      )
      val (fields, batch) = NarrowPipeline.run(source.fields, WideBatch.encode(source), steps)
      val got = WideBatch.decode(batch, fields).map(row => (row.cells(2), row.cells(4)))
      got shouldBe values.indices.toVector.map { r =>
        if present(r) then (Cell.Int64(values(r) / divisor), Cell.Int64(values(r) % divisor))
        else (Cell.Null, Cell.Null)
      }
      val where = steps :+ Step.Filter(6, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
      val kept = NarrowPipeline.run(source.fields, WideBatch.encode(source), where)._2.length
      kept shouldBe values.indices.count(r => present(r) && values(r) % divisor != 0)
      NarrowPipeline.count(
        source.fields,
        WideBatch.encode(source),
        where,
        0,
        values.length,
      ) shouldBe
        Some(kept.toLong)
    }
  }

  it should "divide longs by every in-scope literal like Java, negatives and Long.MinValue too" in {
    val random = new scala.util.Random(17)
    val edges = Array(Long.MinValue, Long.MinValue + 1, Long.MaxValue, -1L, 0L, 1L, -2L, 2L)
    val values = edges ++ Array.fill(300)(random.nextLong()) ++
      Array.fill(300)(-math.abs(random.nextLong() >> random.nextInt(63)))
    val small = (2L to 300L).flatMap(d => Vector(d, -d))
    val powers = (2 to 62).flatMap(b => Vector(1L << b, (1L << b) - 1, (1L << b) + 1))
    val divisors = small ++ powers.flatMap(d => Vector(d, -d)) ++
      Vector(Long.MinValue, Long.MinValue + 1, Long.MaxValue, -Long.MaxValue)
    val source = WideColumns(Vector(WideInput.longs("x", values)))
    divisors.foreach { divisor =>
      val (fields, batch) = NarrowPipeline.run(
        source.fields,
        WideBatch.encode(source),
        Vector(
          Step.Compute(ColumnExpr.Lit(ColumnLiteral.Int64(divisor)), "d"),
          Step.Compute(ColumnExpr.Div(0, 1), "q"),
        ),
      )
      val got = WideBatch.decode(batch, fields).map(row => row.cells(2))
      withClue(s"divisor $divisor: ") {
        got shouldBe values.toVector.map(x => Cell.Int64(x / divisor))
      }
    }
  }

  it should "cast with Java's conversions and raise on overflow" in {
    val ints = Array(Int.MaxValue, Int.MinValue, -1, 0, 46341)
    val longs = Array(Long.MaxValue, Long.MinValue, -1L, 1L << 40, 3_000_000_000L)
    val doubles = Array(Double.NaN, 1e300, -1e300, -2.5, 2.9e9)
    val source = WideColumns(
      Vector(
        WideInput.ints("i", ints),
        WideInput.longs("l", longs),
        WideInput.doubles("d", doubles),
      ),
    )
    // `i + i` overflows at both int extremes, `i * i` at 46341, and `l * l` everywhere but
    // -1 and 0; each raises instead of wrapping.
    for steps <- List(
        Vector(Step.Compute(ColumnExpr.Add(0, 0), "ii")),
        Vector(Step.Compute(ColumnExpr.Mul(0, 0), "im")),
        Vector(Step.Compute(ColumnExpr.Mul(1, 1), "lm")),
        Vector(Step.Compute(ColumnExpr.Cast(1, ColumnKind.Int32), "li")),
      )
    do
      the[IllegalArgumentException] thrownBy NarrowPipeline.run(
        source.fields,
        WideBatch.encode(source),
        steps,
      )
    // A NaN, an infinity, or a value past the target refuses instead of saturating.
    for steps <- List(
        Vector(Step.Compute(ColumnExpr.Cast(2, ColumnKind.Int32), "di")),
        Vector(Step.Compute(ColumnExpr.Cast(2, ColumnKind.Int64), "dl")),
      )
    do
      the[IllegalArgumentException] thrownBy NarrowPipeline.run(
        source.fields,
        WideBatch.encode(source),
        steps,
      )
    // In-range doubles round half to even, like DuckDB.
    val safeDoubles = Array(2.5, -2.5, 3.5, 0.5, 2.9)
    val safeSource = WideColumns(Vector(WideInput.doubles("d", safeDoubles)))
    val (fields, batch) = NarrowPipeline.run(
      safeSource.fields,
      WideBatch.encode(safeSource),
      Vector(
        Step.Compute(ColumnExpr.Cast(0, ColumnKind.Int32), "di"),
        Step.Compute(ColumnExpr.Cast(0, ColumnKind.Int64), "dl"),
      ),
    )
    WideBatch.decode(batch, fields).map(_.cells.drop(1)) shouldBe Vector(
      Vector(Cell.Int32(2), Cell.Int64(2L)),
      Vector(Cell.Int32(-2), Cell.Int64(-2L)),
      Vector(Cell.Int32(4), Cell.Int64(4L)),
      Vector(Cell.Int32(0), Cell.Int64(0L)),
      Vector(Cell.Int32(3), Cell.Int64(3L)),
    )
    // In-range int and long casts narrow as before.
    val safe = WideColumns(
      Vector(WideInput.longs("l", Array(1L, -2L, 3_000_000_000L / 1000L))),
    )
    val (safeFields, safeBatch) = NarrowPipeline.run(
      safe.fields,
      WideBatch.encode(safe),
      Vector(Step.Compute(ColumnExpr.Cast(0, ColumnKind.Int32), "li")),
    )
    WideBatch.decode(safeBatch, safeFields).map(_.cells(1)) shouldBe
      Vector(Cell.Int32(1), Cell.Int32(-2), Cell.Int32(3_000_000))
  }

  it should "sum a long column of the survivors, skipping nulls" in {
    val (input, steps) = (
      table,
      Vector(
        Step.Filter(0, ColumnCompare(CompareOp.Gt, ColumnLiteral.Int32(0))),
        Step.Compute(ColumnExpr.Cast(1, ColumnKind.Int64), "w"),
      ),
    )
    val expected = source
      .filter(row => int(row.cells(0)).exists(_ > 0))
      .flatMap(row => int(row.cells(1)))
      .map(_.toLong)
      .sum
    val batch = WideBatch.encode(input)
    def sum(from: Int, until: Int, take: Vector[Step] = steps) =
      NarrowPipeline.sum(input.fields, batch, take, 4, from, until)
    sum(0, rows) shouldBe Some(expected)
    (sum(0, 5000).toSeq ++ sum(5000, rows).toSeq).sum shouldBe expected
    NarrowPipeline.fusesAll(input.fields, batch, steps) shouldBe true
    NarrowPipeline.sum(input.fields, batch, steps, 0, 0, rows).isEmpty shouldBe true // k: int
  }

  it should "share all-absent columns after a filter" in {
    val absent = Validity.pack(3, _ => false)
    val batch = new ColumnBatch(
      Vector(
        LogicalType.Int32,
        LogicalType.Int32,
        LogicalType.Int32,
        LogicalType.Utf8Dict,
        LogicalType.Utf8Dict,
      ),
      Vector(
        Int32Column.of(Array(1, 2, 3), Validity.allValid(3), 3),
        Int32Column.of(new Array[Int](3), absent, 3),
        Int32Column.of(new Array[Int](3), absent, 3),
        DictUtf8Column.of(Array.empty[String], new Array[Int](3), absent, 3),
        DictUtf8Column.of(Array.empty[String], new Array[Int](3), absent, 3),
      ),
      3,
    )
    val fields = Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("i1", ColumnKind.Int32),
      ColumnField("i2", ColumnKind.Int32),
      ColumnField("s1", ColumnKind.Utf8),
      ColumnField("s2", ColumnKind.Utf8),
    )
    val (_, out) = NarrowPipeline.run(
      fields,
      batch,
      Vector(Step.Filter(0, ColumnCompare(CompareOp.Gt, ColumnLiteral.Int32(1)))),
    )
    out.length shouldBe 2
    def int32(ordinal: Int): Int32Column =
      ColumnKernel.columnAt(out, ordinal) match
        case column: Int32Column => column
        case other => fail(s"expected Int32 at $ordinal, got ${other.logicalType}")
    def utf8(ordinal: Int): DictUtf8Column =
      ColumnKernel.columnAt(out, ordinal) match
        case column: DictUtf8Column => column
        case other => fail(s"expected Utf8 at $ordinal, got ${other.logicalType}")
    int32(0).values.take(2).toVector shouldBe Vector(2, 3)
    (0 until out.columns.length).foreach { ordinal =>
      ColumnKernel.columnAt(out, ordinal).validity.capacity shouldBe 2
    }
    (0 until out.length).foreach { row =>
      ColumnKernel.columnAt(out, 0).isValid(row) shouldBe true
      (1 until out.columns.length).foreach { ordinal =>
        ColumnKernel.columnAt(out, ordinal).isValid(row) shouldBe false
      }
    }
    val sharedValidity = ColumnKernel.columnAt(out, 1).validity
    (1 until out.columns.length).foreach { ordinal =>
      (ColumnKernel.columnAt(out, ordinal).validity eq sharedValidity) shouldBe true
    }
    (int32(1).values eq int32(2).values) shouldBe true
    (utf8(3).codes eq utf8(4).codes) shouldBe true
  }

  it should "read a float and a decimal beside a double at double" in {
    val source = WideColumns(
      Vector(
        WideInput.doubles("d", Array(1.5, -2.0, 0.25)),
        WideInput.decimals("m", 10, 2, Array(150L, -200L, 50L)),
      ),
    )
    val (fields, batch) = NarrowPipeline.run(
      source.fields,
      WideBatch.encode(source),
      Vector(
        Step.Compute(ColumnExpr.Compare(CompareOp.Eq, 0, 1), "same"),
        Step.Compute(ColumnExpr.Add(0, 1), "sum"),
      ),
    )
    WideBatch.decode(batch, fields).map(row => row.cells.drop(2)) shouldBe Vector(
      Vector(Cell.Bool(true), Cell.Float64(3.0)),
      Vector(Cell.Bool(true), Cell.Float64(-4.0)),
      Vector(Cell.Bool(false), Cell.Float64(0.75)),
    )
  }

  it should "gather every survivor across chunk growth" in {
    val steps = Vector(
      Step.Filter(0, ColumnCompare(CompareOp.Ge, ColumnLiteral.Int32(-1000))),
      Step.Project(Vector((0, "k"), (1, "v"))),
    )
    val kept = run(steps)
    val expected = source
      .filter(row => int(row.cells(0)).exists(_ >= -1000))
      .map(row => Vector(row.cells(0), row.cells(1)))
    kept.map(_.cells) shouldBe expected
    kept.length should be > 8192
  }
