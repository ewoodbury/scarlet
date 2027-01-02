package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.{CompareOp, DecimalRules, FloatOrder, ScarletFailure}

/**
 * Chunk working state, output accumulators, and chunked kernels split out of [[NarrowPipeline]] to
 * keep that file under the source-length cap.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.Equals",
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.SeqApply",
    "org.wartremover.warts.SeqUpdated",
  ),
)
private[columnar] object NarrowKernels:

  // Kind codes. F (float) is read only through a cast to double, and so is M (decimal) beside a
  /* float; exact decimal arithmetic is [[NarrowDecimal]]. U is a dictionary string code, A a date
   * day count, S/T timestamp/time micros, N binary, Q uuid. */
  private[columnar] val I = 0
  private[columnar] val L = 1
  private[columnar] val D = 2
  private[columnar] val B = 3
  private[columnar] val F = 4
  private[columnar] val M = 5
  private[columnar] val Other = 6
  private[columnar] val U = 7
  private[columnar] val A = 8
  private[columnar] val S = 9
  private[columnar] val T = 10
  private[columnar] val N = 11
  private[columnar] val Q = 12

  /** A decimal kind of more than 18 digits. Only its nulls are read here, never its values. */
  private[columnar] val W = 13

  /** One chunk's working set. Arrays are indexed by register. */
  private[columnar] final class State(count: Int, val rows: Int):
    val ints = new Array[Array[Int]](count)
    val longs = new Array[Array[Long]](count)
    val doubles = new Array[Array[Double]](count)
    val floats = new Array[Array[Float]](count)
    val bytes = new Array[Array[Byte]](count)
    val off = new Array[Int](count)
    val pres = new Array[Array[Boolean]](count)

    /** At least the magnitude of every selected decimal in a register; zero when not known. */
    val high = new Array[Long](count)

    /** The batch column behind a register when one chunk is all of it, else null. */
    val whole = new Array[DecimalColumn](count)
    val sel = new Array[Int](rows)
    var n = 0
    var dense = true

    /** Set while a count runs its last kernel: a filter then counts and writes no selection. */
    var tally = false

  private[columnar] trait Kernel:
    def run(s: State): Unit

  /**
   * One output column, filled with each chunk's survivors in order. `digits` is a decimal column's
   * precision and scale.
   */
  private[columnar] final class Out(
      kind: Int,
      nullable: Boolean,
      capacity: Int,
      digits: (Int, Int),
  ):
    private var ints: Array[Int] = null
    private var longs: Array[Long] = null
    private var doubles: Array[Double] = null
    private var bytes: Array[Byte] = null
    // The largest `State.high` of the chunks so far; negative once one was not known.
    private var high = 0L
    private val present = if nullable then new Array[Boolean](capacity) else null

    private def open(): Unit = kind match
      case I => if ints == null then ints = new Array[Int](capacity)
      case L | M => if longs == null then longs = new Array[Long](capacity)
      case D => if doubles == null then doubles = new Array[Double](capacity)
      case _ => if bytes == null then bytes = new Array[Byte](capacity)

    /**
     * Takes scratch register `r` as the whole column. The caller has one chunk, every row of it
     * survives, and no later chunk writes the scratch.
     */
    def adopt(s: State, r: Int): Unit =
      ints = s.ints(r)
      longs = s.longs(r)
      doubles = s.doubles(r)
      bytes = s.bytes(r)
      note(s.high(r))

    private def note(bound: Long): Unit =
      high = if bound <= 0L || high < 0L then -1L else math.max(high, bound)

    /** A null slot stores 0: a scratch column may hold an earlier chunk's value there. */
    def append(s: State, r: Int, at: Int): Unit =
      open()
      note(s.high(r))
      val (p, o, n, sel) = (s.pres(r), s.off(r), s.n, s.sel)
      var i = 0
      if present != null then
        if p == null then java.util.Arrays.fill(present, at, at + n, true)
        else if s.dense then System.arraycopy(p, 0, present, at, n)
        else
          while i < n do
            present(at + i) = p(sel(i))
            i += 1
      kind match
        case I => copy(s, at, ints, s.ints(r), o, 0)
        case L | M => copy(s, at, longs, s.longs(r), o, 0L)
        case D => copy(s, at, doubles, s.doubles(r), o, 0.0)
        case _ => copy(s, at, bytes, s.bytes(r), o, 0.toByte)

    /** The first `total` rows of `column`, as if every chunk of them had been appended. */
    def prefix(column: Column, total: Int): Unit =
      open()
      high = -1L
      column match
        case c: Int32Column => System.arraycopy(c.values, 0, ints, 0, total)
        case c: Int64Column => System.arraycopy(c.values, 0, longs, 0, total)
        case c: Float64Column => System.arraycopy(c.values, 0, doubles, 0, total)
        case c: BoolColumn => System.arraycopy(c.values, 0, bytes, 0, total)
        case other => throw new IllegalStateException(s"${other.logicalType} is not copied")
      if present != null then
        var row = 0
        while row < total do
          if column.validity.isValid(row) then present(row) = true
          else
            kind match
              case I => ints(row) = 0
              case L => longs(row) = 0L
              case D => doubles(row) = 0.0
              case _ => bytes(row) = 0.toByte
          row += 1

    private inline def copy[A](s: State, at: Int, out: Array[A], in: Array[A], o: Int, zero: A) =
      val (n, sel) = (s.n, s.sel)
      var i = 0
      if present == null && s.dense then System.arraycopy(in, o, out, at, n)
      else if present == null then
        while i < n do
          out(at + i) = in(o + sel(i))
          i += 1
      else if s.dense then
        while i < n do
          out(at + i) = if present(at + i) then in(o + i) else zero
          i += 1
      else
        while i < n do
          val source = sel(i)
          out(at + i) = if present(at + i) then in(o + source) else zero
          i += 1

    def column(total: Int): Column =
      open()
      val valid =
        if present == null then Validity.allValid(total)
        else pack(present, total)
      kind match
        case I => Int32Column.of(fit(ints, total), valid, total)
        case L => Int64Column.of(fit(longs, total), valid, total)
        case M =>
          DecimalColumn
            .trusted(digits._1, digits._2, fit(longs, total), valid, total)
            .bounded(high)
        case D => Float64Column.of(fit(doubles, total), valid, total)
        case _ => BoolColumn.of(fit(bytes, total), valid, total)

    // Pack the survivor presence flags into validity words in one pass.
    private def pack(flags: Array[Boolean], total: Int): Validity =
      val words = Validity.allocate(total)
      var row = 0
      var wordAt = 0
      while wordAt < words.length do
        var word = 0L
        var bit = 0
        while bit < 64 && row < total do
          if flags(row) then word |= 1L << bit
          row += 1
          bit += 1
        words(wordAt) = word
        wordAt += 1
      Validity.fromWords(words, total)

    private inline def fit[A](values: Array[A], total: Int): Array[A] =
      if values.length == total then values else values.slice(0, total)

  private[columnar] def filled(kind: Int, bits: Long, total: Int, digits: (Int, Int)): Column =
    val valid = Validity.allValid(total)
    kind match
      case I =>
        val values = new Array[Int](total)
        java.util.Arrays.fill(values, bits.toInt)
        Int32Column.of(values, valid, total)
      case L =>
        val values = new Array[Long](total)
        java.util.Arrays.fill(values, bits)
        Int64Column.of(values, valid, total)
      case M =>
        val values = new Array[Long](total)
        java.util.Arrays.fill(values, bits)
        DecimalColumn.trusted(digits._1, digits._2, values, valid, total)
      case D =>
        val values = new Array[Double](total)
        java.util.Arrays.fill(values, java.lang.Double.longBitsToDouble(bits))
        Float64Column.of(values, valid, total)
      case _ =>
        val values = new Array[Byte](total)
        java.util.Arrays.fill(values, bits.toByte)
        BoolColumn.of(values, valid, total)

  private[columnar] def convert(from: Int, to: Int, bits: Long): Long =
    val double = java.lang.Double.longBitsToDouble(bits)
    (from, to) match
      case (I | L, D) => java.lang.Double.doubleToRawLongBits(bits.toDouble)
      case (D, I) => CastRounding.toInt(double).toLong
      case (D, _) => CastRounding.toLong(double)
      case (L, I) if bits < Int.MinValue || bits > Int.MaxValue => refuseCastOverflow()
      case (_, I) => bits.toInt.toLong
      case _ => bits

  private[columnar] def refuseZero(): Nothing = throw ScarletFailure.user("divide by zero")

  private def refuseOverflow(): Nothing = throw ScarletFailure.user("integer overflow")

  private def refuseCastOverflow(): Nothing = throw ScarletFailure.user("CAST to INT overflows")

  /** `Math.*Exact` reports overflow with an `ArithmeticException`; remap it to one message. */
  private inline def checkedIntAdd(x: Int, y: Int): Int =
    try Math.addExact(x, y)
    catch case _: ArithmeticException => refuseOverflow()

  private inline def checkedIntSub(x: Int, y: Int): Int =
    try Math.subtractExact(x, y)
    catch case _: ArithmeticException => refuseOverflow()

  private inline def checkedIntMul(x: Int, y: Int): Int =
    try Math.multiplyExact(x, y)
    catch case _: ArithmeticException => refuseOverflow()

  private inline def checkedLongAdd(x: Long, y: Long): Long =
    try Math.addExact(x, y)
    catch case _: ArithmeticException => refuseOverflow()

  private inline def checkedLongSub(x: Long, y: Long): Long =
    try Math.subtractExact(x, y)
    catch case _: ArithmeticException => refuseOverflow()

  private inline def checkedLongMul(x: Long, y: Long): Long =
    try Math.multiplyExact(x, y)
    catch case _: ArithmeticException => refuseOverflow()

  // Loop shapes. Until a chunk's first filter drops a row the selection is every row, and a loop
  // walks the rows directly. A null-free pair skips the presence arrays. Otherwise a row is
  // computed only when both inputs are present, and the output presence records it.

  private[columnar] inline def rows(s: State, inline body: Int => Unit): Unit =
    val n = s.n
    var i = 0
    if s.dense then
      while i < n do
        body(i)
        i += 1
    else
      val sel = s.sel
      while i < n do
        body(sel(i))
        i += 1

  private inline def each1(s: State, a: Int, inline write: Int => Unit): Unit =
    val pa = s.pres(a)
    if pa == null then rows(s, write) else rows(s, r => if pa(r) then write(r))

  private inline def each2(s: State, a: Int, b: Int, d: Int, inline write: Int => Unit): Unit =
    val (pa, pb, pd) = (s.pres(a), s.pres(b), s.pres(d))
    if pa == null && pb == null then rows(s, write)
    else
      rows(
        s,
        r =>
          val on = (pa == null || pa(r)) && (pb == null || pb(r))
          pd(r) = on
          if on then write(r),
      )

  /**
   * Narrows the selection to rows where `pass` holds, without a branch on the test. All kept
   * leaves a dense chunk dense.
   */
  private[columnar] inline def narrow(s: State, inline pass: Int => Boolean): Unit =
    val (n, sel) = (s.n, s.sel)
    var kept = 0
    var i = 0
    if s.tally && s.dense then
      while i < n do
        kept += (if pass(i) then 1 else 0)
        i += 1
    else if s.dense then
      while i < n do
        sel(kept) = i
        kept += (if pass(i) then 1 else 0)
        i += 1
    else
      while i < n do
        val r = sel(i)
        sel(kept) = r
        kept += (if pass(r) then 1 else 0)
        i += 1
    s.dense = s.dense && kept == n
    s.n = kept

  /** Narrows the selection to rows of register `a` where `pass` holds and `a` is present. */
  private inline def narrowRows(s: State, a: Int, inline pass: Int => Boolean): Unit =
    val pa = s.pres(a)
    if pa == null then narrow(s, pass)
    else narrow(s, r => pa(r) && pass(r))

  /** Writes a test's 0/1 into `z`, or with `d < 0` keeps the passing rows in the selection. */
  private inline def test2(
      s: State,
      a: Int,
      b: Int,
      d: Int,
      inline test: Int => Boolean,
      z: Array[Byte],
  ): Unit =
    if d >= 0 then each2(s, a, b, d, r => z(r) = if test(r) then 1 else 0)
    else
      val (pa, pb) = (s.pres(a), s.pres(b))
      if pa == null && pb == null then narrow(s, test)
      else narrow(s, r => (pa == null || pa(r)) && (pb == null || pb(r)) && test(r))

  private inline def ints(a: Int, b: Int, d: Int, inline f: (Int, Int) => Int): Kernel = s =>
    val (x, xo, y, yo, z) = (s.ints(a), s.off(a), s.ints(b), s.off(b), s.ints(d))
    each2(s, a, b, d, r => z(r) = f(x(xo + r), y(yo + r)))

  private inline def longs(a: Int, b: Int, d: Int, inline f: (Long, Long) => Long): Kernel = s =>
    val (x, xo, y, yo, z) = (s.longs(a), s.off(a), s.longs(b), s.off(b), s.longs(d))
    each2(s, a, b, d, r => z(r) = f(x(xo + r), y(yo + r)))

  private inline def doubles(
      a: Int,
      b: Int,
      d: Int,
      inline f: (Double, Double) => Double,
  ): Kernel =
    s =>
      val (x, xo, y, yo, z) = (s.doubles(a), s.off(a), s.doubles(b), s.off(b), s.doubles(d))
      each2(s, a, b, d, r => z(r) = f(x(xo + r), y(yo + r)))

  private[columnar] def arithmetic(kind: Int, op: Int, a: Int, b: Int, d: Int): Kernel =
    (kind, op) match
      case (I, 0) => ints(a, b, d, checkedIntAdd)
      case (I, 1) => ints(a, b, d, checkedIntSub)
      case (I, 2) => ints(a, b, d, checkedIntMul)
      case (I, _) =>
        ints(
          a,
          b,
          d,
          (x, y) =>
            if y == 0 then refuseZero()
            else if x == Int.MinValue && y == -1 then refuseOverflow()
            else x / y,
        )
      case (L, 0) => longs(a, b, d, checkedLongAdd)
      case (L, 1) => longs(a, b, d, checkedLongSub)
      case (L, 2) => longs(a, b, d, checkedLongMul)
      case (L, _) =>
        longs(
          a,
          b,
          d,
          (x, y) =>
            if y == 0L then refuseZero()
            else if x == Long.MinValue && y == -1L then refuseOverflow()
            else x / y,
        )
      case (_, 0) => doubles(a, b, d, _ + _)
      case (_, 1) => doubles(a, b, d, _ - _)
      case (_, 2) => doubles(a, b, d, _ * _)
      case _ => doubles(a, b, d, (x, y) => x / y)

  /**
   * `x / divisor` for a fixed int `divisor` with magnitude at least 2, by multiply and shift. With
   * `k = 31 + ceil(log2 |divisor|)` and `m = ceil(2^k / |divisor|)`, `(|x| * m) >>> k` is
   * `|x| / |divisor|` for every `|x| <= 2^31`, and the product stays below `2^63`. The sign is
   * applied after, so the quotient truncates toward zero like `/`.
   */
  private[columnar] def divide(a: Int, b: Int, d: Int, divisor: Int): Kernel =
    val (m, k) = magic(divisor)
    ints(a, b, d, (x, _) => quotient(x, divisor, m, k))

  /** `x % divisor` as `x - x / divisor * divisor`, the quotient by [[divide]]'s multiply-shift. */
  private[columnar] def remainder(a: Int, d: Int, divisor: Int): Kernel =
    val (m, k) = magic(divisor)
    ints(a, a, d, (x, _) => x - quotient(x, divisor, m, k) * divisor)

  /** `x % y` for a per-row divisor. `MinValue % -1` is 0, so only a zero divisor refuses. */
  private[columnar] def remainderBy(a: Int, b: Int, d: Int): Kernel =
    ints(a, b, d, (x, y) => if y == 0 then refuseZero() else x % y)

  private[columnar] def remainderByLong(a: Int, b: Int, d: Int): Kernel =
    longs(a, b, d, (x, y) => if y == 0L then refuseZero() else x % y)

  private def magic(divisor: Int): (Long, Int) =
    val magnitude = math.abs(divisor.toLong)
    val k = 31 + 64 - java.lang.Long.numberOfLeadingZeros(magnitude - 1)
    (((1L << k) + magnitude - 1) / magnitude, k)

  private inline def quotient(x: Int, divisor: Int, m: Long, k: Int): Int =
    val q = ((math.abs(x.toLong) * m) >>> k).toInt
    val sign = (x ^ divisor) >> 31
    (q ^ sign) - sign

  private inline def intTest(a: Int, b: Int, d: Int, inline f: (Int, Int) => Boolean): Kernel =
    s =>
      val (x, xo, y, yo, z) =
        (s.ints(a), s.off(a), s.ints(b), s.off(b), if d < 0 then null else s.bytes(d))
      test2(s, a, b, d, r => f(x(xo + r), y(yo + r)), z)

  private inline def longTest(a: Int, b: Int, d: Int, inline f: (Long, Long) => Boolean): Kernel =
    s =>
      val (x, xo, y, yo, z) =
        (s.longs(a), s.off(a), s.longs(b), s.off(b), if d < 0 then null else s.bytes(d))
      test2(s, a, b, d, r => f(x(xo + r), y(yo + r)), z)

  private inline def doubleTest(
      a: Int,
      b: Int,
      d: Int,
      inline f: (Double, Double) => Boolean,
  ): Kernel = s =>
    val (x, xo, y, yo, z) =
      (s.doubles(a), s.off(a), s.doubles(b), s.off(b), if d < 0 then null else s.bytes(d))
    test2(s, a, b, d, r => f(x(xo + r), y(yo + r)), z)

  /** `a < b` runs as `b > a`, and `<=` as `>=`, so four tests cover the six operators. */
  private[columnar] def compare(kind: Int, op: CompareOp, a: Int, b: Int, d: Int): Kernel =
    val (x, y) = op match
      case CompareOp.Lt | CompareOp.Le => (b, a)
      case _ => (a, b)
    (kind, op) match
      case (_, CompareOp.Like | CompareOp.Unlike) =>
        throw new IllegalArgumentException("a pattern is not ordered")
      case (I, CompareOp.Gt | CompareOp.Lt) => intTest(x, y, d, _ > _)
      case (I, CompareOp.Ge | CompareOp.Le) => intTest(x, y, d, _ >= _)
      case (I, CompareOp.Eq) => intTest(x, y, d, _ == _)
      case (I, _) => intTest(x, y, d, _ != _)
      case (L, CompareOp.Gt | CompareOp.Lt) => longTest(x, y, d, _ > _)
      case (L, CompareOp.Ge | CompareOp.Le) => longTest(x, y, d, _ >= _)
      case (L, CompareOp.Eq) => longTest(x, y, d, _ == _)
      case (L, _) => longTest(x, y, d, _ != _)
      case (_, CompareOp.Gt | CompareOp.Lt) =>
        doubleTest(x, y, d, (l, r) => FloatOrder.above(l, r))
      case (_, CompareOp.Ge | CompareOp.Le) =>
        doubleTest(x, y, d, (l, r) => FloatOrder.atLeast(l, r))
      case (_, CompareOp.Eq) => doubleTest(x, y, d, (l, r) => FloatOrder.same(l, r))
      case _ => doubleTest(x, y, d, (l, r) => !FloatOrder.same(l, r))

  /** Copies `a` into `d` at kind `to`, with Java's conversions. `d` shares `a`'s presence. */
  private[columnar] def cast(a: Int, from: Int, d: Int, to: Int, scale: Int): Kernel =
    (from, to) match
      case (I, L) => s => each1(s, a, r => s.longs(d)(r) = s.ints(a)(s.off(a) + r).toLong)
      case (I, _) => s => each1(s, a, r => s.doubles(d)(r) = s.ints(a)(s.off(a) + r).toDouble)
      case (L, I) =>
        s =>
          each1(
            s,
            a,
            r =>
              val value = s.longs(a)(s.off(a) + r)
              if value < Int.MinValue || value > Int.MaxValue then refuseCastOverflow()
              s.ints(d)(r) = value.toInt,
          )
      case (L, _) => s => each1(s, a, r => s.doubles(d)(r) = s.longs(a)(s.off(a) + r).toDouble)
      case (D, I) =>
        s => each1(s, a, r => s.ints(d)(r) = CastRounding.toInt(s.doubles(a)(s.off(a) + r)))
      case (D, L) =>
        s => each1(s, a, r => s.longs(d)(r) = CastRounding.toLong(s.doubles(a)(s.off(a) + r)))
      case (D, _) => s => each1(s, a, r => s.doubles(d)(r) = s.doubles(a)(s.off(a) + r))
      case (F, I) =>
        s =>
          each1(s, a, r => s.ints(d)(r) = CastRounding.toInt(s.floats(a)(s.off(a) + r).toDouble))
      case (F, L) =>
        s =>
          each1(s, a, r => s.longs(d)(r) = CastRounding.toLong(s.floats(a)(s.off(a) + r).toDouble))
      case (F, _) => s => each1(s, a, r => s.doubles(d)(r) = s.floats(a)(s.off(a) + r).toDouble)
      case (M, I) =>
        s =>
          each1(s, a, r => s.ints(d)(r) = DecimalRules.roundToInt(s.longs(a)(s.off(a) + r), scale))
      case (M, L) =>
        s =>
          each1(
            s,
            a,
            r => s.longs(d)(r) = DecimalRules.roundToLong(s.longs(a)(s.off(a) + r), scale),
          )
      case (_, L) =>
        s => each1(s, a, r => s.longs(d)(r) = DecimalRules.toLong(s.longs(a)(s.off(a) + r), scale))
      case _ =>
        s =>
          each1(
            s,
            a,
            r => s.doubles(d)(r) = DecimalFast.toDouble(s.longs(a)(s.off(a) + r), scale),
          )

  /**
   * Three-valued `AND`/`OR`: a present false (`AND`) or true (`OR`) decides; else null. Null-free
   * inputs skip the closure and combine the bytes directly.
   */
  private[columnar] def bools(a: Int, b: Int, d: Int, and: Boolean): Kernel = s =>
    val (x, xo, y, yo, z) = (s.bytes(a), s.off(a), s.bytes(b), s.off(b), s.bytes(d))
    val (pa, pb, pd) = (s.pres(a), s.pres(b), s.pres(d))
    val decides: Byte = if and then 0 else 1
    if pa == null && pb == null then
      if and then rows(s, r => z(r) = (x(xo + r) & y(yo + r)).toByte)
      else rows(s, r => z(r) = (x(xo + r) | y(yo + r)).toByte)
    else
      rows(
        s,
        r =>
          val on = pa == null || pa(r)
          val other = pb == null || pb(r)
          val decided = (on && x(xo + r) == decides) || (other && y(yo + r) == decides)
          pd(r) = decided || (on && other)
          z(r) =
            if decided then decides
            else if on && other then (1 - decides).toByte
            else 0,
      )

  private[columnar] def negate(a: Int, d: Int): Kernel = s =>
    val (x, xo, z, pa) = (s.bytes(a), s.off(a), s.bytes(d), s.pres(a))
    each1(s, a, r => z(r) = (1 - x(xo + r)).toByte)
    if pa != null then rows(s, r => s.pres(d)(r) = pa(r))

  /** Keeps selected rows of null-free int register `a` that pass `f`. */
  private[columnar] inline def kept(a: Int, f: Int => Boolean): Kernel = s =>
    val (x, xo) = (s.ints(a), s.off(a))
    narrow(s, r => f(x(xo + r)))

  /** Keeps selected rows of int register `a` that pass `f`. A null row drops, `f` not run. */
  private[columnar] inline def keptOn(a: Int, f: Int => Boolean): Kernel = s =>
    val (x, xo) = (s.ints(a), s.off(a))
    narrowRows(s, a, r => f(x(xo + r)))

  /** Writes `f` over the selected present rows of int register `a` into `d`. Nulls stay null. */
  private[columnar] inline def mapped(a: Int, d: Int, f: Int => Int): Kernel = s =>
    val (x, xo, z, pa, pd) = (s.ints(a), s.off(a), s.ints(d), s.pres(a), s.pres(d))
    if pa == null then rows(s, r => z(r) = f(x(xo + r)))
    else
      rows(
        s,
        r =>
          val on = pa(r)
          pd(r) = on
          if on then z(r) = f(x(xo + r)),
      )

  /** Keeps selected rows of long register `a` that pass `f`. A null row drops, `f` not run. */
  private[columnar] inline def keptOnLong(a: Int, f: Long => Boolean): Kernel = s =>
    val (x, xo) = (s.longs(a), s.off(a))
    narrowRows(s, a, r => f(x(xo + r)))

  /** Writes `f` over the selected present rows of long register `a` into `d`. Nulls stay null. */
  private[columnar] inline def mappedLong(a: Int, d: Int, f: Long => Long): Kernel = s =>
    val (x, xo, z, pa, pd) = (s.longs(a), s.off(a), s.longs(d), s.pres(a), s.pres(d))
    if pa == null then rows(s, r => z(r) = f(x(xo + r)))
    else
      rows(
        s,
        r =>
          val on = pa(r)
          pd(r) = on
          if on then z(r) = f(x(xo + r)),
      )

  /** Keeps selected rows where `a` is present and equal to `want`. */
  private[columnar] def keep(a: Int, want: Byte): Kernel = s =>
    val (x, xo, pa) = (s.bytes(a), s.off(a), s.pres(a))
    if pa == null then narrow(s, r => x(xo + r) == want)
    else narrow(s, r => pa(r) && x(xo + r) == want)

  /** A long computed per row: an int or long register, a constant, or a long op on two such. */
  private[columnar] abstract class Fn:
    def bind(s: State): Unit
    def at(r: Int): Long

  private[columnar] final class IntsFn(reg: Int) extends Fn:
    private var x = Array.emptyIntArray
    private var o = 0
    def bind(s: State): Unit =
      x = s.ints(reg)
      o = s.off(reg)
    def at(r: Int): Long = x(o + r).toLong

  private[columnar] final class LongsFn(reg: Int) extends Fn:
    private var x = Array.emptyLongArray
    private var o = 0
    def bind(s: State): Unit =
      x = s.longs(reg)
      o = s.off(reg)
    def at(r: Int): Long = x(o + r)

  private[columnar] final class ConstFn(value: Long) extends Fn:
    def bind(s: State): Unit = ()
    def at(r: Int): Long = value

  private[columnar] abstract class BinFn(x: Fn, y: Fn) extends Fn:
    def bind(s: State): Unit =
      x.bind(s)
      y.bind(s)

  private[columnar] final class AddFn(x: Fn, y: Fn) extends BinFn(x, y):
    def at(r: Int): Long = checkedLongAdd(x.at(r), y.at(r))

  private[columnar] final class SubFn(x: Fn, y: Fn) extends BinFn(x, y):
    def at(r: Int): Long = checkedLongSub(x.at(r), y.at(r))

  private[columnar] final class MulFn(x: Fn, y: Fn) extends BinFn(x, y):
    def at(r: Int): Long = checkedLongMul(x.at(r), y.at(r))

  /**
   * `x / divisor` for a fixed `divisor` with magnitude at least 2, by multiply and shift, for a
   * long `x`. With `l = ceil(log2 |divisor|)` and `m = ceil(2^(63 + l) / |divisor|)`, which fits
   * 64 unsigned bits, the high word of `|x| * m` shifted right by `l - 1` is `|x| / |divisor|` for
   * every `|x| <= 2^63`. The sign is applied after, so the quotient truncates toward zero like
   * `/`.
   */
  private[columnar] final class DivFn(x: Fn, divisor: Long) extends Fn:
    private val magnitude = BigInt(divisor).abs
    private val shift = (magnitude - 1).bitLength - 1
    private val multiplier = (((BigInt(1) << (64 + shift)) + magnitude - 1) / magnitude).toLong
    def bind(s: State): Unit = x.bind(s)
    def at(r: Int): Long =
      val v = x.at(r)
      if v == Long.MinValue && divisor == -1L then refuseOverflow()
      val a = math.abs(v)
      // The unsigned high word from the signed one (Java 17 has no unsignedMultiplyHigh).
      val high = Math.multiplyHigh(a, multiplier) + (if a < 0 then multiplier else 0L) +
        (if multiplier < 0 then a else 0L)
      val q = high >>> shift
      val sign = (v ^ divisor) >> 63
      (q ^ sign) - sign

  /** The presence arrays of `leaves` this chunk, or null when none can hold a null. */
  private def presences(s: State, leaves: Array[Int]): Array[Array[Boolean]] =
    if leaves.isEmpty then null else leaves.map(s.pres(_))

  private def live(pres: Array[Array[Boolean]], r: Int): Boolean =
    var i = 0
    while i < pres.length && pres(i)(r) do i += 1
    i == pres.length

  /** Writes `fn` into register `d` on the selected rows where every leaf is present. */
  private[columnar] def written(fn: Fn, leaves: Array[Int], d: Int): Kernel = s =>
    fn.bind(s)
    val (ints, longs, pd, pl) = (s.ints(d), s.longs(d), s.pres(d), presences(s, leaves))
    rows(
      s,
      r =>
        val on = pl == null || live(pl, r)
        if pd != null then pd(r) = on
        if on then if ints != null then ints(r) = fn.at(r).toInt else longs(r) = fn.at(r),
    )

  /** A per-row function and the nullable registers it reads. */
  private[columnar] type Leafed = (Fn, Vector[Int])

  /** Keeps selected rows where `a` is absent (null). The absence compare `Ne false` uses it. */
  private[columnar] def absent(a: Int): Kernel = s =>
    val pa = s.pres(a)
    if pa == null then narrow(s, _ => false)
    else narrow(s, r => !pa(r))

  /** Writes `IsNull`: true when `a` is absent, false when present. Never null. */
  private[columnar] def isNull(a: Int, d: Int): Kernel = s =>
    val (pa, z) = (s.pres(a), s.bytes(d))
    rows(s, r => z(r) = if pa == null || pa(r) then 0.toByte else 1.toByte)

  /** One 32-bit half of a long. */
  private[columnar] def half(a: Int, d: Int, high: Boolean): Kernel =
    if high then longs(a, a, d, (x, _) => x >> 32)
    else longs(a, a, d, (x, _) => x & 0xffffffffL)

  /** Writes `IsTrue`: true only when `a` is a present true. Never null. */
  private[columnar] def isTrue(a: Int, d: Int): Kernel = s =>
    val (pa, x, xo, z) = (s.pres(a), s.bytes(a), s.off(a), s.bytes(d))
    if pa == null then rows(s, r => z(r) = if x(xo + r) == 1 then 1.toByte else 0.toByte)
    else rows(s, r => z(r) = if pa(r) && x(xo + r) == 1 then 1.toByte else 0.toByte)

  private def float32ListPass(values: Vector[Float], value: Float): Boolean =
    values.exists(one => FloatOrder.same(value.toDouble, one.toDouble))

  private def decimalListPass(
      value: Long,
      columnScale: Int,
      constants: Vector[Long],
      literalScale: Int,
  ): Boolean =
    constants.exists(c => DecimalRules.compare(value, columnScale, c, literalScale) == 0)

  private def dictHit(mask: Array[Boolean], code: Int): Boolean =
    code >= 0 && code < mask.length && mask(code)

  private inline def anyMatch(count: Int, inline matches: Int => Boolean): Boolean =
    var i = 0
    var found = false
    while i < count && !found do
      if matches(i) then found = true
      i += 1
    found

  /** Keeps selected present rows of Float32 register `a` passing `op` against `constant`. */
  private[columnar] def filterFloat32(a: Int, op: CompareOp, constant: Float): Kernel = s =>
    val (x, xo) = (s.floats(a), s.off(a))
    narrowRows(s, a, r => FloatOrder.passes(op, x(xo + r).toDouble, constant.toDouble))

  /** Keeps selected present rows of Float32 register `a` whose value is in `values`. */
  private[columnar] def filterFloat32List(a: Int, values: Vector[Float]): Kernel = s =>
    val (x, xo) = (s.floats(a), s.off(a))
    narrowRows(s, a, r => float32ListPass(values, x(xo + r)))

  /** Keeps selected present rows of int-like register `a` passing `op` against `constant`. */
  private[columnar] def filterIntLiteral(a: Int, op: CompareOp, constant: Int): Kernel = s =>
    val (x, xo) = (s.ints(a), s.off(a))
    narrowRows(s, a, r => CompareOp.signed(op, java.lang.Integer.compare(x(xo + r), constant)))

  /** Keeps selected present rows of int-like register `a` whose value is in `values`. */
  private[columnar] def filterIntList(a: Int, values: Vector[Int]): Kernel = s =>
    val (x, xo) = (s.ints(a), s.off(a))
    narrowRows(s, a, r => values.contains(x(xo + r)))

  /** Keeps selected present rows of long-like register `a` passing `op` against `constant`. */
  private[columnar] def filterLongLiteral(a: Int, op: CompareOp, constant: Long): Kernel = s =>
    val (x, xo) = (s.longs(a), s.off(a))
    narrowRows(s, a, r => CompareOp.signed(op, java.lang.Long.compare(x(xo + r), constant)))

  /** Keeps selected present rows of long-like register `a` whose value is in `values`. */
  private[columnar] def filterLongList(a: Int, values: Vector[Long]): Kernel = s =>
    val (x, xo) = (s.longs(a), s.off(a))
    narrowRows(s, a, r => values.contains(x(xo + r)))

  /** Keeps selected present rows of decimal register `a` passing `op` against a literal. */
  private[columnar] def filterDecimal(
      a: Int,
      op: CompareOp,
      columnScale: Int,
      constant: Long,
      literalScale: Int,
  ): Kernel = s =>
    val (x, xo) = (s.longs(a), s.off(a))
    narrowRows(
      s,
      a,
      r =>
        CompareOp.signed(
          op,
          DecimalRules.compare(x(xo + r), columnScale, constant, literalScale),
        ),
    )

  /** Keeps selected present rows of decimal register `a` equal to one literal in `constants`. */
  private[columnar] def filterDecimalList(
      a: Int,
      columnScale: Int,
      constants: Vector[Long],
      literalScale: Int,
  ): Kernel = s =>
    val (x, xo) = (s.longs(a), s.off(a))
    narrowRows(s, a, r => decimalListPass(x(xo + r), columnScale, constants, literalScale))

  /** Keeps selected present rows of dictionary register `a` selected (or not) by `mask`. */
  private[columnar] def filterDict(a: Int, mask: Array[Boolean], equal: Boolean): Kernel = s =>
    val (x, xo) = (s.ints(a), s.off(a))
    narrowRows(s, a, r => dictHit(mask, x(xo + r)) == equal)

  private def sameBytes(column: BinaryColumn, row: Int, constant: Array[Byte]): Boolean =
    val start = column.offsets(row)
    val end = column.offsets(row + 1)
    end - start == constant.length &&
    java.util.Arrays.equals(column.bytes, start, end, constant, 0, constant.length)

  // Each has its loop in a method of its own, so it does not run with a value on the stack.
  private def oneOf(constants: Array[Array[Byte]], column: BinaryColumn, row: Int): Boolean =
    anyMatch(constants.length, i => sameBytes(column, row, constants(i)))

  private def oneOf(
      msbs: Vector[Long],
      lssbs: Vector[Long],
      column: UuidColumn,
      row: Int,
  ): Boolean =
    anyMatch(msbs.length, i => column.msbs(row) == msbs(i) && column.lssbs(row) == lssbs(i))

  /** Keeps selected present rows of binary register `a` matching (or not) `constants`. */
  private[columnar] def filterBinary(
      a: Int,
      column: BinaryColumn,
      constants: Array[Array[Byte]],
      equal: Boolean,
  ): Kernel = s =>
    val xo = s.off(a)
    narrowRows(
      s,
      a,
      r => oneOf(constants, column, xo + r) == equal,
    )

  /** Keeps selected present rows of uuid register `a` matching (or not) the pairs. */
  private[columnar] def filterUuid(
      a: Int,
      column: UuidColumn,
      msbs: Vector[Long],
      lssbs: Vector[Long],
      equal: Boolean,
  ): Kernel = s =>
    val xo = s.off(a)
    narrowRows(
      s,
      a,
      r => oneOf(msbs, lssbs, column, xo + r) == equal,
    )

  private[columnar] def fnCompare(op: CompareOp, a: Leafed, b: Leafed, d: Int): Kernel =
    val ((x, _), (y, _)) = op match
      case CompareOp.Lt | CompareOp.Le => (b, a)
      case _ => (a, b)
    val leaves = (a._2 ++ b._2).distinct.toArray
    op match
      case CompareOp.Gt | CompareOp.Lt => fnTest(x, y, leaves, d, _ > _)
      case CompareOp.Ge | CompareOp.Le => fnTest(x, y, leaves, d, _ >= _)
      case CompareOp.Eq => fnTest(x, y, leaves, d, _ == _)
      case CompareOp.Ne => fnTest(x, y, leaves, d, _ != _)
      case CompareOp.Like | CompareOp.Unlike =>
        throw new IllegalArgumentException("a pattern is not ordered")

  /** A compare of two per-row ints, written as 0/1 into `d`, or with `d < 0` as a selection. */
  private inline def fnTest(
      x: Fn,
      y: Fn,
      leaves: Array[Int],
      d: Int,
      inline f: (Long, Long) => Boolean,
  ): Kernel = s =>
    x.bind(s)
    y.bind(s)
    val pl = presences(s, leaves)
    if d >= 0 then
      val (z, pd) = (s.bytes(d), s.pres(d))
      rows(
        s,
        r =>
          val on = pl == null || live(pl, r)
          if pd != null then pd(r) = on
          if on then z(r) = if f(x.at(r), y.at(r)) then 1 else 0,
      )
    else if pl == null then narrow(s, r => f(x.at(r), y.at(r)))
    else narrow(s, r => live(pl, r) && f(x.at(r), y.at(r)))
