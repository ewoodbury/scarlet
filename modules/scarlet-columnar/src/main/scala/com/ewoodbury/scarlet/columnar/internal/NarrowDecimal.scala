package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.DecimalRules

/**
 * Exact decimal add, subtract, and multiply inside a [[NarrowPipeline]] pass.
 *
 * A constant operand stays one number, so `1 - discount` reads one column. The null-free loops
 * test the whole chunk for a result that does not fit and only then evaluate row by row, so a
 * refusal is raised by [[DecimalRules]] with its own message.
 */
@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.Null", "org.wartremover.warts.Equals"),
)
private[columnar] object NarrowDecimal:
  import NarrowKernels.{Kernel, State, rows}

  /** One operand: a register of unscaled longs, or with `reg < 0` the constant `value`. */
  final case class Side(reg: Int, value: Long, precision: Int, scale: Int):
    def fixed: Boolean = reg < 0
    def values(s: State): Array[Long] = if fixed then null else s.longs(reg)
    def offset(s: State): Int = if fixed then 0 else s.off(reg)
    def present(s: State): Array[Boolean] = if fixed then null else s.pres(reg)

  /** Writes `left op right` at `precision` and `scale` into `d`. `op` is not a divide. */
  def arithmetic(
      op: DecimalRules.Op,
      left: Side,
      right: Side,
      precision: Int,
      scale: Int,
      d: Int,
  ): Kernel =
    val tight = op match
      case DecimalRules.Op.Multiply => product(left, right, precision)
      case DecimalRules.Op.AddCapped => sum(left, right, 1L, precision, scale)
      case DecimalRules.Op.SubtractCapped => sum(left, right, -1L, precision, scale)
      case DecimalRules.Op.Divide => throw new IllegalArgumentException("a divide is not fused")
    s =>
      val (pa, pb) = (left.present(s), right.present(s))
      val whole = pa == null && pb == null
      if !whole then
        val pd = s.pres(d)
        rows(s, r => pd(r) = (pa == null || pa(r)) && (pb == null || pb(r)))
      if !whole || !tight(s, s.longs(d)) then
        val (x, xo, y, yo) = (left.values(s), left.offset(s), right.values(s), right.offset(s))
        val (pd, out) = (s.pres(d), s.longs(d))
        rows(
          s,
          r =>
            if whole || pd(r) then
              out(r) = DecimalRules.apply(
                op,
                if x == null then left.value else x(xo + r),
                left.scale,
                if y == null then right.value else y(yo + r),
                right.scale,
                precision,
                scale,
              ),
        )

  /** Fills `out` for the selected rows; false when some row may not fit. */
  private type Tight = (State, Array[Long]) => Boolean

  private val never: Tight = (_, _) => false

  private def product(left: Side, right: Side, precision: Int): Tight =
    val limit = DecimalRules.pow10(precision) - 1L
    if left.fixed && right.fixed then never
    else if left.fixed then scaled(right, left.value, limit)
    else if right.fixed then scaled(left, right.value, limit)
    else
      (s, out) =>
        val (x, xo, y, yo) = (left.values(s), left.offset(s), right.values(s), right.offset(s))
        var room = 0L
        var xs = 0L
        var ys = 0L
        rows(
          s,
          r =>
            val a = x(xo + r)
            val b = y(yo + r)
            val low = a * b
            xs |= a ^ (a >> 63)
            ys |= b ^ (b >> 63)
            room |= (limit - low) | (limit + low)
            out(r) = low,
        )
        // With this many leading zeros between them no product reaches 2^63.
        room >= 0L &&
        java.lang.Long.numberOfLeadingZeros(xs) + java.lang.Long.numberOfLeadingZeros(ys) >= 66

  private def scaled(side: Side, factor: Long, limit: Long): Tight =
    val spare = java.lang.Long.numberOfLeadingZeros(factor ^ (factor >> 63))
    (s, out) =>
      val (x, xo) = (side.values(s), side.offset(s))
      var room = 0L
      var xs = 0L
      rows(
        s,
        r =>
          val a = x(xo + r)
          val low = a * factor
          xs |= a ^ (a >> 63)
          room |= (limit - low) | (limit + low)
          out(r) = low,
      )
      room >= 0L && java.lang.Long.numberOfLeadingZeros(xs) + spare >= 66

  private def sum(left: Side, right: Side, sign: Long, precision: Int, scale: Int): Tight =
    val limit = DecimalRules.pow10(precision) - 1L
    val leftGap = scale - left.scale
    val rightGap = scale - right.scale
    // Each aligned side is then below 10^18, so neither it nor the sum passes 64 bits.
    val bounded = left.precision + leftGap <= DecimalRules.MaxPrecision &&
      right.precision + rightGap <= DecimalRules.MaxPrecision
    if !bounded || (left.fixed && right.fixed) then never
    else
      val leftFactor = DecimalRules.pow10(leftGap)
      val rightFactor = DecimalRules.pow10(rightGap) * sign
      if left.fixed then shifted(right, rightFactor, left.value * leftFactor, limit)
      else if right.fixed then shifted(left, leftFactor, right.value * rightFactor, limit)
      else
        (s, out) =>
          val (x, xo, y, yo) = (left.values(s), left.offset(s), right.values(s), right.offset(s))
          var room = 0L
          rows(
            s,
            r =>
              val total = x(xo + r) * leftFactor + y(yo + r) * rightFactor
              room |= (limit - total) | (limit + total)
              out(r) = total,
          )
          room >= 0L

  private def shifted(side: Side, factor: Long, offset: Long, limit: Long): Tight =
    (s, out) =>
      val (x, xo) = (side.values(s), side.offset(s))
      var room = 0L
      rows(
        s,
        r =>
          val total = x(xo + r) * factor + offset
          room |= (limit - total) | (limit + total)
          out(r) = total,
      )
      room >= 0L
