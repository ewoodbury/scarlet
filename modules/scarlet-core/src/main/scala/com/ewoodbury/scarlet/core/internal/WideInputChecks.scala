package com.ewoodbury.scarlet.core.internal

import java.util.Arrays

import scala.annotation.tailrec

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.Check.require

/** Length, presence, and decimal-precision validation shared by the `WideInput` builders. */
private[scarlet] object WideInputChecks:

  private[scarlet] def allSet(flags: Array[Boolean]): Boolean =
    @tailrec
    def loop(index: Int): Boolean =
      if index >= flags.length then true
      else if !flags(index) then false
      else loop(index + 1)
    loop(0)

  private[scarlet] def requireNoNull[A <: AnyRef](name: String, values: Array[A]): Unit =
    @tailrec
    def check(index: Int): Unit =
      if (index < values.length) then
        if (!java.util.Objects.nonNull(values(index))) then
          throw new IllegalArgumentException(
            s"requirement failed: column $name stores null in the value array",
          )
        check(index + 1)
    check(0)

  private[scarlet] def decimalsFit(
      values: Array[Long],
      present: Array[Boolean],
      precision: Int,
  ): Boolean =
    val limit = DecimalRules.pow10(math.min(precision, DecimalRules.MaxPrecision))
    val low = -limit
    @tailrec
    def loop(index: Int): Boolean =
      if index + 4 <= values.length then
        val v0 = values(index)
        val v1 = values(index + 1)
        val v2 = values(index + 2)
        val v3 = values(index + 3)
        val ok0 = !present(index) || (if v0 >= 0L then v0 < limit else v0 > low)
        val ok1 = !present(index + 1) || (if v1 >= 0L then v1 < limit else v1 > low)
        val ok2 = !present(index + 2) || (if v2 >= 0L then v2 < limit else v2 > low)
        val ok3 = !present(index + 3) || (if v3 >= 0L then v3 < limit else v3 > low)
        if ok0 && ok1 && ok2 && ok3 then loop(index + 4) else false
      else if index >= values.length then true
      else if !present(index) then loop(index + 1)
      else
        val value = values(index)
        (if value >= 0L then value < limit else value > low) && loop(index + 1)
    loop(0)

  private[scarlet] def decimalsFitDense(values: Array[Long], precision: Int): Boolean =
    val limit = DecimalRules.pow10(math.min(precision, DecimalRules.MaxPrecision))
    val low = -limit
    @tailrec
    def loop(index: Int): Boolean =
      if index + 4 <= values.length then
        val v0 = values(index)
        val v1 = values(index + 1)
        val v2 = values(index + 2)
        val v3 = values(index + 3)
        val ok0 = if v0 >= 0L then v0 < limit else v0 > low
        val ok1 = if v1 >= 0L then v1 < limit else v1 > low
        val ok2 = if v2 >= 0L then v2 < limit else v2 > low
        val ok3 = if v3 >= 0L then v3 < limit else v3 > low
        if ok0 && ok1 && ok2 && ok3 then loop(index + 4) else false
      else if index >= values.length then true
      else
        val value = values(index)
        (if value >= 0L then value < limit else value > low) && loop(index + 1)
    loop(0)

  /**
   * True when every present value has at most 18 digits. Refuses one that needs more than
   * `precision`, and zeroes the absent slots so the low array alone can hold the column.
   */
  private[scarlet] def narrowDecimals(
      highs: Array[Long],
      lows: Array[Long],
      present: Array[Boolean],
      precision: Int,
  ): Boolean =
    @tailrec
    def loop(index: Int, narrow: Boolean): Boolean =
      if index >= present.length then narrow
      else if !present(index) then
        highs(index) = 0L
        lows(index) = 0L
        loop(index + 1, narrow)
      else
        if !Decimal38.fits(highs(index), lows(index), precision) then Decimal38.refuse(precision)
        loop(index + 1, narrow && Decimal38.narrow(highs(index), lows(index)))
    loop(0, narrow = true)

  private[scarlet] def requireDecimalsFit(
      values: Array[Long],
      present: Array[Boolean],
      precision: Int,
  ): Unit =
    require(
      decimalsFit(values, present, precision),
      s"decimal value does not fit precision $precision",
    )

  /** The presence flags of a fully present column can be a shared array longer than its rows. */
  private[scarlet] def requireRows(
      name: String,
      values: Int,
      present: Int,
      fullyPresent: Boolean,
  ): Unit =
    requireLength(name, values, if fullyPresent && present > values then values else present)

  private[scarlet] def requireLength(name: String, values: Int, present: Int): Unit =
    require(name.nonEmpty, "column name must not be empty")
    require(values == present, s"column $name presence length $present does not match $values")

  private[scarlet] def allPresent(length: Int): Array[Boolean] =
    val bits = new Array[Boolean](length)
    Arrays.fill(bits, true)
    bits

end WideInputChecks
