package com.ewoodbury.scarlet.columnar.internal

/**
 * Text forms shared by the strict and the `TRY_CAST` casts: a `0x` integer and underscores as
 * digit separators, both of which DuckDB accepts in numeric text.
 */
private[scarlet] object WideNumberText:

  def hexInteger(body: String): Option[java.math.BigInteger] =
    val negative = body.startsWith("-")
    val digits = if (body.startsWith("+") || negative) then body.substring(1) else body
    if (digits.length > 2 && digits.startsWith("0x") && digits.substring(2).forall(isHex)) then
      val value = new java.math.BigInteger(digits.substring(2), 16)
      Some(if negative then value.negate() else value)
    else None

  private def isHex(ch: Char): Boolean =
    (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f') || (ch >= 'A' && ch <= 'F')

  def dropUnderscores(body: String): String = body.replace("_", "")
