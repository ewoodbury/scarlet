package com.ewoodbury.scarlet.core.internal

/**
 * `require` without a closure for the message. `Predef.require` takes it by name, so each call
 * site makes the JVM build one class when it first runs, also when the condition holds. That is
 * 0.05 to 0.1 ms each, and a first query passes dozens of them. Import [[Check.require]] in code
 * that every query runs through. The exception and its message are the ones of `Predef.require`.
 */
private[scarlet] object Check:

  inline def require(inline condition: Boolean, inline message: String): Unit =
    if !condition then throw refused(message)

  def refused(message: String): IllegalArgumentException =
    new IllegalArgumentException("requirement failed: ".concat(message))
