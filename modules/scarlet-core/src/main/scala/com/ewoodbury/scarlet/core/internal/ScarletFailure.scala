package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.{ScarletUnsupportedFailure, ScarletUserFailure}

/**
 * Builds a user failure or an unsupported failure. The caller names the trait. The message is the
 * caller's text, unchanged, and is not inspected.
 */
private[scarlet] object ScarletFailure:

  def user(message: String): ScarletUserFailure = new ScarletUserFailure(message)

  /** A user failure that keeps `cause`, such as a parser exception. */
  def user(message: String, cause: Throwable): ScarletUserFailure =
    val failure = new ScarletUserFailure(message)
    val _ = failure.initCause(cause)
    failure

  def unsupported(message: String): ScarletUnsupportedFailure =
    new ScarletUnsupportedFailure(message)

  /** An unsupported failure that keeps `cause`, such as a parser exception. */
  def unsupported(message: String, cause: Throwable): ScarletUnsupportedFailure =
    val failure = new ScarletUnsupportedFailure(message)
    val _ = failure.initCause(cause)
    failure
