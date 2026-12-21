package com.ewoodbury.scarlet.core

import java.util.concurrent.CancellationException

/**
 * A failure Scarlet has classified for a host. Every category is [[NonRetryable]]: a
 * [[RetryPolicy]] does not retry it, even when the JDK superclass is listed in
 * `retryableExceptions`.
 *
 * The categories are traits because Java allows one superclass. Existing failures keep the
 * superclass a host already catches:
 *
 *   - user input, SQL syntax, and schema mismatch stay an [[IllegalArgumentException]]
 *   - an unsupported request stays an [[IllegalArgumentException]]
 *   - a memory limit stays an [[IllegalArgumentException]]
 *   - cancellation stays a [[java.util.concurrent.CancellationException]]
 *   - a query timeout stays a [[java.util.concurrent.TimeoutException]]
 *
 * Scala catches the trait. Java catches that JDK superclass, or the concrete class named below,
 * and can test the trait with `instanceof`. A plain [[java.util.concurrent.TimeoutException]] that
 * does not carry [[ScarletCancelledException]] stays retryable.
 *
 * A closed-kernel refusal stays a private `RuntimeException` with [[NonRetryable]]. It is not this
 * trait: its class lives in the columnar module and its superclass does not change.
 */
trait ScarletException extends NonRetryable

/**
 * A bad argument, SQL syntax error, or schema mismatch.
 *
 * Catch this, or [[IllegalArgumentException]]. The message is unchanged. Retrying it does not
 * succeed.
 */
trait ScarletUserException extends ScarletException

/**
 * A request the engine does not support: an unsupported statement, function, or plan shape.
 *
 * Catch this, or [[IllegalArgumentException]]. The message is unchanged. Retrying it does not
 * succeed.
 */
trait ScarletUnsupportedException extends ScarletException

/**
 * A resource limit. [[MemoryLimitExceededException]] and [[RowLimitExceededException]] are the
 * public ones. A spill that cannot split a hot key is the same trait and is still an
 * [[IllegalArgumentException]]; its class is `private[scarlet]`.
 *
 * Catch this, or [[IllegalArgumentException]]. Retrying it does not succeed.
 */
trait ScarletResourceException extends ScarletException

/**
 * Cancellation or a query timeout.
 *
 * [[ScarletCancellationException]] is what [[CancellationToken.cancel]] fires. A query timeout is
 * a private class that is still a [[java.util.concurrent.TimeoutException]] and also this trait.
 * Catch this, or the JDK type. Neither is retried. A timeout that is only a
 * [[java.util.concurrent.TimeoutException]] is not this trait and stays retryable.
 */
trait ScarletCancelledException extends ScarletException

/** User input, SQL syntax, or a schema mismatch. Still an [[IllegalArgumentException]]. */
final class ScarletUserFailure(message: String)
    extends IllegalArgumentException(message)
    with ScarletUserException

/** An unsupported statement, function, or plan shape. Still an [[IllegalArgumentException]]. */
final class ScarletUnsupportedFailure(message: String)
    extends IllegalArgumentException(message)
    with ScarletUnsupportedException

/**
 * The failure [[CancellationToken.cancel]] records. Still a
 * [[java.util.concurrent.CancellationException]], message `query cancelled`.
 */
final class ScarletCancellationException(message: String)
    extends CancellationException(message)
    with ScarletCancelledException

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
