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
 * A resource limit. [[MemoryLimitExceededException]] is the public one. A spill that cannot split
 * a hot key is the same trait and is still an [[IllegalArgumentException]]; its class is
 * `private[scarlet]`.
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

/** Builds the classified failures. Messages are the caller's text, unchanged. */
private[scarlet] object ScarletFailure:

  /** A user failure when `message` does not say the request is unsupported. */
  def classified(message: String): IllegalArgumentException =
    if refused(message) then new ScarletUnsupportedFailure(message)
    else new ScarletUserFailure(message)

  /** Like [[classified]], keeping `cause` (a parse failure's parser exception). */
  def classified(message: String, cause: Throwable): IllegalArgumentException =
    val failure = classified(message)
    val _ = failure.initCause(cause)
    failure

  def user(message: String): ScarletUserFailure = new ScarletUserFailure(message)

  def unsupported(message: String): ScarletUnsupportedFailure =
    new ScarletUnsupportedFailure(message)

  private def refused(message: String): Boolean =
    Option(message).exists(text => text.contains("not supported"))
