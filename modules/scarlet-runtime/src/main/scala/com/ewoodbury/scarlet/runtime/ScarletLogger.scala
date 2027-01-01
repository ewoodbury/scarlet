package com.ewoodbury.scarlet.runtime

/**
 * Logging on the JDK's built-in [[java.lang.System.Logger]], so the library needs no logging
 * dependency or backend. Messages are by-name: a disabled level never builds the message string.
 * The default JUL console handler prints INFO and above. The JDK sets up its logging on the first
 * line, not when an object that can log is made.
 */
private[scarlet] final class ScarletLogger(name: String):
  import System.Logger.Level

  private lazy val underlying: System.Logger = System.getLogger(name)

  def debug(message: => String): Unit = log(Level.DEBUG, message)

  def info(message: => String): Unit = log(Level.INFO, message)

  def warn(message: => String): Unit = log(Level.WARNING, message)

  def warn(message: => String, thrown: Throwable): Unit =
    if underlying.isLoggable(Level.WARNING) then underlying.log(Level.WARNING, message, thrown)

  def error(message: => String): Unit = log(Level.ERROR, message)

  def error(message: => String, thrown: Throwable): Unit =
    if underlying.isLoggable(Level.ERROR) then underlying.log(Level.ERROR, message, thrown)

  private def log(level: Level, message: => String): Unit =
    if underlying.isLoggable(level) then underlying.log(level, message)

private[scarlet] object ScarletLogger:

  /** A logger with the given name. */
  def named(name: String): ScarletLogger = new ScarletLogger(name)
