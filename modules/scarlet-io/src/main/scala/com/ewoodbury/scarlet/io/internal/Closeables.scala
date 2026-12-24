package com.ewoodbury.scarlet.io.internal

/** Shared close-on-failure handling for readers and sources. */
private[io] object Closeables:

  /**
   * Closes `resource` after a failure and rethrows `error`, keeping a close failure suppressed.
   */
  def closeAfterFailure(resource: AutoCloseable, error: Throwable): Nothing =
    try resource.close()
    catch case closing => error.addSuppressed(closing)
    throw error
