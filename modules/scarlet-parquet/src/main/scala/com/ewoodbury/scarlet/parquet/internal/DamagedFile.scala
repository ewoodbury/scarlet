package com.ewoodbury.scarlet.parquet.internal

import com.ewoodbury.scarlet.core.internal.ScarletFailure

/** The failure of a file whose bytes do not follow the format. */
private[parquet] object DamagedFile:

  /**
   * Runs `body`, which reads bytes of the file and nothing else. The decoders check what they can
   * at little cost. A length or offset that is wrong in another way ends outside an array, and
   * this makes that a failure of the file.
   */
  def guard[A](where: => String)(body: => A): A =
    try body
    catch
      case error: (IndexOutOfBoundsException | NegativeArraySizeException | ArithmeticException) =>
        throw ScarletFailure.user(s"$where: the file is damaged", error)
