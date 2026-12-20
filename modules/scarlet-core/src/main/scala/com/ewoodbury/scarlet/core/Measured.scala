package com.ewoodbury.scarlet.core

/**
 * The result of one measured action together with the metrics of the run that produced it: the
 * same value the plain action returns, and what that run cost. See [[ExecutionMetrics]] for what
 * each counter means.
 */
final case class Measured[+A](result: A, metrics: ExecutionMetrics)
