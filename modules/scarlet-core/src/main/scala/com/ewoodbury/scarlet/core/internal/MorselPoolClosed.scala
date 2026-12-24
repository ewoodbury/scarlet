package com.ewoodbury.scarlet.core.internal

import java.util.concurrent.RejectedExecutionException

import com.ewoodbury.scarlet.core.NonRetryable

private[scarlet] final class MorselPoolClosed
    extends RejectedExecutionException("morsel pool closed")
    with NonRetryable
