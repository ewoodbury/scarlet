package com.ewoodbury.scarlet.javaapi.internal

import java.lang.invoke.{MethodHandle, MethodHandles}
import java.util.concurrent.atomic.AtomicReference

import com.ewoodbury.scarlet.core.CancellationToken
import com.ewoodbury.scarlet.javaapi.Cancellation

/** Installed from `Cancellation`'s companion so the private field stays JVM-private. */
private[javaapi] object CancellationHandles:
  private val lookup = new AtomicReference[Option[MethodHandles.Lookup]](None)
  private val getter = new AtomicReference[Option[MethodHandle]](None)

  private def ensureInstalled(): Unit =
    if getter.get().isEmpty then
      val _: Class[?] = Class.forName("com.ewoodbury.scarlet.javaapi.Cancellation$")

  private[javaapi] def install(value: MethodHandles.Lookup): Unit =
    val privileged = MethodHandles.privateLookupIn(classOf[Cancellation], value)
    lookup.set(Some(privileged))
    getter.set(
      Some(
        privileged.findGetter(
          classOf[Cancellation],
          "token",
          classOf[CancellationToken],
        ),
      ),
    )

  private[javaapi] def token(handle: Cancellation): CancellationToken =
    ensureInstalled()
    getter
      .get()
      .getOrElse(throw new IllegalStateException("lookup was not installed"))
      .invoke(handle) match
      case found: CancellationToken => found
      case _ => throw new IllegalStateException("a Cancellation is missing its token")
