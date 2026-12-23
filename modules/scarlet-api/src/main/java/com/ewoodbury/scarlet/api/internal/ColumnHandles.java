package com.ewoodbury.scarlet.api.internal;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;

import com.ewoodbury.scarlet.api.Column;
import com.ewoodbury.scarlet.core.WideInput;

/**
 * Package-private bridge from {@code api.internal} to {@code Column}'s JVM-private {@code make}
 * and {@code read}. {@code Column} installs its lookup here. Callers in package {@code api} keep
 * using the package-private {@code ColumnBridge}.
 */
public final class ColumnHandles {
  private static volatile MethodHandles.Lookup lookup;
  private static volatile MethodHandle make;
  private static volatile MethodHandle read;

  private ColumnHandles() {}

  /** Called from {@code Column}'s initializer. Not a factory and not part of the public API. */
  public static void install(MethodHandles.Lookup value) {
    lookup = value;
  }

  private static void bind() {
    if (make != null) {
      return;
    }
    synchronized (ColumnHandles.class) {
      if (make != null) {
        return;
      }
      try {
        Class.forName("com.ewoodbury.scarlet.api.Column");
        MethodHandles.Lookup installed = lookup;
        if (installed == null) {
          throw new IllegalStateException("Column lookup was not installed");
        }
        MethodHandle made =
            installed.findStatic(
                Column.class, "make", MethodType.methodType(Column.class, WideInput.class));
        MethodHandle loaded =
            installed.findStatic(
                Column.class, "read", MethodType.methodType(WideInput.class, Column.class));
        read = loaded;
        make = made;
      } catch (Throwable thrown) {
        throw new IllegalStateException(thrown);
      }
    }
  }

  static Column make(WideInput input) {
    bind();
    try {
      return (Column) make.invokeExact(input);
    } catch (Throwable thrown) {
      throw new IllegalStateException(thrown);
    }
  }

  static WideInput input(Column column) {
    bind();
    try {
      return (WideInput) read.invokeExact(column);
    } catch (Throwable thrown) {
      throw new IllegalStateException(thrown);
    }
  }
}
