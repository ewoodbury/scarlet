package com.ewoodbury.scarlet.api;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;

import com.ewoodbury.scarlet.core.internal.WideInput;

/**
 * Builds a {@code Column} and reads its input without a public {@code Column(WideInput)} or {@code
 * input()} member.
 */
final class ColumnBridge {
  private static volatile MethodHandle make;
  private static volatile MethodHandle read;

  private ColumnBridge() {}

  private static void bind() {
    if (make != null) {
      return;
    }
    synchronized (ColumnBridge.class) {
      if (make != null) {
        return;
      }
      try {
        Class.forName("com.ewoodbury.scarlet.api.Column");
        MethodHandles.Lookup lookup = ColumnHook.lookup;
        if (lookup == null) {
          throw new IllegalStateException("Column lookup was not installed");
        }
        MethodHandle made =
            lookup.findStatic(
                Column.class, "make", MethodType.methodType(Column.class, WideInput.class));
        MethodHandle loaded =
            lookup.findStatic(
                Column.class, "read", MethodType.methodType(WideInput.class, Column.class));
        read = loaded;
        make = made;
      } catch (Throwable thrown) {
        throw new IllegalStateException(thrown);
      }
    }
  }

  @SuppressWarnings("unchecked")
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
