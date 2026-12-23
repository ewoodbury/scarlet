package com.ewoodbury.scarlet.api;

import java.lang.invoke.MethodHandles;

/** Package-private holder. The class initializer of {@code Column} publishes its lookup here. */
final class ColumnHook {
  static MethodHandles.Lookup lookup;

  private ColumnHook() {}

  static void install(MethodHandles.Lookup value) {
    lookup = value;
  }
}
