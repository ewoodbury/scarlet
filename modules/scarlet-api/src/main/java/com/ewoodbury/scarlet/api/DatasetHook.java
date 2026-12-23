package com.ewoodbury.scarlet.api;

import java.lang.invoke.MethodHandles;

/** Package-private holder. The class initializer of {@code Dataset} publishes its lookup here. */
final class DatasetHook {
  static MethodHandles.Lookup lookup;

  private DatasetHook() {}

  static void install(MethodHandles.Lookup value) {
    lookup = value;
  }
}
