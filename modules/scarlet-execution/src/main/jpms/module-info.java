// No exports. The api module loads this module's service provider on the module path.
// TableScanRun loads ParquetAggregates by Class.forName when parquet is present; requires static
// records that optional edge without a hard dependency.
module com.ewoodbury.scarlet.execution {
  requires com.ewoodbury.scarlet.api;
  requires com.ewoodbury.scarlet.core;
  requires com.ewoodbury.scarlet.runtime;
  requires com.ewoodbury.scarlet.columnar;
  requires static com.ewoodbury.scarlet.parquet;
  requires jdk.jfr;
  requires scala.library;

  provides com.ewoodbury.scarlet.api.internal.ExecutionModuleSpi with
      com.ewoodbury.scarlet.execution.ExecutionModuleProvider;
}
