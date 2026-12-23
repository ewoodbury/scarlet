// No exports. TableScanRun loads ParquetAggregates by Class.forName when parquet is present.
// requires static records that optional edge without a hard dependency. The reverse edge,
// api -> ExecutionModuleInit, cannot be a requires: execution already requires api.
module com.ewoodbury.scarlet.execution {
  requires com.ewoodbury.scarlet.api;
  requires com.ewoodbury.scarlet.core;
  requires com.ewoodbury.scarlet.runtime;
  requires com.ewoodbury.scarlet.columnar;
  requires static com.ewoodbury.scarlet.parquet;
  requires scala.library;
}
