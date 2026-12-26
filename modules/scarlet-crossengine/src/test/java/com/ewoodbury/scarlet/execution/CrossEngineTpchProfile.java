package com.ewoodbury.scarlet.execution;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Supplier;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

/**
 * Assignment 445/462. Times Apache Spark local mode and Trino against the same TPC-H SF1
 * Parquet files {@code DuckDbProfile} uses, with DuckDB as the correctness oracle. Query
 * text comes from DuckDB {@code tpch_queries()}, exactly as {@code DuckDbProfile} reads
 * it, so every engine runs identical SQL. The Parquet files are never regenerated here.
 *
 * <p>Spark runs embedded ({@code local[SPARK_THREADS]}, default 8) over temp views built
 * from the Parquet files. Trino runs over JDBC when {@code TRINO_JDBC_URL} is set
 * (external tables must be pre-registered in the Trino catalog); without it Trino is
 * reported as skipped and the harness still exits 0. Scarlet timings come from a separate
 * {@code DuckDbProfile} run; this harness prints DuckDB, Spark, and Trino columns keyed
 * by query name.
 *
 * <p>Run: {@code sbt "scarlet-crossengine/Test/runMain
 * com.ewoodbury.scarlet.execution.CrossEngineTpchProfile"} with {@code PROFILE_DIR} set
 * to the directory holding the {@code tpch-sf-1.0} parquet files (as {@code DuckDbProfile}
 * uses). This project is not aggregated, so CI never resolves or compiles it.
 */
public final class CrossEngineTpchProfile {

  private static final List<String> TPCH_TABLES = List.of(
      "customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier");

  private CrossEngineTpchProfile() {}

  private record Settings(
      int threads, int sparkThreads, int warmup, int rounds, Path dir, String trinoUrl) {}

  private record NamedSql(String name, String sql) {}

  private record EngineResult(String name, double p50Ms, String status) {}

  /** Oracle outcome: rows on success, or the failure's simple name and message. */
  private static final class OracleResult {
    final List<List<String>> rows;
    final String error;

    OracleResult(List<List<String>> rows) {
      this.rows = rows;
      this.error = null;
    }

    OracleResult(Throwable error) {
      this.rows = null;
      this.error = error.getClass().getSimpleName() + ": "
          + String.valueOf(error.getMessage());
    }

    boolean ok() {
      return error == null;
    }
  }

  private record Timed<T>(double p50Ms, T last) {}

  public static void main(String[] args) throws Exception {
    Settings settings = readSettings();
    Path dir = settings.dir().resolve("tpch-sf-1.0");
    if (!Files.exists(dir.resolve("lineitem.parquet"))) {
      System.err.println("missing TPC-H Parquet files in " + dir + "; run DuckDbProfile first");
      System.exit(2);
    }
    if ("1".equals(System.getenv("CROSS_ENGINE_SPARK_CHILD"))) {
      DuckQueries duck = duckQueries(settings);
      List<EngineResult> results = runSpark(settings, dir, duck.queries(), duck.oracle());
      writeSparkResults(
          System.getenv().getOrDefault("CROSS_ENGINE_SPARK_OUT", "spark-results.tsv"), results);
      return;
    }
    DuckQueries duck = duckQueries(settings);
    List<EngineResult> duckResults = timeDuckOracle(settings, duck);
    List<EngineResult> sparkResults = runSparkInChildJvm(settings, duck.queries());
    if (settings.trinoUrl() == null) {
      System.out.println("trino: skipped (TRINO_JDBC_URL not set)");
    }
    List<EngineResult> trinoResults = runTrino(settings, duck.queries(), duck.oracle());
    printTable(duck.queries(), duckResults, sparkResults, trinoResults);
  }

  private record DuckQueries(
      List<NamedSql> queries, Map<String, OracleResult> oracle) {}

  /**
   * Spark 4 needs {@code --add-opens} that the (unforked) sbt JVM cannot gain, so the Spark
   * comparison runs in a child {@code java} process with the same classpath; results come
   * back through a TSV file. {@code Test / fork} stays false.
   */
  private static List<EngineResult> runSparkInChildJvm(
      Settings settings, List<NamedSql> queries) throws Exception {
    Path outFile = settings.dir().resolve("spark-results.tsv").toAbsolutePath();
    String javaBin = childJavaBinary();
    List<String> command = new ArrayList<>();
    command.add(javaBin);
    command.add("-Xmx4g");
    for (String module : List.of(
        "java.base/java.lang", "java.base/java.lang.invoke", "java.base/java.lang.reflect",
        "java.base/java.io", "java.base/java.net", "java.base/java.nio", "java.base/java.util",
        "java.base/java.util.concurrent", "java.base/java.security.auth", "java.base/sun.nio.ch",
        "java.base/sun.nio.cs", "java.base/sun.security.action", "java.base/sun.util.calendar")) {
      command.add("--add-opens=" + module + "=ALL-UNNAMED");
    }
    command.add("-cp");
    command.add(childClasspath());
    command.add(CrossEngineTpchProfile.class.getName());
    ProcessBuilder builder = new ProcessBuilder(command);
    builder.environment().put("CROSS_ENGINE_SPARK_CHILD", "1");
    builder.environment().put("CROSS_ENGINE_SPARK_OUT", outFile.toString());
    builder.inheritIO();
    int exitCode = builder.start().waitFor();
    if (exitCode != 0) {
      List<EngineResult> failed = new ArrayList<>();
      for (NamedSql query : queries) {
        failed.add(new EngineResult(
            query.name(), Double.NaN, "mismatch spark child JVM exit " + exitCode));
      }
      return failed;
    }
    return readSparkResults(outFile, queries);
  }

  /** {@code java.class.path} under sbt holds only the launcher jar, so rebuild the
   * classpath from the URLClassLoader chain that loaded this class. */
  private static String childClasspath() {
    List<String> urls = new ArrayList<>();
    ClassLoader loader = Thread.currentThread().getContextClassLoader();
    while (loader != null) {
      if (loader instanceof URLClassLoader urlLoader) {
        for (URL url : urlLoader.getURLs()) {
          urls.add(url.getPath());
        }
      }
      loader = loader.getParent();
    }
    return String.join(java.io.File.pathSeparator, new java.util.LinkedHashSet<>(urls));
  }

  /** Prefer a JDK 17 {@code java} when one is discoverable: Hadoop's
   * {@code UserGroupInformation} calls {@code Subject.getSubject()}, which JDK 24+
   * rejects, so Spark 4 cannot start on the sbt JVM's JDK. Falls back to the current
   * JVM's {@code java}. */
  private static String childJavaBinary() {
    String envHome = System.getenv("CROSS_ENGINE_JAVA_HOME");
    if (envHome != null && Files.isExecutable(Paths.get(envHome, "bin", "java"))) {
      return Paths.get(envHome, "bin", "java").toString();
    }
    try {
      Process process = new ProcessBuilder("/usr/libexec/java_home", "-v", "17").start();
      try (BufferedReader reader =
          new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
        String home = reader.readLine();
        process.waitFor();
        if (home != null && Files.isExecutable(Paths.get(home, "bin", "java"))) {
          return Paths.get(home, "bin", "java").toString();
        }
      }
    } catch (IOException | InterruptedException ignored) {
      // Fall through to the current JVM's java.
    }
    return Paths.get(System.getProperty("java.home"), "bin", "java").toString();
  }

  private static void writeSparkResults(String path, List<EngineResult> results)
      throws IOException {
    List<String> lines = new ArrayList<>();
    for (EngineResult result : results) {
      lines.add(result.name() + "\t" + String.valueOf(result.p50Ms()) + "\t" + result.status());
    }
    Files.write(Paths.get(path), lines, StandardCharsets.UTF_8);
  }

  private static List<EngineResult> readSparkResults(Path path, List<NamedSql> queries) {
    Map<String, EngineResult> parsed = new HashMap<>();
    try {
      for (String line : Files.readAllLines(path, StandardCharsets.UTF_8)) {
        String[] parts = line.split("\t", -1);
        if (parts.length == 3) {
          try {
            parsed.put(parts[0], new EngineResult(parts[0], Double.parseDouble(parts[1]), parts[2]));
          } catch (NumberFormatException ignored) {
            // Skip malformed lines.
          }
        }
      }
    } catch (IOException ignored) {
      // Fall through with whatever was parsed.
    }
    List<EngineResult> results = new ArrayList<>();
    for (NamedSql query : queries) {
      results.add(parsed.getOrDefault(
          query.name(),
          new EngineResult(query.name(), Double.NaN, "unsupported spark child output")));
    }
    return results;
  }

  private static Settings readSettings() {
    return new Settings(
        envInt("PROFILE_THREADS", 8),
        envInt("SPARK_THREADS", 8),
        envInt("PROFILE_WARMUP", 1),
        envInt("PROFILE_ROUNDS", 3),
        Paths.get(System.getenv().getOrDefault("PROFILE_DIR", "target/profile")),
        blankToNull(System.getenv("TRINO_JDBC_URL")));
  }

  private static int envInt(String name, int fallback) {
    String value = System.getenv(name);
    if (value == null) {
      return fallback;
    }
    try {
      return Integer.parseInt(value.trim());
    } catch (NumberFormatException ignored) {
      return fallback;
    }
  }

  private static String blankToNull(String value) {
    return value == null || value.trim().isEmpty() ? null : value.trim();
  }

  private static Connection duckConnection() throws Exception {
    Class.forName("org.duckdb.DuckDBDriver");
    return DriverManager.getConnection("jdbc:duckdb:");
  }

  private static void execute(Connection connection, String sql) throws SQLException {
    try (Statement statement = connection.createStatement()) {
      statement.execute(sql);
    }
  }

  private static DuckQueries duckQueries(Settings settings) throws Exception {
    Connection connection = duckConnection();
    try {
      execute(connection, "INSTALL tpch");
      execute(connection, "LOAD tpch");
      Path dir = settings.dir().resolve("tpch-sf-1.0");
      for (String name : TPCH_TABLES) {
        execute(connection, "DROP TABLE IF EXISTS " + name);
        execute(connection, "DROP VIEW IF EXISTS " + name);
        execute(connection, "CREATE VIEW " + name + " AS SELECT * FROM read_parquet('"
            + dir.resolve(name + ".parquet").toAbsolutePath() + "')");
      }
      List<NamedSql> queries = new ArrayList<>();
      for (List<String> row : duckRows(
          connection, "SELECT query_nr, query FROM tpch_queries() ORDER BY query_nr")) {
        queries.add(new NamedSql(
            "Q" + (row.size() > 0 ? row.get(0) : "?"), row.size() > 1 ? row.get(1) : ""));
      }
      // DuckDB in-memory databases are per-connection, so the oracle must run on the
      // same connection that created the Parquet views.
      Map<String, OracleResult> oracle = new LinkedHashMap<>();
      for (NamedSql query : queries) {
        try {
          oracle.put(query.name(), new OracleResult(duckRows(connection, query.sql())));
        } catch (Exception error) {
          oracle.put(query.name(), new OracleResult(error));
        }
      }
      return new DuckQueries(queries, oracle);
    } finally {
      connection.close();
    }
  }

  /** Times the DuckDB oracle itself so the table can show its p50 alongside Spark. */
  private static List<EngineResult> timeDuckOracle(Settings settings, DuckQueries duck)
      throws Exception {
    Connection connection = duckConnection();
    try {
      execute(connection, "INSTALL tpch");
      execute(connection, "LOAD tpch");
      Path dir = settings.dir().resolve("tpch-sf-1.0");
      for (String name : TPCH_TABLES) {
        execute(connection, "DROP TABLE IF EXISTS " + name);
        execute(connection, "DROP VIEW IF EXISTS " + name);
        execute(connection, "CREATE VIEW " + name + " AS SELECT * FROM read_parquet('"
            + dir.resolve(name + ".parquet").toAbsolutePath() + "')");
      }
      List<EngineResult> results = new ArrayList<>();
      for (NamedSql query : duck.queries()) {
        try {
          Timed<List<List<String>>> timed =
              timeRounds(settings, jdbcSupplier(connection, query.sql()));
          results.add(new EngineResult(query.name(), timed.p50Ms(), "oracle"));
        } catch (Exception error) {
          results.add(new EngineResult(
              query.name(), Double.NaN,
              "mismatch " + error.getClass().getSimpleName() + ": " + error.getMessage()));
        }
      }
      return results;
    } finally {
      connection.close();
    }
  }

  private static Supplier<List<List<String>>> jdbcSupplier(Connection connection, String sql) {
    return () -> {
      try {
        return duckRows(connection, sql);
      } catch (SQLException error) {
        throw new IllegalStateException(error);
      }
    };
  }

  private static List<List<String>> duckRows(Connection connection, String sql)
      throws SQLException {
    try (Statement statement = connection.createStatement();
        ResultSet result = statement.executeQuery(sql)) {
      List<List<String>> rows = new ArrayList<>();
      int columns = result.getMetaData().getColumnCount();
      while (result.next()) {
        List<String> row = new ArrayList<>(columns);
        for (int index = 1; index <= columns; index++) {
          row.add(jdbcText(result.getObject(index)));
        }
        rows.add(row);
      }
      return rows;
    }
  }

  private static String jdbcText(Object value) {
    if (value == null) {
      return "null";
    }
    if (value instanceof BigDecimal decimal) {
      return decimal.toPlainString();
    }
    if (value instanceof java.sql.Date date) {
      return LocalDate.ofEpochDay(date.getTime() / 86400000L).toString();
    }
    if (value instanceof java.sql.Timestamp timestamp) {
      return timestamp.toString();
    }
    return String.valueOf(value);
  }

  private static List<EngineResult> runSpark(
      Settings settings, Path dir, List<NamedSql> queries, Map<String, OracleResult> oracle) {
    SparkSession spark = SparkSession.builder()
        .master("local[" + settings.sparkThreads() + "]")
        .appName("scarlet-445-cross-engine-tpch")
        .config("spark.ui.enabled", "false")
        .config("spark.hadoop.hadoop.security.authentication", "simple")
        .getOrCreate();
    try {
      long start = System.nanoTime();
      for (String name : TPCH_TABLES) {
        spark.read().parquet(dir.resolve(name + ".parquet").toString())
            .createOrReplaceTempView(name);
      }
      System.out.println("spark setupMs=" + (System.nanoTime() - start) / 1_000_000L);
      List<EngineResult> results = new ArrayList<>();
      for (NamedSql query : queries) {
        try {
          Supplier<Row[]> run = () -> spark.sql(query.sql()).collectAsList().toArray(new Row[0]);
          Timed<Row[]> timed = timeRounds(settings, run);
          results.add(new EngineResult(
              query.name(), timed.p50Ms(), statusOf(sparkRows(timed.last()), oracle.get(query.name()))));
        } catch (Exception error) {
          results.add(new EngineResult(
              query.name(), Double.NaN,
              "mismatch " + error.getClass().getSimpleName() + ": " + error.getMessage()));
        }
      }
      return results;
    } finally {
      spark.stop();
    }
  }

  private static List<List<String>> sparkRows(Row[] rows) {
    List<List<String>> rendered = new ArrayList<>(rows.length);
    for (Row row : rows) {
      List<String> cells = new ArrayList<>(row.length());
      for (int index = 0; index < row.length(); index++) {
        cells.add(sparkText(row.get(index)));
      }
      rendered.add(cells);
    }
    return rendered;
  }

  private static String sparkText(Object value) {
    if (value == null) {
      return "null";
    }
    if (value instanceof BigDecimal decimal) {
      return decimal.toPlainString();
    }
    if (value instanceof java.sql.Date date) {
      return LocalDate.ofEpochDay(date.getTime() / 86400000L).toString();
    }
    if (value instanceof java.sql.Timestamp timestamp) {
      return timestamp.toString();
    }
    if (value instanceof byte[]) {
      return "binary";
    }
    return String.valueOf(value);
  }

  private static List<EngineResult> runTrino(
      Settings settings, List<NamedSql> queries, Map<String, OracleResult> oracle) {
    if (settings.trinoUrl() == null) {
      List<EngineResult> skipped = new ArrayList<>();
      for (NamedSql query : queries) {
        skipped.add(new EngineResult(query.name(), Double.NaN, "skipped (TRINO_JDBC_URL not set)"));
      }
      return skipped;
    }
    Connection connection;
    try {
      Class.forName("io.trino.jdbc.TrinoDriver");
      connection = DriverManager.getConnection(settings.trinoUrl(), "sa", "");
    } catch (Exception error) {
      System.out.println("trino: unavailable (" + error.getClass().getSimpleName() + ")");
      List<EngineResult> skipped = new ArrayList<>();
      for (NamedSql query : queries) {
        skipped.add(new EngineResult(query.name(), Double.NaN, "skipped (trino unavailable)"));
      }
      return skipped;
    }
    try {
      List<EngineResult> results = new ArrayList<>();
      for (NamedSql query : queries) {
        try {
          Timed<List<List<String>>> timed =
              timeRounds(settings, jdbcSupplier(connection, query.sql()));
          results.add(new EngineResult(
              query.name(), timed.p50Ms(), statusOf(timed.last(), oracle.get(query.name()))));
        } catch (Exception error) {
          results.add(new EngineResult(
              query.name(), Double.NaN,
              "mismatch " + error.getClass().getSimpleName() + ": " + error.getMessage()));
        }
      }
      return results;
    } catch (Exception error) {
      throw new IllegalStateException(error);
    } finally {
      try {
        connection.close();
      } catch (SQLException ignored) {
        // Nothing to clean up.
      }
    }
  }

  private static <T> Timed<T> timeRounds(Settings settings, Supplier<T> run) {
    for (int remaining = settings.warmup(); remaining > 0; remaining--) {
      run.get();
    }
    List<Long> samples = new ArrayList<>();
    T last = run.get();
    for (int remaining = settings.rounds(); remaining > 0; remaining--) {
      long start = System.nanoTime();
      last = run.get();
      samples.add((System.nanoTime() - start) / 1_000_000L);
    }
    Collections.sort(samples);
    double p50 = samples.isEmpty() ? 0.0 : samples.get(samples.size() / 2).doubleValue();
    return new Timed<>(p50, last);
  }

  /** Decimal cells are normalized to the coarsest fractional scale seen in either result
   * for that column: DuckDB renders {@code avg} at full double precision while Spark
   * returns a decimal at scale 6, so both sides are rounded half-up to the coarser scale
   * before comparing. Integer and non-numeric cells compare as strings. */
  private static Integer decimalScale(String cell) {
    if (cell.matches("-?\\d+\\.\\d+")) {
      return cell.length() - cell.indexOf('.') - 1;
    }
    return null;
  }

  private static String normalizeDecimal(String cell, int scale) {
    try {
      return new BigDecimal(cell).setScale(scale, RoundingMode.HALF_UP).toPlainString();
    } catch (NumberFormatException ignored) {
      return cell;
    }
  }

  private static String statusOf(List<List<String>> actual, OracleResult expected) {
    if (expected == null) {
      return "unsupported no DuckDB oracle";
    }
    if (!expected.ok()) {
      return "unsupported no DuckDB oracle";
    }
    List<List<String>> reference = expected.rows;
    int width = actual.isEmpty()
        ? (reference.isEmpty() ? 0 : reference.get(0).size())
        : actual.get(0).size();
    int[] columnScales = columnScales(actual, reference, width);
    List<List<String>> actualRows = normalizeRows(actual, columnScales);
    List<List<String>> expectedRows = normalizeRows(reference, columnScales);
    if (actualRows.equals(expectedRows)) {
      return "match";
    }
    return "mismatch rows=" + actual.size() + " expected=" + reference.size();
  }

  /** Minimum decimal scale seen in each column across both results, 0 when none. */
  private static int[] columnScales(
      List<List<String>> actual, List<List<String>> reference, int width) {
    int[] columnScales = new int[width];
    for (int column = 0; column < width; column++) {
      Integer min = minDecimalScale(actual, column);
      Integer other = minDecimalScale(reference, column);
      if (other != null && (min == null || other < min)) {
        min = other;
      }
      columnScales[column] = min == null ? 0 : min;
    }
    return columnScales;
  }

  private static Integer minDecimalScale(List<List<String>> rows, int column) {
    Integer min = null;
    for (List<String> row : rows) {
      if (column < row.size()) {
        Integer scale = decimalScale(row.get(column));
        if (scale != null && (min == null || scale < min)) {
          min = scale;
        }
      }
    }
    return min;
  }

  private static List<List<String>> normalizeRows(List<List<String>> rows, int[] columnScales) {
    List<List<String>> normalized = new ArrayList<>(rows.size());
    for (List<String> row : rows) {
      List<String> cells = new ArrayList<>(row.size());
      for (int column = 0; column < row.size(); column++) {
        String cell = row.get(column);
        if (decimalScale(cell) != null && column < columnScales.length) {
          cells.add(normalizeDecimal(cell, columnScales[column]));
        } else {
          cells.add(cell);
        }
      }
      normalized.add(cells);
    }
    normalized.sort(Comparator.comparing(row -> String.join("\u0001", row)));
    return normalized;
  }

  private static void printTable(
      List<NamedSql> queries,
      List<EngineResult> duck,
      List<EngineResult> spark,
      List<EngineResult> trino) {
    System.out.println("query\tduckdb_p50_ms\tspark_p50_ms\ttrino_p50_ms\tspark_status\ttrino_status");
    for (NamedSql query : queries) {
      EngineResult duckResult = find(duck, query.name());
      EngineResult sparkResult = find(spark, query.name());
      EngineResult trinoResult = find(trino, query.name());
      System.out.println(query.name() + "\t" + p50(duckResult.p50Ms()) + "\t"
          + p50(sparkResult.p50Ms()) + "\t" + p50(trinoResult.p50Ms()) + "\t"
          + sparkResult.status() + "\t" + trinoResult.status());
    }
    System.out.println("summary duckdbSumMs=" + sum(duck) + " sparkSumMs=" + sum(spark)
        + " trinoSumMs=" + sum(trino)
        + " matchedSpark=" + countMatches(spark) + " matchedTrino=" + countMatches(trino));
  }

  private static EngineResult find(List<EngineResult> results, String name) {
    for (EngineResult result : results) {
      if (result.name().equals(name)) {
        return result;
      }
    }
    return new EngineResult(name, Double.NaN, "unsupported");
  }

  private static double sum(List<EngineResult> results) {
    double total = 0.0;
    for (EngineResult result : results) {
      if (!Double.isNaN(result.p50Ms())) {
        total += result.p50Ms();
      }
    }
    return total;
  }

  private static long countMatches(List<EngineResult> results) {
    return results.stream().filter(result -> "match".equals(result.status())).count();
  }

  private static String p50(double value) {
    if (Double.isNaN(value)) {
      return "NA";
    }
    return String.format(Locale.ROOT, "%.1f", value);
  }
}
