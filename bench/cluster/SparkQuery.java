import java.io.BufferedWriter;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Date;
import java.sql.Timestamp;
import java.util.List;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

/**
 * One query in Spark local mode: TPC-H, or ClickBench when SPARK_SUITE is
 * click (then the single hits file named by SPARK_HITS is the only view).
 *
 * The driver reads every result row and writes the same CSV as MemoryQuery.
 * Views are not cached. Settings that the assignment leaves at Spark's default
 * are not set here: an empty environment variable means "do not set it".
 */
public final class SparkQuery {
  private static final List<String> TABLES = List.of(
      "customer",
      "lineitem",
      "nation",
      "orders",
      "part",
      "partsupp",
      "region",
      "supplier");

  private SparkQuery() {}

  public static void main(String[] args) throws Exception {
    String sql = Files.readString(Path.of(env("SPARK_SQL")));
    Path rows = Path.of(env("SPARK_ROWS"));
    Path dir = Path.of(env("PROFILE_DIR"));
    SparkSession.Builder builder = SparkSession.builder().appName("memory-compare");
    set(builder, "spark.local.dir", env("SPARK_SPILL"));
    optional(builder, "spark.sql.shuffle.partitions", "SPARK_PARTITIONS");
    optional(builder, "spark.sql.adaptive.enabled", "SPARK_AQE");
    optional(builder, "spark.sql.parquet.enableVectorizedReader", "SPARK_VECTORIZED");
    optional(builder, "spark.ui.enabled", "SPARK_UI");
    SparkSession spark = builder.getOrCreate();
    try {
      if ("click".equals(getenvOr("SPARK_SUITE", "tpch"))) {
        spark.read().parquet(dir.resolve(getenvOr("SPARK_HITS", "hits1m.parquet")).toString())
            .createOrReplaceTempView("hits");
      } else {
        for (String table : TABLES) {
          spark.read().parquet(dir.resolve(table + ".parquet").toString()).createOrReplaceTempView(table);
        }
      }
      int repeats = Integer.parseInt(getenvOr("SPARK_WARM_RUNS", "1"));
      int count = 0;
      for (int run = 0; run < repeats; run++) {
        long started = System.nanoTime();
        count = write(spark.sql(sql), rows);
        double seconds = (System.nanoTime() - started) / 1.0e9;
        System.out.printf("QUERY_S %.6f%n", seconds);
      }
      System.out.println("OUTCOME ok");
      System.out.println("ROWS " + count);
    } catch (OutOfMemoryError error) {
      System.out.println("OUTCOME out of memory");
      System.out.println("ERROR " + error.getClass().getName() + ": " + message(error));
      error.printStackTrace(System.err);
      System.exit(1);
    } finally {
      spark.stop();
    }
  }

  private static int write(Dataset<Row> result, Path path) throws IOException {
    int count = 0;
    try (BufferedWriter writer = Files.newBufferedWriter(path, StandardCharsets.UTF_8)) {
      var iterator = result.toLocalIterator();
      while (iterator.hasNext()) {
        writer.write(csv(iterator.next()));
        writer.newLine();
        count += 1;
      }
    }
    return count;
  }

  private static String csv(Row row) {
    StringBuilder line = new StringBuilder();
    for (int i = 0; i < row.length(); i++) {
      if (i > 0) {
        line.append(',');
      }
      line.append(field(row.get(i)));
    }
    return line.toString();
  }

  private static String field(Object value) {
    if (value == null) {
      return "\\N";
    }
    String text;
    if (value instanceof BigDecimal decimal) {
      text = decimal.toPlainString();
    } else if (value instanceof Date date) {
      text = date.toLocalDate().toString();
    } else if (value instanceof Timestamp timestamp) {
      text = timestamp.toInstant().toString();
    } else {
      text = String.valueOf(value);
    }
    return "\"" + text.replace("\"", "\"\"") + "\"";
  }

  private static void set(SparkSession.Builder builder, String key, String value) {
    builder.config(key, value);
  }

  private static void optional(SparkSession.Builder builder, String key, String envName) {
    String value = System.getenv(envName);
    if (value != null && !value.isBlank()) {
      builder.config(key, value);
    }
  }

  private static String getenvOr(String name, String fallback) {
    String value = System.getenv(name);
    if (value == null || value.isBlank()) {
      return fallback;
    }
    return value;
  }

  private static String env(String name) {
    String value = System.getenv(name);
    if (value == null || value.isBlank()) {
      System.out.println("OUTCOME error");
      System.out.println("ERROR set " + name);
      System.exit(1);
    }
    return value;
  }

  private static String message(Throwable error) {
    String text = error.getMessage();
    return text == null ? "" : text;
  }
}
