# Java quickstart

A first query from Java, using only the public Java API: build a small table, run one SQL
statement, and read the rows. The program below needs a Java 17 or later JDK and the `scarlet`
umbrella artifact, which brings in the API, SQL, and execution modules.

## Get the library

Scarlet is `0.1.0-SNAPSHOT` and is not published to a public repository, so no release
coordinate exists to depend on. Build it from a checkout instead:

```sh
sbt publishLocal
```

That installs the artifacts into your local Ivy repository. Then add the dependency to your
build:

```scala
libraryDependencies += "com.ewoodbury" %% "scarlet" % "0.1.0-SNAPSHOT"
```

The `%%` form pulls in the Scala 3.9.0 standard library the artifact is built against. Use
`scarlet-io` or `scarlet-parquet` as separate dependencies only if the program reads files.

## First query

```java
import com.ewoodbury.scarlet.javaapi.Table;
import com.ewoodbury.scarlet.javaapi.sql.Engine;
import com.ewoodbury.scarlet.javaapi.sql.QueryResult;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

public class Quickstart {
  public static void main(String[] args) {
    Table orders = Table.builder()
      .utf8("customer", new String[] {"ada", "ada", "grace"})
      .int64("amount", new long[] {40L, 15L, 20L})
      .build();
    Map<String, Table> tables = new HashMap<>();
    tables.put("orders", orders);
    try (Engine engine = Engine.create()) {
      QueryResult result = engine.sql(
        "select customer, sum(amount) as total from orders group by customer order by customer",
        tables);
      for (com.ewoodbury.scarlet.javaapi.Row row : result.rows())
        System.out.println(Arrays.toString(row.values()));
    }
  }
}
```

Compile it against the published artifacts and run it:

```sh
javac -cp "$CP" Quickstart.java
java -cp "$CP:." Quickstart
```

where `CP` is the classpath of the scarlet jars from `publishLocal`.

## Expected output

```text
[ada, 55]
[grace, 20]
```

## What the program does

1. `Table.builder()` builds an in-memory table. Each column is added with its type — `utf8` for
   strings, `int64` for longs — and the builder copies the arrays it is given, so they may be
   reused afterwards.
2. `Engine.create()` opens an engine over the default configuration. It is `AutoCloseable`, so
   the `try` block closes it when the query finishes. Closing is idempotent.
3. `engine.sql(...)` runs one `SELECT` over the named tables. The result is a `QueryResult`:
   `rows()` for a row projection (as here), or `scalarValue()` for a scalar aggregate such as
   `sum(amount)`.
4. Each `Row`'s `values()` returns the boxed cell values in column order: `String` for `utf8`
   and `Long` for a `sum` over `int64`.

For the rest of the API — cursors, prepared queries, and per-query options — see
`docs/JAVA-KOTLIN-EMBEDDING.md`, and for the SQL grammar `docs/SQL-REFERENCE.md`.
