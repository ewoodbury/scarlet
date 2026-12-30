# Class caches: starting faster

A class archive lets the JVM reuse classes it already loaded, so a host process that runs a
query and exits starts faster on the next run. Archives change only startup: they never change
results. They are optional. A run without an archive and a run with one return the same rows,
and a plain run needs no setup.

The examples below use the public Java API (`com.ewoodbury.scarlet.javaapi.Table` and
`com.ewoodbury.scarlet.javaapi.sql.Sql`). Set `CP` to the classpath of the scarlet jars (the
umbrella artifact, plus `scarlet-io` or `scarlet-parquet` if the program uses them) and `WORK`
to a scratch directory. Put `CacheDemo.java` in `$WORK` and build it once:

```java
import com.ewoodbury.scarlet.javaapi.*;
import com.ewoodbury.scarlet.javaapi.sql.*;
import java.util.*;

public class CacheDemo {
  public static void main(String[] args) {
    Table t = Table.builder().int32("id", new int[]{1, 2, 3}).int32("k", new int[]{1, 1, 2}).build();
    Map tables = new HashMap();
    tables.put("t", t);
    QueryResult r = Sql.run("select k, count(*) from t group by k order by k", tables);
    for (Row row : r.rows()) System.out.println(Arrays.toString(row.values()));
  }
}
```

```sh all
javac -cp "$CP" -d "$WORK" "$WORK/CacheDemo.java"
jar cf "$WORK/demo.jar" -C "$WORK" CacheDemo.class
```

A plain run, for comparison:

```sh all
"$JAVA_BIN" -Xmx256m -cp "$CP:$WORK/demo.jar" CacheDemo
```

## Three mechanisms

| Mechanism | JDK | What to run |
| --- | --- | --- |
| `-XX:ArchiveClassesAtExit` | 17 and later | First run writes the archive; later runs load it with `-XX:SharedArchiveFile`. |
| `-XX:+AutoCreateSharedArchive` | 19 and later | The JVM creates the archive on the first run and loads it on later runs. |
| Ahead-of-time (AOT) cache | 24 and later | A training run records with `-XX:AOTMode=record`, a second command creates the cache with `-XX:AOTMode=create`, and later runs load it with `-XX:AOTCache`. |

JDK 17, first run writes the archive:

```sh jdk17
"$JAVA_BIN" -Xmx256m -XX:ArchiveClassesAtExit="$WORK/demo.jsa" -cp "$CP:$WORK/demo.jar" CacheDemo
"$JAVA_BIN" -Xmx256m -XX:SharedArchiveFile="$WORK/demo.jsa" -Xlog:class,cds=info -cp "$CP:$WORK/demo.jar" CacheDemo
```

JDK 19 and later, the archive is created automatically:

```sh jdk19
"$JAVA_BIN" -Xmx256m -XX:+AutoCreateSharedArchive -XX:SharedArchiveFile="$WORK/auto.jsa" -cp "$CP:$WORK/demo.jar" CacheDemo
"$JAVA_BIN" -Xmx256m -XX:+AutoCreateSharedArchive -XX:SharedArchiveFile="$WORK/auto.jsa" -Xlog:class,cds=info -cp "$CP:$WORK/demo.jar" CacheDemo
```

JDK 24 and later, an AOT cache:

```sh jdk24
"$JAVA_BIN" -Xmx256m -XX:AOTMode=record -XX:AOTConfiguration="$WORK/demo.aotconf" -cp "$CP:$WORK/demo.jar" CacheDemo
"$JAVA_BIN" -Xmx256m -XX:AOTMode=create -XX:AOTConfiguration="$WORK/demo.aotconf" -XX:AOTCache="$WORK/demo.aotcache" -cp "$CP:$WORK/demo.jar"
"$JAVA_BIN" -Xmx256m -XX:AOTCache="$WORK/demo.aotcache" -cp "$CP:$WORK/demo.jar" CacheDemo
```

## Rebuilding

Rebuild the archive whenever a jar, the classpath, or the JDK changes, by running the
creating command again. An archive built against different jars is not reused: the JVM
detects the mismatch and falls back to a plain start for CDS archives, and an AOT cache
whose inputs changed must be recreated. Archives are per-classpath and per-JDK; keep one
archive file per combination and point each run at its own file.

## Limits

Class archives need jars on the classpath, not loose class directories, and the creating
run must not already have loaded the classes being archived. The archive covers only the
classes the creating run loaded, so a host that only ever runs one query archives little.
That is expected: the saving is on startup, not on query time.
