package externaluser;

import com.ewoodbury.scarlet.javaapi.Columns;
import com.ewoodbury.scarlet.javaapi.Row;
import com.ewoodbury.scarlet.javaapi.Table;
import com.ewoodbury.scarlet.javaapi.parquet.Parquet;
import com.ewoodbury.scarlet.javaapi.sql.Engine;
import com.ewoodbury.scarlet.javaapi.sql.SqlFunction;
import com.ewoodbury.scarlet.javaapi.sql.SqlFunctions;

import java.lang.invoke.MethodHandles;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

/**
 * Scores payments from a Parquet file with a Java method called from SQL.
 *
 * Run from the repository root:
 *   sbt "scarlet-tests/Test/runMain externaluser.ScorePaymentsExample"
 */
public final class ScorePaymentsExample {

    private ScorePaymentsExample() {
    }

    /** Application risk method: the engine calls this inside its own column loop. */
    public static double risk(double amount, String country) {
        double base = amount / 100.0;
        if ("US".equals(country)) {
            return base + 0.05;
        }
        if ("GB".equals(country)) {
            return base + 0.02;
        }
        return base;
    }

    public static double fee(double amount) {
        return amount * 0.01;
    }

    public static void main(String[] args) throws Exception {
        Path file = Files.createTempFile("scarlet-payments-", ".parquet");
        try {
            Table payments = Table.builder()
                    .utf8("customer", new String[] {"ada", "grace", "linus", "edsger"})
                    .utf8("country", new String[] {"US", "GB", "NL", "US"})
                    .float64("amount", new double[] {120.0, 250.0, 80.0, 400.0})
                    .build();
            Parquet.write(payments, file);

            Columns schema = Columns.builder()
                    .utf8("customer")
                    .utf8("country")
                    .float64("amount")
                    .build();
            Table loaded = Parquet.read(file, schema);
            Map<String, Table> tables = new HashMap<>();
            tables.put("payments", loaded);

            SqlFunctions functions = SqlFunctions.builder()
                    .add("risk", SqlFunction.of(MethodHandles.lookup(), ScorePaymentsExample.class, "risk"))
                    .add("fee", SqlFunction.of(MethodHandles.lookup(), ScorePaymentsExample.class, "fee"))
                    .build();

            try (Engine engine = Engine.create(functions)) {
                var result = engine.sql(
                        "select customer, risk(amount, country) as score, fee(amount) as charge " +
                                "from payments where risk(amount, country) > 0.9 order by score desc",
                        tables);
                for (Row row : result.rows()) {
                    Object[] values = row.values();
                    System.out.printf("%s %.2f %.2f%n", values[0], (Double) values[1], (Double) values[2]);
                }
            }
        } finally {
            Files.deleteIfExists(file);
        }
    }
}
