package userfunctions;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import com.ewoodbury.scarlet.javaapi.Table;
import com.ewoodbury.scarlet.javaapi.sql.Engine;

public final class UserFunctionFixtures {
    private UserFunctionFixtures() {
        this(0.0);
    }

    public static double risk(double amount, String country) {
        return amount / 100.0 + ("US".equals(country) ? 0.05 : 0.0);
    }

    public static long twice(long value) {
        return value * 2L;
    }

    public static double twiceD(double value) {
        return value * 2.0;
    }

    public static double halfInt(int value) {
        return value / 2.0;
    }

    public static double halfLong(long value) {
        return value / 2.0;
    }

    public static double addIntDouble(int left, double right) {
        return left + right;
    }

    public static boolean positive(double value) {
        return value > 0.0;
    }

    public static double failOn(double value) {
        if (value == 0.0) {
            throw new IllegalStateException("zero");
        }
        return value;
    }

    public static double withInt(int value) {
        return value + 1.0;
    }

    public static double withoutLong(long value) {
        return value - 1.0;
    }

    public static String greeting(String name) {
        return name == null ? "none" : "hi " + name;
    }

    public static String alwaysNull(String name) {
        return null;
    }

    public static double sum(double left, double right) {
        return left + right;
    }

    public static final AtomicInteger callCount = new AtomicInteger();

    public static void resetCount() {
        callCount.set(0);
    }

    public static int echoInt(int value) {
        return value;
    }

    public static long echoLong(long value) {
        return value;
    }

    public static float echoFloat(float value) {
        return value;
    }

    public static double echoDouble(double value) {
        return value;
    }

    public static boolean echoBool(boolean value) {
        return value;
    }

    public static String echoText(String value) {
        return value;
    }

    public static LocalDate nextDate(LocalDate value) {
        return value == null ? null : value.plusDays(1);
    }

    public static LocalDate strictNextDate(LocalDate value) {
        return value.plusDays(1);
    }

    public static LocalDate nullableNextDate(LocalDate value) {
        return value == null ? LocalDate.ofEpochDay(0) : value.plusDays(1);
    }

    public static Instant nextInstant(Instant value) {
        return value == null ? null : value.plusSeconds(1);
    }

    public static LocalTime nextTime(LocalTime value) {
        return value == null ? null : value.plusNanos(1_000_000);
    }

    public static BigDecimal echoDecimal(BigDecimal value) {
        return value == null ? null : value.setScale(2, RoundingMode.UNNECESSARY);
    }

    public static BigDecimal addDecimal(BigDecimal left, BigDecimal right) {
        if (left == null || right == null) {
            return null;
        }
        return left.add(right);
    }

    public static UUID echoUuid(UUID value) {
        return value;
    }

    public static byte[] echoBinary(byte[] value) {
        return value == null ? null : value.clone();
    }

    public static String textOrNull(String value) {
        return value == null ? null : value;
    }

    public static String textWithNull(String value) {
        return value == null ? "was-null" : value;
    }

    public static double nullAccepted(String value) {
        return value == null ? 42.0 : 1.0;
    }

    public static double throwError(double value) {
        if (value == 0.0) {
            throw new OutOfMemoryError("from function");
        }
        return value;
    }

    public static double countCalls(double value) {
        callCount.incrementAndGet();
        return value;
    }

    public static double slow(double value) {
        try {
            Thread.sleep(50L);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
        return value;
    }

    public static final AtomicBoolean slowDone = new AtomicBoolean(false);

    public static void resetSlow() {
        slowDone.set(false);
    }

    public static long bucketLong(double amount) {
        return (long) (amount / 100.0);
    }

    public static double constant() {
        return 7.0;
    }

    public static int nine(int a, int b, int c, int d, int e, int f, int g, int h, int i) {
        return a + b + c + d + e + f + g + h + i;
    }

    public static int over(int value) {
        return value + 1;
    }

    public static long over(long value) {
        return value + 2L;
    }

    public static short unsupported(short value) {
        return value;
    }

    public static Integer boxed(Integer value) {
        return value;
    }

    public static double slowFirst(double value) {
        if (slowDone.compareAndSet(false, true)) {
            try {
                Thread.sleep(150L);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }
        return value;
    }

    public static String makeText(long count) {
        return "x".repeat((int) Math.min(count, 100000));
    }

    public static byte[] makeBytes(long count) {
        return new byte[(int) Math.min(count, 100000)];
    }

    public static double nested(double value) {
        Table table = Table.builder().int64("v", new long[] {(long) value}).build();
        java.util.Map<String, Table> tables = new java.util.HashMap<>();
        tables.put("t", table);
        try (Engine engine = Engine.create()) {
            return engine.sql("select sum(v) from t", tables).scalarValue() + 1.0;
        }
    }

    private final double offset;

    public UserFunctionFixtures(double offset) {
        this.offset = offset;
    }

    public double bound(double value) {
        return value + offset;
    }
}
