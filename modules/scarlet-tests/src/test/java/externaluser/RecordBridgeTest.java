package externaluser;

import com.ewoodbury.scarlet.core.ScarletUnsupportedFailure;
import com.ewoodbury.scarlet.core.ScarletUserFailure;
import com.ewoodbury.scarlet.javaapi.Table;
import com.ewoodbury.scarlet.javaapi.sql.Sql;

import java.math.BigDecimal;
import java.net.URI;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Java consumer tests for record bridges, from outside every scarlet package. The Scala suite
 * {@code externaluser.TestExternalUserRecordBridge} invokes every method.
 */
public final class RecordBridgeTest {

    private RecordBridgeTest() {
    }

    /** Every mapped kind round-trips through SQL, including nulls, and columns match by name. */
    public static void roundTrip() {
        Sample present = present();
        Sample absent = absent();
        Table people = Table.fromRecords(Sample.class, List.of(present, absent));
        String sql = "select payload, token, clock, instant, local, day, price, name, active, "
                + "ratio, score, qty, boxed, id from people";
        List<Sample> back = Sql.run(sql, Map.of("people", people)).as(Sample.class);
        check(back.size() == 2, "two rows");
        same(present, back.get(0));
        same(absent, back.get(1));
    }

    /** An extra projected column is ignored. A missing name, a wrong kind, and a scalar are not. */
    public static void mismatches() {
        Named ada = new Named(1, "ada");
        Table people = Table.fromRecords(Named.class, List.of(ada));
        Table wide = Table.fromRecords(Sample.class, List.of(present()));
        List<Named> extra = Sql.run(
                "select name, id, qty from people",
                Map.of("people", wide)).as(Named.class);
        check(extra.size() == 1, "one row");
        checkEquals(new Named(7, "ada"), extra.get(0), "extra column");

        user("field name is missing", () -> Sql.run("select id from people", Map.of("people", people))
                .as(Named.class));
        user("field id is Utf8, expected int", () -> Sql.run("select name as id from people", Map.of("people", people))
                .as(IdOnly.class));

        Table boxed = Table.fromRecords(BoxedId.class, List.of(new BoxedId(null)));
        user("field id is null", () -> Sql.run("select id from people", Map.of("people", boxed)).as(IdOnly.class));
        List<BoxedId> kept = Sql.run("select id from people", Map.of("people", boxed)).as(BoxedId.class);
        check(kept.size() == 1, "boxed row");
        check(kept.get(0).id() == null, "null boxed id");

        user("scalar", () -> Sql.run("select count(*) from people", Map.of("people", people)).as(Named.class));
    }

    /** Classes, types, null rows, and decimal or timestamp values this bridge refuses. */
    public static void refused() {
        List<Plain> plain = List.of();
        user("is not a record", () -> Table.fromRecords(Plain.class, plain));
        unsupported(
                "field site of type java.net.URI is not supported",
                () -> Table.fromRecords(Site.class, List.of()));
        unsupported(
                "field site of type java.net.URI is not supported",
                () -> Table.fromRecords(Site.class, List.of(new Site(URI.create("https://example.com")))));

        ArrayList<IdOnly> rows = new ArrayList<>();
        rows.add(null);
        user("row is null", () -> Table.fromRecords(IdOnly.class, rows));

        Class<IdOnly> missing = null;
        List<IdOnly> none = List.of();
        user("a record class is required", () -> Table.fromRecords(missing, none));
        user("records are required", () -> Table.fromRecords(IdOnly.class, null));

        List<Empty> empty = List.of();
        user("needs a field", () -> Table.fromRecords(Empty.class, empty));

        user(
                "field price decimal precision 19 exceeds 18",
                () -> Table.fromRecords(Price.class, List.of(new Price(new BigDecimal("1234567890123456789")))));
        user(
                "does not fit a timestamp",
                () -> Table.fromRecords(
                        Moment.class,
                        List.of(new Moment(LocalDateTime.of(2020, 1, 1, 0, 0, 0, 1500)))));
        user(
                "does not fit a timestamp",
                () -> Table.fromRecords(
                        When.class,
                        List.of(new When(Instant.ofEpochSecond(1, 1500)))));
    }

    /** A record this package cannot reflect on is a user failure, not a raw access error. */
    public static void inaccessible() {
        List<Secret> rows = List.of(new Secret(1));
        user("is not accessible", () -> Table.fromRecords(Secret.class, rows));

        Table people = Table.fromRecords(Named.class, List.of(new Named(1, "ada")));
        user(
                "is not accessible",
                () -> Sql.run("select id from people", Map.of("people", people)).as(Secret.class));
    }

    /** An empty table keeps its schema, and mixed decimal scales align upward. */
    public static void emptyAndScales() {
        List<Named> none = List.of();
        Table empty = Table.fromRecords(Named.class, none);
        List<IdOnly> ids = Sql.run("select id from people", Map.of("people", empty)).as(IdOnly.class);
        check(ids.isEmpty(), "empty id list");
        user("field name is missing", () -> Sql.run("select id from people", Map.of("people", empty)).as(Named.class));

        Price low = new Price(new BigDecimal("1.50"));
        Price high = new Price(new BigDecimal("2.5"));
        Table prices = Table.fromRecords(Price.class, List.of(low, high));
        List<Price> back = Sql.run("select price from prices", Map.of("prices", prices)).as(Price.class);
        check(back.size() == 2, "two prices");
        checkEquals(new BigDecimal("1.50"), back.get(0).price(), "low scale");
        checkEquals(new BigDecimal("2.50"), back.get(1).price(), "high scale");
    }

    public record Sample(
            int id,
            long qty,
            float score,
            double ratio,
            boolean active,
            String name,
            Integer boxed,
            BigDecimal price,
            LocalDate day,
            LocalDateTime local,
            Instant instant,
            LocalTime clock,
            UUID token,
            byte[] payload) {
    }

    public record Named(int id, String name) {
    }

    public record IdOnly(int id) {
    }

    public record BoxedId(Integer id) {
    }

    public record Price(BigDecimal price) {
    }

    public record Moment(LocalDateTime local) {
    }

    public record When(Instant instant) {
    }

    public record Site(URI site) {
    }

    public record Empty() {
    }

    private record Secret(int id) {
    }

    public static final class Plain {
        public int id;
    }

    private static Sample present() {
        return new Sample(
                7,
                42L,
                1.5f,
                2.5d,
                true,
                "ada",
                9,
                new BigDecimal("1.50"),
                LocalDate.of(2020, 1, 2),
                LocalDateTime.of(2020, 1, 2, 3, 4, 5),
                Instant.parse("2020-01-02T03:04:05Z"),
                LocalTime.of(3, 4, 5),
                UUID.fromString("00112233-4455-6677-8899-aabbccddeeff"),
                new byte[] {1, 2, 3});
    }

    private static Sample absent() {
        return new Sample(8, 9L, 1.0f, 4.0d, false, null, null, null, null, null, null, null, null, null);
    }

    private static void same(Sample expected, Sample found) {
        checkEquals(expected.id(), found.id(), "id");
        checkEquals(expected.qty(), found.qty(), "qty");
        checkEquals(expected.score(), found.score(), "score");
        checkEquals(expected.ratio(), found.ratio(), "ratio");
        checkEquals(expected.active(), found.active(), "active");
        checkEquals(expected.name(), found.name(), "name");
        checkEquals(expected.boxed(), found.boxed(), "boxed");
        checkEquals(expected.price(), found.price(), "price");
        checkEquals(expected.day(), found.day(), "day");
        checkEquals(expected.local(), found.local(), "local");
        checkEquals(expected.instant(), found.instant(), "instant");
        checkEquals(expected.clock(), found.clock(), "clock");
        checkEquals(expected.token(), found.token(), "token");
        check(Arrays.equals(expected.payload(), found.payload()), "payload");
    }

    private static void user(String part, Runnable body) {
        fails(ScarletUserFailure.class, part, body);
    }

    private static void unsupported(String part, Runnable body) {
        fails(ScarletUnsupportedFailure.class, part, body);
    }

    private static void fails(Class<? extends RuntimeException> kind, String part, Runnable body) {
        try {
            body.run();
        } catch (RuntimeException error) {
            if (!kind.isInstance(error)) {
                throw new AssertionError("expected " + kind.getSimpleName() + " but was " + error, error);
            }
            if (!String.valueOf(error.getMessage()).contains(part)) {
                throw new AssertionError("expected [" + part + "] but was [" + error.getMessage() + "]", error);
            }
            return;
        }
        throw new AssertionError("expected " + kind.getSimpleName() + " containing " + part);
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    private static void checkEquals(Object expected, Object found, String message) {
        if (expected == null ? found != null : !expected.equals(found)) {
            throw new AssertionError(message + ": expected " + expected + " but found " + found);
        }
    }
}
