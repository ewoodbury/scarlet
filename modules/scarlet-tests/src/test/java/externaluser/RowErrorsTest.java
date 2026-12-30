package externaluser;

import com.ewoodbury.scarlet.core.ScarletUserFailure;
import com.ewoodbury.scarlet.javaapi.Row;
import com.ewoodbury.scarlet.javaapi.ScarletEngine;
import com.ewoodbury.scarlet.javaapi.Table;

/**
 * Assignment 1267: Java {@link Row} getter misuse raises {@link ScarletUserFailure} with the
 * message the plain {@code IllegalArgumentException} used. Run from
 * {@code externaluser.TestExternalUserRowErrors}.
 */
public final class RowErrorsTest {

    private RowErrorsTest() {
    }

    /** A typed getter on the wrong column kind refuses by name. */
    public static void wrongGetterOnWrongKind() {
        Table table =
                Table.builder()
                        .utf8("name", new String[] {"ada"})
                        .int32("id", new int[] {1})
                        .build();
        Row row = collect(table)[0];
        expectUser(() -> row.localDate(0), "column 0 is not a date");
        expectUser(() -> row.decimal(0), "column 0 is not a decimal");
        expectUser(() -> row.instant(1), "column 1 is not a timestamp");
        expectUser(() -> row.bytes(1), "column 1 is not a binary");
    }

    /** An ordinal outside the row refuses, in either direction. */
    public static void ordinalOutsideWidth() {
        Table table =
                Table.builder().int32("id", new int[] {1}).utf8("name", new String[] {"ada"}).build();
        Row row = collect(table)[0];
        expectUser(() -> row.localDate(-1), "column -1 outside width 2");
        expectUser(() -> row.isNull(2), "column 2 outside width 2");
    }

    private static IllegalArgumentException expectUser(Runnable action, String message) {
        try {
            action.run();
        } catch (IllegalArgumentException error) {
            check(
                    error.getClass() == ScarletUserFailure.class,
                    "expected ScarletUserFailure but found " + error.getClass().getName());
            check(
                    String.valueOf(error.getMessage()).contains(message),
                    "expected message to contain '" + message + "' but found '" + error.getMessage() + "'");
            return error;
        }
        throw new AssertionError("expected ScarletUserFailure containing '" + message + "'");
    }

    private static Row[] collect(Table table) {
        ScarletEngine engine = ScarletEngine.create();
        try {
            return engine.collect(table);
        } finally {
            engine.close();
        }
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }
}
