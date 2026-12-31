package userfunctions;

import java.util.concurrent.atomic.AtomicInteger;

/** Numeric functions for the fused user-call pass. Each call is one static method. */
public final class FusedUserFixtures1364 {
    private FusedUserFixtures1364() {}

    public static final AtomicInteger calls = new AtomicInteger();

    public static void reset() {
        calls.set(0);
    }

    public static double o1(double value) {
        return value + 1.0;
    }

    public static double o2(double value) {
        return value + 2.0;
    }

    public static double o3(double value) {
        return value + 3.0;
    }

    public static double o4(double value) {
        return value + 4.0;
    }

    public static double o5(double value) {
        return value + 5.0;
    }

    public static double o6(double value) {
        return value + 6.0;
    }

    public static double o7(double value) {
        return value + 7.0;
    }

    public static double o8(double value) {
        return value + 8.0;
    }

    public static double o9(double value) {
        return value + 9.0;
    }

    public static double o10(double value) {
        return value + 10.0;
    }

    public static double cheap(double left, double right) {
        return left + right;
    }

    public static double id(double value) {
        return value;
    }

    public static int inc(int value) {
        return value + 1;
    }

    public static int addI(int left, int right) {
        return left + right;
    }

    public static long incL(long value) {
        return value + 1L;
    }

    public static long addL(long left, long right) {
        return left + right;
    }

    public static double tick(double value) {
        calls.incrementAndGet();
        return value + 1.0;
    }

    public static double boom(double value) {
        throw new IllegalStateException("nope");
    }

    public static String greet(String value) {
        return value == null ? "none" : "hi " + value;
    }

    public static String blank(String value) {
        return null;
    }
}
