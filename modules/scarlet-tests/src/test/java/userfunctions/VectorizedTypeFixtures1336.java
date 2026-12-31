package userfunctions;

import java.math.BigDecimal;

public final class VectorizedTypeFixtures1336 {
    private VectorizedTypeFixtures1336() {
    }

    public static int addInt(int left, int right) {
        return left + right;
    }

    public static long widenInt(int value) {
        return value * 100L;
    }

    public static double halveInt(int value) {
        return value / 2.0;
    }

    public static boolean positiveInt(int value) {
        return value > 0;
    }

    public static boolean betweenInts(int value, int bound) {
        return value < bound;
    }

    public static boolean evenLong(long value) {
        return value % 2L == 0L;
    }

    public static boolean belowLongs(long value, long bound) {
        return value < bound;
    }

    public static boolean hasLetter(String value) {
        return value != null && !value.isEmpty() && Character.isLetter(value.charAt(0));
    }

    public static float negateFloat(float value) {
        return -value;
    }

    public static float addFloat(float left, float right) {
        return left + right;
    }

    public static boolean notBool(boolean value) {
        return !value;
    }

    public static BigDecimal identityDecimal(BigDecimal value) {
        return value;
    }

    public static int failInt(int value) {
        if (value == 0) {
            throw new IllegalStateException("zero");
        }
        return value;
    }
}
