package com.ewoodbury.scarlet.columnar.internal;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.Arrays;
import java.util.UUID;

/** Hidden-class loop templates for temporal, binary, uuid, and decimal user function signatures. */
public final class UserCallTemplates3 {
    private UserCallTemplates3() {
    }

    public static final class DateToDate implements UserCallTemplates.Loop {
        private static UserCallTemplates.Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", UserCallTemplates.Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final UserCallTemplates.Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        private static final boolean ACCEPT_NULLS = CFG.acceptNulls;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            DateColumn c0 = (DateColumn) args[0];
            int[] v0 = c0.values();
            long[] w0 = c0.validity().words();
            int[] out = new int[length];
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!UserCallTemplates.valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                boolean p0 = UserCallTemplates.valid(w0, row);
                LocalDate a0 = p0 ? LocalDate.ofEpochDay(v0[row]) : null;
                if (!p0 && !ACCEPT_NULLS) { continue; }
                LocalDate value = (LocalDate) FN.invokeExact(a0);
                if (value == null) { continue; }
                long epoch = value.toEpochDay();
                if (epoch < Integer.MIN_VALUE || epoch > Integer.MAX_VALUE) {
                    throw new IllegalArgumentException("date " + value + " is out of range");
                }
                out[row] = (int) epoch;
                present[row] = true;
            }
            return DateColumn.of(out, Validity.packed(present), length);
        }
    }

    public static final class TimestampToTimestamp implements UserCallTemplates.Loop {
        private static UserCallTemplates.Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", UserCallTemplates.Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final UserCallTemplates.Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        private static final boolean ACCEPT_NULLS = CFG.acceptNulls;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            TimestampColumn c0 = (TimestampColumn) args[0];
            long[] v0 = c0.values();
            long[] w0 = c0.validity().words();
            long[] out = new long[length];
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!UserCallTemplates.valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                boolean p0 = UserCallTemplates.valid(w0, row);
                Instant a0 = null;
                if (p0) {
                    long micros = v0[row];
                    a0 = Instant.ofEpochSecond(
                        Math.floorDiv(micros, 1000000L), Math.floorMod(micros, 1000000L) * 1000L);
                }
                if (!p0 && !ACCEPT_NULLS) { continue; }
                Instant value = (Instant) FN.invokeExact(a0);
                if (value == null) { continue; }
                out[row] = Math.addExact(
                    Math.multiplyExact(value.getEpochSecond(), 1000000L), value.getNano() / 1000L);
                present[row] = true;
            }
            return TimestampColumn.of(out, Validity.packed(present), length);
        }
    }

    public static final class TimeToTime implements UserCallTemplates.Loop {
        private static UserCallTemplates.Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", UserCallTemplates.Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final UserCallTemplates.Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        private static final boolean ACCEPT_NULLS = CFG.acceptNulls;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            TimeColumn c0 = (TimeColumn) args[0];
            long[] v0 = c0.values();
            long[] w0 = c0.validity().words();
            long[] out = new long[length];
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!UserCallTemplates.valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                boolean p0 = UserCallTemplates.valid(w0, row);
                LocalTime a0 = p0 ? LocalTime.ofNanoOfDay(v0[row] * 1000L) : null;
                if (!p0 && !ACCEPT_NULLS) { continue; }
                LocalTime value = (LocalTime) FN.invokeExact(a0);
                if (value == null) { continue; }
                out[row] = value.toNanoOfDay() / 1000L;
                present[row] = true;
            }
            return TimeColumn.of(out, Validity.packed(present), length);
        }
    }

    public static final class BinaryToBinary implements UserCallTemplates.Loop {
        private static UserCallTemplates.Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", UserCallTemplates.Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final UserCallTemplates.Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        private static final boolean ACCEPT_NULLS = CFG.acceptNulls;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            BinaryColumn c0 = (BinaryColumn) args[0];
            int[] offsets0 = c0.offsets();
            byte[] bytes0 = c0.bytes();
            long[] w0 = c0.validity().words();
            int[] offsets = new int[length + 1];
            byte[][] values = new byte[length][];
            boolean[] present = new boolean[length];
            int total = 0;
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!UserCallTemplates.valid(maskWords, row) || maskValues[row] != 1)) {
                    offsets[row + 1] = total;
                    continue;
                }
                boolean p0 = UserCallTemplates.valid(w0, row);
                byte[] a0 = p0 ? Arrays.copyOfRange(bytes0, offsets0[row], offsets0[row + 1]) : null;
                if (!p0 && !ACCEPT_NULLS) {
                    offsets[row + 1] = total;
                    continue;
                }
                byte[] value = (byte[]) FN.invokeExact(a0);
                if (value != null) {
                    byte[] stored = value.clone();
                    if (total + stored.length < 0 || (long) total + stored.length > Integer.MAX_VALUE) {
                        throw new IllegalArgumentException("binary result is too large");
                    }
                    present[row] = true;
                    values[row] = stored;
                    total += stored.length;
                }
                offsets[row + 1] = total;
            }
            byte[] bytes = new byte[total];
            int write = 0;
            for (int row = 0; row < length; row++) {
                if (present[row] && values[row] != null) {
                    System.arraycopy(values[row], 0, bytes, write, values[row].length);
                    write += values[row].length;
                }
            }
            return BinaryColumn.of(offsets, bytes, Validity.packed(present), length);
        }
    }

    public static final class UuidToUuid implements UserCallTemplates.Loop {
        private static UserCallTemplates.Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", UserCallTemplates.Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final UserCallTemplates.Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        private static final boolean ACCEPT_NULLS = CFG.acceptNulls;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            UuidColumn c0 = (UuidColumn) args[0];
            long[] msbs0 = c0.msbs();
            long[] lssbs0 = c0.lssbs();
            long[] w0 = c0.validity().words();
            long[] msbs = new long[length];
            long[] lssbs = new long[length];
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!UserCallTemplates.valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                boolean p0 = UserCallTemplates.valid(w0, row);
                UUID a0 = p0 ? new UUID(msbs0[row], lssbs0[row]) : null;
                if (!p0 && !ACCEPT_NULLS) { continue; }
                UUID value = (UUID) FN.invokeExact(a0);
                if (value == null) { continue; }
                msbs[row] = value.getMostSignificantBits();
                lssbs[row] = value.getLeastSignificantBits();
                present[row] = true;
            }
            return UuidColumn.of(msbs, lssbs, Validity.packed(present), length);
        }
    }

    public static final class DecimalToDecimal implements UserCallTemplates.Loop {
        private static UserCallTemplates.Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", UserCallTemplates.Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final UserCallTemplates.Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        private static final boolean ACCEPT_NULLS = CFG.acceptNulls;
        private static final int RESULT_PRECISION = CFG.resultPrecision;
        private static final int RESULT_SCALE = CFG.resultScale;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            DecimalColumn c0 = (DecimalColumn) args[0];
            long[] v0 = c0.values();
            int inputScale = c0.scale();
            long[] w0 = c0.validity().words();
            long[] out = new long[length];
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!UserCallTemplates.valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                boolean p0 = UserCallTemplates.valid(w0, row);
                BigDecimal a0 = p0 ? BigDecimal.valueOf(v0[row], inputScale) : null;
                if (!p0 && !ACCEPT_NULLS) { continue; }
                BigDecimal value = (BigDecimal) FN.invokeExact(a0);
                if (value == null) { continue; }
                long scaled = value.setScale(RESULT_SCALE, RoundingMode.HALF_UP).unscaledValue().longValueExact();
                out[row] = scaled;
                present[row] = true;
            }
            return DecimalColumn.of(RESULT_PRECISION, RESULT_SCALE, out, Validity.packed(present), length);
        }
    }
}
