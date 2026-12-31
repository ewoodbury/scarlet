package com.ewoodbury.scarlet.columnar.internal;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;

/** Hidden-class loop templates for common scalar function signatures. */
public final class UserCallTemplates {
    private UserCallTemplates() {
    }

    public static final class Config {
        public final MethodHandle handle;
        public final boolean acceptNulls;
        public final int resultPrecision;
        public final int resultScale;

        public Config(MethodHandle handle, boolean acceptNulls) {
            this(handle, acceptNulls, 0, 0);
        }

        public Config(MethodHandle handle, boolean acceptNulls, int resultPrecision, int resultScale) {
            this.handle = handle;
            this.acceptNulls = acceptNulls;
            this.resultPrecision = resultPrecision;
            this.resultScale = resultScale;
        }
    }

    public interface Loop {
        Column run(Column[] args, Column mask, int length) throws Throwable;
    }

    public static boolean valid(long[] words, int row) {
        return ((words[row >>> 6] >>> (row & 63)) & 1L) != 0L;
    }

    public static boolean dense(long[] words, int length) {
        int full = length >>> 6;
        int word = 0;
        while (word < full) {
            if (words[word] != -1L) {
                return false;
            }
            word += 1;
        }
        int tail = length & 63;
        if (tail == 0) {
            return true;
        }
        long mask = (1L << tail) - 1L;
        return (words[full] & mask) == mask;
    }

    public static final class D2D implements Loop {
        private static Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        private static final boolean ACCEPT_NULLS = CFG.acceptNulls;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            Float64Column c0 = (Float64Column) args[0];
            double[] v0 = c0.values();
            long[] w0 = c0.validity().words();
            Float64Column c1 = (Float64Column) args[1];
            double[] v1 = c1.values();
            long[] w1 = c1.validity().words();
            double[] out = new double[length];
            if (maskColumn == null && dense(w0, length) && dense(w1, length)) {
                for (int row = 0; row < length; row++) {
                    out[row] = (double) FN.invokeExact(v0[row], v1[row]);
                }
                return Float64Column.of(out, Validity.allValid(length), length);
            }
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                if (!valid(w0, row)) { continue; }
                if (!valid(w1, row)) { continue; }
                double value = (double) FN.invokeExact(v0[row], v1[row]);
                out[row] = value;
                present[row] = true;
            }
            return Float64Column.of(out, Validity.packed(present), length);
        }
    }

    public static final class D1D implements Loop {
        private static Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        private static final boolean ACCEPT_NULLS = CFG.acceptNulls;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            Float64Column c0 = (Float64Column) args[0];
            double[] v0 = c0.values();
            long[] w0 = c0.validity().words();
            double[] out = new double[length];
            if (maskColumn == null && dense(w0, length)) {
                for (int row = 0; row < length; row++) {
                    out[row] = (double) FN.invokeExact(v0[row]);
                }
                return Float64Column.of(out, Validity.allValid(length), length);
            }
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                if (!valid(w0, row)) { continue; }
                double value = (double) FN.invokeExact(v0[row]);
                out[row] = value;
                present[row] = true;
            }
            return Float64Column.of(out, Validity.packed(present), length);
        }
    }

    public static final class L2L implements Loop {
        private static Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        private static final boolean ACCEPT_NULLS = CFG.acceptNulls;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            Int64Column c0 = (Int64Column) args[0];
            long[] v0 = c0.values();
            long[] w0 = c0.validity().words();
            Int64Column c1 = (Int64Column) args[1];
            long[] v1 = c1.values();
            long[] w1 = c1.validity().words();
            long[] out = new long[length];
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                if (!valid(w0, row)) { continue; }
                if (!valid(w1, row)) { continue; }
                long value = (long) FN.invokeExact(v0[row], v1[row]);
                out[row] = value;
                present[row] = true;
            }
            return Int64Column.of(out, Validity.packed(present), length);
        }
    }

    public static final class L1L implements Loop {
        private static Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        private static final boolean ACCEPT_NULLS = CFG.acceptNulls;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            Int64Column c0 = (Int64Column) args[0];
            long[] v0 = c0.values();
            long[] w0 = c0.validity().words();
            long[] out = new long[length];
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                if (!valid(w0, row)) { continue; }
                long value = (long) FN.invokeExact(v0[row]);
                out[row] = value;
                present[row] = true;
            }
            return Int64Column.of(out, Validity.packed(present), length);
        }
    }

    public static final class S1S implements Loop {
        private static Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        private static final boolean ACCEPT_NULLS = CFG.acceptNulls;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            DictUtf8Column c0 = (DictUtf8Column) args[0];
            String[] d0 = c0.dictionary();
            int[] codes0 = c0.codes();
            long[] w0 = c0.validity().words();
            int[] outCodes = new int[length];
            Words wordsOut = Words.empty();
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                boolean p0 = valid(w0, row);
                String a0 = p0 ? d0[codes0[row]] : null;
                if (!p0 && !ACCEPT_NULLS) { continue; }
                String value = (String) FN.invokeExact(a0);
                if (value == null) { continue; }
                outCodes[row] = wordsOut.intern(value);
                present[row] = true;
            }
            return wordsOut.column(outCodes, Validity.packed(present), length);
        }
    }

    public static final class DSD implements Loop {
        private static Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        private static final boolean ACCEPT_NULLS = CFG.acceptNulls;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            Float64Column c0 = (Float64Column) args[0];
            double[] v0 = c0.values();
            long[] w0 = c0.validity().words();
            DictUtf8Column c1 = (DictUtf8Column) args[1];
            String[] d1 = c1.dictionary();
            int[] codes1 = c1.codes();
            long[] w1 = c1.validity().words();
            double[] out = new double[length];
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                if (!valid(w0, row)) { continue; }
                boolean p1 = valid(w1, row);
                String a1 = p1 ? d1[codes1[row]] : null;
                if (!p1 && !ACCEPT_NULLS) { continue; }
                double value = (double) FN.invokeExact(v0[row], a1);
                out[row] = value;
                present[row] = true;
            }
            return Float64Column.of(out, Validity.packed(present), length);
        }
    }

    public static final class SDD implements Loop {
        private static Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        private static final boolean ACCEPT_NULLS = CFG.acceptNulls;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            DictUtf8Column c0 = (DictUtf8Column) args[0];
            String[] d0 = c0.dictionary();
            int[] codes0 = c0.codes();
            long[] w0 = c0.validity().words();
            Float64Column c1 = (Float64Column) args[1];
            double[] v1 = c1.values();
            long[] w1 = c1.validity().words();
            double[] out = new double[length];
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                boolean p0 = valid(w0, row);
                String a0 = p0 ? d0[codes0[row]] : null;
                if (!p0 && !ACCEPT_NULLS) { continue; }
                if (!valid(w1, row)) { continue; }
                double value = (double) FN.invokeExact(a0, v1[row]);
                out[row] = value;
                present[row] = true;
            }
            return Float64Column.of(out, Validity.packed(present), length);
        }
    }

    public static final class LDD implements Loop {
        private static Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        private static final boolean ACCEPT_NULLS = CFG.acceptNulls;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            Int64Column c0 = (Int64Column) args[0];
            long[] v0 = c0.values();
            long[] w0 = c0.validity().words();
            Float64Column c1 = (Float64Column) args[1];
            double[] v1 = c1.values();
            long[] w1 = c1.validity().words();
            double[] out = new double[length];
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                if (!valid(w0, row)) { continue; }
                if (!valid(w1, row)) { continue; }
                double value = (double) FN.invokeExact(v0[row], v1[row]);
                out[row] = value;
                present[row] = true;
            }
            return Float64Column.of(out, Validity.packed(present), length);
        }
    }

    public static final class DLD implements Loop {
        private static Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        private static final boolean ACCEPT_NULLS = CFG.acceptNulls;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            Float64Column c0 = (Float64Column) args[0];
            double[] v0 = c0.values();
            long[] w0 = c0.validity().words();
            Int64Column c1 = (Int64Column) args[1];
            long[] v1 = c1.values();
            long[] w1 = c1.validity().words();
            double[] out = new double[length];
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                if (!valid(w0, row)) { continue; }
                if (!valid(w1, row)) { continue; }
                double value = (double) FN.invokeExact(v0[row], v1[row]);
                out[row] = value;
                present[row] = true;
            }
            return Float64Column.of(out, Validity.packed(present), length);
        }
    }

    public static final class S1L implements Loop {
        private static Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        private static final boolean ACCEPT_NULLS = CFG.acceptNulls;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            DictUtf8Column c0 = (DictUtf8Column) args[0];
            String[] d0 = c0.dictionary();
            int[] codes0 = c0.codes();
            long[] w0 = c0.validity().words();
            long[] out = new long[length];
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                boolean p0 = valid(w0, row);
                String a0 = p0 ? d0[codes0[row]] : null;
                if (!p0 && !ACCEPT_NULLS) { continue; }
                long value = (long) FN.invokeExact(a0);
                out[row] = value;
                present[row] = true;
            }
            return Int64Column.of(out, Validity.packed(present), length);
        }
    }

    public static final class S1D implements Loop {
        private static Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        private static final boolean ACCEPT_NULLS = CFG.acceptNulls;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            DictUtf8Column c0 = (DictUtf8Column) args[0];
            String[] d0 = c0.dictionary();
            int[] codes0 = c0.codes();
            long[] w0 = c0.validity().words();
            double[] out = new double[length];
            if (maskColumn == null && dense(w0, length)) {
                for (int row = 0; row < length; row++) {
                    out[row] = (double) FN.invokeExact(d0[codes0[row]]);
                }
                return Float64Column.of(out, Validity.allValid(length), length);
            }
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                boolean p0 = valid(w0, row);
                String a0 = p0 ? d0[codes0[row]] : null;
                if (!p0 && !ACCEPT_NULLS) { continue; }
                double value = (double) FN.invokeExact(a0);
                out[row] = value;
                present[row] = true;
            }
            return Float64Column.of(out, Validity.packed(present), length);
        }
    }

    public static final class D1B implements Loop {
        private static Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        private static final boolean ACCEPT_NULLS = CFG.acceptNulls;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            Float64Column c0 = (Float64Column) args[0];
            double[] v0 = c0.values();
            long[] w0 = c0.validity().words();
            byte[] out = new byte[length];
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                if (!valid(w0, row)) { continue; }
                boolean value = (boolean) FN.invokeExact(v0[row]);
                out[row] = value ? (byte) 1 : (byte) 0;
                present[row] = true;
            }
            return BoolColumn.of(out, Validity.packed(present), length);
        }
    }

    public static final class D2B implements Loop {
        private static Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        private static final boolean ACCEPT_NULLS = CFG.acceptNulls;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            Float64Column c0 = (Float64Column) args[0];
            double[] v0 = c0.values();
            long[] w0 = c0.validity().words();
            Float64Column c1 = (Float64Column) args[1];
            double[] v1 = c1.values();
            long[] w1 = c1.validity().words();
            byte[] out = new byte[length];
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                if (!valid(w0, row)) { continue; }
                if (!valid(w1, row)) { continue; }
                boolean value = (boolean) FN.invokeExact(v0[row], v1[row]);
                out[row] = value ? (byte) 1 : (byte) 0;
                present[row] = true;
            }
            return BoolColumn.of(out, Validity.packed(present), length);
        }
    }

}
