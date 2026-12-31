package com.ewoodbury.scarlet.columnar.internal;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;

/** Hidden-class loop templates for int, float, boolean, and predicate user function signatures. */
public final class UserCallTemplates2 {
    private UserCallTemplates2() {
    }

    public static final class I1I implements UserCallTemplates.Loop {
        private static UserCallTemplates.Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", UserCallTemplates.Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final UserCallTemplates.Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            Int32Column c0 = (Int32Column) args[0];
            int[] v0 = c0.values();
            long[] w0 = c0.validity().words();
            int[] out = new int[length];
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!UserCallTemplates.valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                if (!UserCallTemplates.valid(w0, row)) { continue; }
                int value = (int) FN.invokeExact(v0[row]);
                out[row] = value;
                present[row] = true;
            }
            return Int32Column.of(out, Validity.packed(present), length);
        }
    }

    public static final class I2I implements UserCallTemplates.Loop {
        private static UserCallTemplates.Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", UserCallTemplates.Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final UserCallTemplates.Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            Int32Column c0 = (Int32Column) args[0];
            int[] v0 = c0.values();
            long[] w0 = c0.validity().words();
            Int32Column c1 = (Int32Column) args[1];
            int[] v1 = c1.values();
            long[] w1 = c1.validity().words();
            int[] out = new int[length];
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!UserCallTemplates.valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                if (!UserCallTemplates.valid(w0, row)) { continue; }
                if (!UserCallTemplates.valid(w1, row)) { continue; }
                int value = (int) FN.invokeExact(v0[row], v1[row]);
                out[row] = value;
                present[row] = true;
            }
            return Int32Column.of(out, Validity.packed(present), length);
        }
    }

    public static final class I1L implements UserCallTemplates.Loop {
        private static UserCallTemplates.Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", UserCallTemplates.Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final UserCallTemplates.Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            Int32Column c0 = (Int32Column) args[0];
            int[] v0 = c0.values();
            long[] w0 = c0.validity().words();
            long[] out = new long[length];
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!UserCallTemplates.valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                if (!UserCallTemplates.valid(w0, row)) { continue; }
                long value = (long) FN.invokeExact(v0[row]);
                out[row] = value;
                present[row] = true;
            }
            return Int64Column.of(out, Validity.packed(present), length);
        }
    }

    public static final class I1D implements UserCallTemplates.Loop {
        private static UserCallTemplates.Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", UserCallTemplates.Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final UserCallTemplates.Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            Int32Column c0 = (Int32Column) args[0];
            int[] v0 = c0.values();
            long[] w0 = c0.validity().words();
            double[] out = new double[length];
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!UserCallTemplates.valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                if (!UserCallTemplates.valid(w0, row)) { continue; }
                double value = (double) FN.invokeExact(v0[row]);
                out[row] = value;
                present[row] = true;
            }
            return Float64Column.of(out, Validity.packed(present), length);
        }
    }

    public static final class I1B implements UserCallTemplates.Loop {
        private static UserCallTemplates.Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", UserCallTemplates.Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final UserCallTemplates.Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            Int32Column c0 = (Int32Column) args[0];
            int[] v0 = c0.values();
            long[] w0 = c0.validity().words();
            byte[] out = new byte[length];
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!UserCallTemplates.valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                if (!UserCallTemplates.valid(w0, row)) { continue; }
                boolean value = (boolean) FN.invokeExact(v0[row]);
                out[row] = value ? (byte) 1 : (byte) 0;
                present[row] = true;
            }
            return BoolColumn.of(out, Validity.packed(present), length);
        }
    }

    public static final class I2B implements UserCallTemplates.Loop {
        private static UserCallTemplates.Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", UserCallTemplates.Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final UserCallTemplates.Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            Int32Column c0 = (Int32Column) args[0];
            int[] v0 = c0.values();
            long[] w0 = c0.validity().words();
            Int32Column c1 = (Int32Column) args[1];
            int[] v1 = c1.values();
            long[] w1 = c1.validity().words();
            byte[] out = new byte[length];
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!UserCallTemplates.valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                if (!UserCallTemplates.valid(w0, row)) { continue; }
                if (!UserCallTemplates.valid(w1, row)) { continue; }
                boolean value = (boolean) FN.invokeExact(v0[row], v1[row]);
                out[row] = value ? (byte) 1 : (byte) 0;
                present[row] = true;
            }
            return BoolColumn.of(out, Validity.packed(present), length);
        }
    }

    public static final class L1B implements UserCallTemplates.Loop {
        private static UserCallTemplates.Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", UserCallTemplates.Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final UserCallTemplates.Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            Int64Column c0 = (Int64Column) args[0];
            long[] v0 = c0.values();
            long[] w0 = c0.validity().words();
            byte[] out = new byte[length];
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!UserCallTemplates.valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                if (!UserCallTemplates.valid(w0, row)) { continue; }
                boolean value = (boolean) FN.invokeExact(v0[row]);
                out[row] = value ? (byte) 1 : (byte) 0;
                present[row] = true;
            }
            return BoolColumn.of(out, Validity.packed(present), length);
        }
    }

    public static final class L2B implements UserCallTemplates.Loop {
        private static UserCallTemplates.Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", UserCallTemplates.Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final UserCallTemplates.Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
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
            byte[] out = new byte[length];
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!UserCallTemplates.valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                if (!UserCallTemplates.valid(w0, row)) { continue; }
                if (!UserCallTemplates.valid(w1, row)) { continue; }
                boolean value = (boolean) FN.invokeExact(v0[row], v1[row]);
                out[row] = value ? (byte) 1 : (byte) 0;
                present[row] = true;
            }
            return BoolColumn.of(out, Validity.packed(present), length);
        }
    }

    public static final class S1B implements UserCallTemplates.Loop {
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
            DictUtf8Column c0 = (DictUtf8Column) args[0];
            String[] d0 = c0.dictionary();
            int[] codes0 = c0.codes();
            long[] w0 = c0.validity().words();
            byte[] out = new byte[length];
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!UserCallTemplates.valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                boolean p0 = UserCallTemplates.valid(w0, row);
                String a0 = p0 ? d0[codes0[row]] : null;
                if (!p0 && !ACCEPT_NULLS) { continue; }
                boolean value = (boolean) FN.invokeExact(a0);
                out[row] = value ? (byte) 1 : (byte) 0;
                present[row] = true;
            }
            return BoolColumn.of(out, Validity.packed(present), length);
        }
    }

    public static final class F1F implements UserCallTemplates.Loop {
        private static UserCallTemplates.Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", UserCallTemplates.Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final UserCallTemplates.Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            Float32Column c0 = (Float32Column) args[0];
            float[] v0 = c0.values();
            long[] w0 = c0.validity().words();
            float[] out = new float[length];
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!UserCallTemplates.valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                if (!UserCallTemplates.valid(w0, row)) { continue; }
                float value = (float) FN.invokeExact(v0[row]);
                out[row] = value;
                present[row] = true;
            }
            return Float32Column.of(out, Validity.packed(present), length);
        }
    }

    public static final class F2F implements UserCallTemplates.Loop {
        private static UserCallTemplates.Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", UserCallTemplates.Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final UserCallTemplates.Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            Float32Column c0 = (Float32Column) args[0];
            float[] v0 = c0.values();
            long[] w0 = c0.validity().words();
            Float32Column c1 = (Float32Column) args[1];
            float[] v1 = c1.values();
            long[] w1 = c1.validity().words();
            float[] out = new float[length];
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!UserCallTemplates.valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                if (!UserCallTemplates.valid(w0, row)) { continue; }
                if (!UserCallTemplates.valid(w1, row)) { continue; }
                float value = (float) FN.invokeExact(v0[row], v1[row]);
                out[row] = value;
                present[row] = true;
            }
            return Float32Column.of(out, Validity.packed(present), length);
        }
    }

    public static final class B1B implements UserCallTemplates.Loop {
        private static UserCallTemplates.Config config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", UserCallTemplates.Config.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }
        private static final UserCallTemplates.Config CFG = config();
        private static final MethodHandle FN = CFG.handle;
        @Override
        public Column run(Column[] args, Column mask, int length) throws Throwable {
            BoolColumn maskColumn = (BoolColumn) mask;
            long[] maskWords = maskColumn == null ? null : maskColumn.validity().words();
            byte[] maskValues = maskColumn == null ? null : maskColumn.values();
            BoolColumn c0 = (BoolColumn) args[0];
            byte[] v0 = c0.values();
            long[] w0 = c0.validity().words();
            byte[] out = new byte[length];
            boolean[] present = new boolean[length];
            for (int row = 0; row < length; row++) {
                if (maskColumn != null && (!UserCallTemplates.valid(maskWords, row) || maskValues[row] != 1)) {
                    continue;
                }
                if (!UserCallTemplates.valid(w0, row)) { continue; }
                boolean value = (boolean) FN.invokeExact(v0[row] == 1);
                out[row] = value ? (byte) 1 : (byte) 0;
                present[row] = true;
            }
            return BoolColumn.of(out, Validity.packed(present), length);
        }
    }
}
