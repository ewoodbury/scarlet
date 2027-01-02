package com.ewoodbury.scarlet.columnar.internal;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.math.BigDecimal;

/**
 * One hidden class for a short run of numeric user calls.
 *
 * Each step is its own loop, and each call's handle is a static final, so the compiled loop can
 * inline invokeExact. A cast between calls is a step in the same class. Primitive nulls and a
 * false mask skip the call. At most MAX steps share one class.
 */
public final class FusedUserTemplates {
    /** Steps in one hidden class. A longer run is split. */
    public static final int MAX = 16;

    private FusedUserTemplates() {
    }

    /** The step that threw, so the caller can name that function. */
    public static final class StepFailed extends RuntimeException {
        public final int step;

        public StepFailed(int step, Throwable cause) {
            super(cause);
            this.step = step;
        }
    }

    /** Column arrays for one batch. A null validity word array means every row is present. */
    public static final class Banks {
        public double[][] d = new double[0][];
        public long[][] dv = new long[0][];
        public boolean[][] dp = new boolean[0][];
        public long[][] l = new long[0][];
        public long[][] lv = new long[0][];
        public boolean[][] lp = new boolean[0][];
        public int[][] i = new int[0][];
        public long[][] iv = new long[0][];
        public boolean[][] ip = new boolean[0][];
        public float[][] f = new float[0][];
        public long[][] fv = new long[0][];
        public long[][] m = new long[0][];
        public long[][] mv = new long[0][];
        public byte[][] maskV = new byte[0][];
        public long[][] maskW = new long[0][];
        public byte[][] boolOut = new byte[0][];
        public boolean[][] boolPresent = new boolean[0][];
        /** True when every input is present and no step has a mask. */
        public boolean dense;
    }

    /**
     * One fused program. Arrays are length MAX. Kind 0 is an unused slot. Source kinds are 1
     * double, 2 long, 3 int, 4 float, 5 decimal. Presence 0 reads validity words and 1 reads a
     * boolean array. Output kinds are 1 double, 2 long, 3 int, 4 boolean.
     */
    public static final class Plan {
        public final int n;
        public final int[] kind;
        public final MethodHandle[] handle;
        public final int[] ak;
        public final int[] ab;
        public final int[] ap;
        public final int[] bk;
        public final int[] bb;
        public final int[] bp;
        public final int[] mask;
        public final int[] scale;
        public final int[] outK;
        public final int[] outB;

        public Plan(
                int n,
                int[] kind,
                MethodHandle[] handle,
                int[] ak,
                int[] ab,
                int[] ap,
                int[] bk,
                int[] bb,
                int[] bp,
                int[] mask,
                int[] scale,
                int[] outK,
                int[] outB) {
            this.n = n;
            this.kind = kind;
            this.handle = handle;
            this.ak = ak;
            this.ab = ab;
            this.ap = ap;
            this.bk = bk;
            this.bb = bb;
            this.bp = bp;
            this.mask = mask;
            this.scale = scale;
            this.outK = outK;
            this.outB = outB;
        }
    }

    /** Runs one program over a batch. */
    public interface Pass {
        Column[] run(Banks banks, int length) throws Throwable;
    }

    /** The hidden-class template. Instantiated only as a hidden class with class data. */
    public static final class Numeric implements Pass {
        private static Plan config() {
            try {
                return MethodHandles.classData(MethodHandles.lookup(), "_", Plan.class);
            } catch (IllegalAccessException failed) {
                throw new ExceptionInInitializerError(failed);
            }
        }

        private static final Plan CFG = config();
        private static final int N = CFG.n;
        private static final boolean DOUBLES = doublesOnly();
        private static final int K0 = CFG.kind[0];
        private static final MethodHandle H0 = CFG.handle[0];
        private static final int AK0 = CFG.ak[0];
        private static final int AB0 = CFG.ab[0];
        private static final int AP0 = CFG.ap[0];
        private static final int BK0 = CFG.bk[0];
        private static final int BB0 = CFG.bb[0];
        private static final int BP0 = CFG.bp[0];
        private static final int MS0 = CFG.mask[0];
        private static final int SC0 = CFG.scale[0];
        private static final int OK0 = CFG.outK[0];
        private static final int OB0 = CFG.outB[0];
        private static final int K1 = CFG.kind[1];
        private static final MethodHandle H1 = CFG.handle[1];
        private static final int AK1 = CFG.ak[1];
        private static final int AB1 = CFG.ab[1];
        private static final int AP1 = CFG.ap[1];
        private static final int BK1 = CFG.bk[1];
        private static final int BB1 = CFG.bb[1];
        private static final int BP1 = CFG.bp[1];
        private static final int MS1 = CFG.mask[1];
        private static final int SC1 = CFG.scale[1];
        private static final int OK1 = CFG.outK[1];
        private static final int OB1 = CFG.outB[1];
        private static final int K2 = CFG.kind[2];
        private static final MethodHandle H2 = CFG.handle[2];
        private static final int AK2 = CFG.ak[2];
        private static final int AB2 = CFG.ab[2];
        private static final int AP2 = CFG.ap[2];
        private static final int BK2 = CFG.bk[2];
        private static final int BB2 = CFG.bb[2];
        private static final int BP2 = CFG.bp[2];
        private static final int MS2 = CFG.mask[2];
        private static final int SC2 = CFG.scale[2];
        private static final int OK2 = CFG.outK[2];
        private static final int OB2 = CFG.outB[2];
        private static final int K3 = CFG.kind[3];
        private static final MethodHandle H3 = CFG.handle[3];
        private static final int AK3 = CFG.ak[3];
        private static final int AB3 = CFG.ab[3];
        private static final int AP3 = CFG.ap[3];
        private static final int BK3 = CFG.bk[3];
        private static final int BB3 = CFG.bb[3];
        private static final int BP3 = CFG.bp[3];
        private static final int MS3 = CFG.mask[3];
        private static final int SC3 = CFG.scale[3];
        private static final int OK3 = CFG.outK[3];
        private static final int OB3 = CFG.outB[3];
        private static final int K4 = CFG.kind[4];
        private static final MethodHandle H4 = CFG.handle[4];
        private static final int AK4 = CFG.ak[4];
        private static final int AB4 = CFG.ab[4];
        private static final int AP4 = CFG.ap[4];
        private static final int BK4 = CFG.bk[4];
        private static final int BB4 = CFG.bb[4];
        private static final int BP4 = CFG.bp[4];
        private static final int MS4 = CFG.mask[4];
        private static final int SC4 = CFG.scale[4];
        private static final int OK4 = CFG.outK[4];
        private static final int OB4 = CFG.outB[4];
        private static final int K5 = CFG.kind[5];
        private static final MethodHandle H5 = CFG.handle[5];
        private static final int AK5 = CFG.ak[5];
        private static final int AB5 = CFG.ab[5];
        private static final int AP5 = CFG.ap[5];
        private static final int BK5 = CFG.bk[5];
        private static final int BB5 = CFG.bb[5];
        private static final int BP5 = CFG.bp[5];
        private static final int MS5 = CFG.mask[5];
        private static final int SC5 = CFG.scale[5];
        private static final int OK5 = CFG.outK[5];
        private static final int OB5 = CFG.outB[5];
        private static final int K6 = CFG.kind[6];
        private static final MethodHandle H6 = CFG.handle[6];
        private static final int AK6 = CFG.ak[6];
        private static final int AB6 = CFG.ab[6];
        private static final int AP6 = CFG.ap[6];
        private static final int BK6 = CFG.bk[6];
        private static final int BB6 = CFG.bb[6];
        private static final int BP6 = CFG.bp[6];
        private static final int MS6 = CFG.mask[6];
        private static final int SC6 = CFG.scale[6];
        private static final int OK6 = CFG.outK[6];
        private static final int OB6 = CFG.outB[6];
        private static final int K7 = CFG.kind[7];
        private static final MethodHandle H7 = CFG.handle[7];
        private static final int AK7 = CFG.ak[7];
        private static final int AB7 = CFG.ab[7];
        private static final int AP7 = CFG.ap[7];
        private static final int BK7 = CFG.bk[7];
        private static final int BB7 = CFG.bb[7];
        private static final int BP7 = CFG.bp[7];
        private static final int MS7 = CFG.mask[7];
        private static final int SC7 = CFG.scale[7];
        private static final int OK7 = CFG.outK[7];
        private static final int OB7 = CFG.outB[7];
        private static final int K8 = CFG.kind[8];
        private static final MethodHandle H8 = CFG.handle[8];
        private static final int AK8 = CFG.ak[8];
        private static final int AB8 = CFG.ab[8];
        private static final int AP8 = CFG.ap[8];
        private static final int BK8 = CFG.bk[8];
        private static final int BB8 = CFG.bb[8];
        private static final int BP8 = CFG.bp[8];
        private static final int MS8 = CFG.mask[8];
        private static final int SC8 = CFG.scale[8];
        private static final int OK8 = CFG.outK[8];
        private static final int OB8 = CFG.outB[8];
        private static final int K9 = CFG.kind[9];
        private static final MethodHandle H9 = CFG.handle[9];
        private static final int AK9 = CFG.ak[9];
        private static final int AB9 = CFG.ab[9];
        private static final int AP9 = CFG.ap[9];
        private static final int BK9 = CFG.bk[9];
        private static final int BB9 = CFG.bb[9];
        private static final int BP9 = CFG.bp[9];
        private static final int MS9 = CFG.mask[9];
        private static final int SC9 = CFG.scale[9];
        private static final int OK9 = CFG.outK[9];
        private static final int OB9 = CFG.outB[9];
        private static final int K10 = CFG.kind[10];
        private static final MethodHandle H10 = CFG.handle[10];
        private static final int AK10 = CFG.ak[10];
        private static final int AB10 = CFG.ab[10];
        private static final int AP10 = CFG.ap[10];
        private static final int BK10 = CFG.bk[10];
        private static final int BB10 = CFG.bb[10];
        private static final int BP10 = CFG.bp[10];
        private static final int MS10 = CFG.mask[10];
        private static final int SC10 = CFG.scale[10];
        private static final int OK10 = CFG.outK[10];
        private static final int OB10 = CFG.outB[10];
        private static final int K11 = CFG.kind[11];
        private static final MethodHandle H11 = CFG.handle[11];
        private static final int AK11 = CFG.ak[11];
        private static final int AB11 = CFG.ab[11];
        private static final int AP11 = CFG.ap[11];
        private static final int BK11 = CFG.bk[11];
        private static final int BB11 = CFG.bb[11];
        private static final int BP11 = CFG.bp[11];
        private static final int MS11 = CFG.mask[11];
        private static final int SC11 = CFG.scale[11];
        private static final int OK11 = CFG.outK[11];
        private static final int OB11 = CFG.outB[11];
        private static final int K12 = CFG.kind[12];
        private static final MethodHandle H12 = CFG.handle[12];
        private static final int AK12 = CFG.ak[12];
        private static final int AB12 = CFG.ab[12];
        private static final int AP12 = CFG.ap[12];
        private static final int BK12 = CFG.bk[12];
        private static final int BB12 = CFG.bb[12];
        private static final int BP12 = CFG.bp[12];
        private static final int MS12 = CFG.mask[12];
        private static final int SC12 = CFG.scale[12];
        private static final int OK12 = CFG.outK[12];
        private static final int OB12 = CFG.outB[12];
        private static final int K13 = CFG.kind[13];
        private static final MethodHandle H13 = CFG.handle[13];
        private static final int AK13 = CFG.ak[13];
        private static final int AB13 = CFG.ab[13];
        private static final int AP13 = CFG.ap[13];
        private static final int BK13 = CFG.bk[13];
        private static final int BB13 = CFG.bb[13];
        private static final int BP13 = CFG.bp[13];
        private static final int MS13 = CFG.mask[13];
        private static final int SC13 = CFG.scale[13];
        private static final int OK13 = CFG.outK[13];
        private static final int OB13 = CFG.outB[13];
        private static final int K14 = CFG.kind[14];
        private static final MethodHandle H14 = CFG.handle[14];
        private static final int AK14 = CFG.ak[14];
        private static final int AB14 = CFG.ab[14];
        private static final int AP14 = CFG.ap[14];
        private static final int BK14 = CFG.bk[14];
        private static final int BB14 = CFG.bb[14];
        private static final int BP14 = CFG.bp[14];
        private static final int MS14 = CFG.mask[14];
        private static final int SC14 = CFG.scale[14];
        private static final int OK14 = CFG.outK[14];
        private static final int OB14 = CFG.outB[14];
        private static final int K15 = CFG.kind[15];
        private static final MethodHandle H15 = CFG.handle[15];
        private static final int AK15 = CFG.ak[15];
        private static final int AB15 = CFG.ab[15];
        private static final int AP15 = CFG.ap[15];
        private static final int BK15 = CFG.bk[15];
        private static final int BB15 = CFG.bb[15];
        private static final int BP15 = CFG.bp[15];
        private static final int MS15 = CFG.mask[15];
        private static final int SC15 = CFG.scale[15];
        private static final int OK15 = CFG.outK[15];
        private static final int OB15 = CFG.outB[15];

        private static boolean doublesOnly() {
            int step = 0;
            while (step < N) {
                int kind = CFG.kind[step];
                if (kind != 1 && kind != 2) {
                    return false;
                }
                step += 1;
            }
            return true;
        }

        @Override
        public Column[] run(Banks banks, int length) throws Throwable {
            boolean[] gap = new boolean[MAX];
            if (banks.dense) {
                denseRows(banks, length);
            } else {
                sparseRows(banks, length, gap);
            }
            Column[] out = new Column[N];
            int step = 0;
            while (step < N) {
                out[step] = finish(step, banks, length, gap[step]);
                step += 1;
            }
            return out;
        }

        private static void denseRows(Banks banks, int length) throws Throwable {
            if (DOUBLES) {
                if (N > 0) doubleDense0(banks, length);
                if (N > 1) doubleDense1(banks, length);
                if (N > 2) doubleDense2(banks, length);
                if (N > 3) doubleDense3(banks, length);
                if (N > 4) doubleDense4(banks, length);
                if (N > 5) doubleDense5(banks, length);
                if (N > 6) doubleDense6(banks, length);
                if (N > 7) doubleDense7(banks, length);
                if (N > 8) doubleDense8(banks, length);
                if (N > 9) doubleDense9(banks, length);
                if (N > 10) doubleDense10(banks, length);
                if (N > 11) doubleDense11(banks, length);
                if (N > 12) doubleDense12(banks, length);
                if (N > 13) doubleDense13(banks, length);
                if (N > 14) doubleDense14(banks, length);
                if (N > 15) doubleDense15(banks, length);
            } else {
                if (N > 0) generalDense0(banks, length);
                if (N > 1) generalDense1(banks, length);
                if (N > 2) generalDense2(banks, length);
                if (N > 3) generalDense3(banks, length);
                if (N > 4) generalDense4(banks, length);
                if (N > 5) generalDense5(banks, length);
                if (N > 6) generalDense6(banks, length);
                if (N > 7) generalDense7(banks, length);
                if (N > 8) generalDense8(banks, length);
                if (N > 9) generalDense9(banks, length);
                if (N > 10) generalDense10(banks, length);
                if (N > 11) generalDense11(banks, length);
                if (N > 12) generalDense12(banks, length);
                if (N > 13) generalDense13(banks, length);
                if (N > 14) generalDense14(banks, length);
                if (N > 15) generalDense15(banks, length);
            }
        }

        private static void sparseRows(Banks banks, int length, boolean[] gap) throws Throwable {
            if (DOUBLES) {
                if (N > 0) doubleSparse0(banks, length, gap);
                if (N > 1) doubleSparse1(banks, length, gap);
                if (N > 2) doubleSparse2(banks, length, gap);
                if (N > 3) doubleSparse3(banks, length, gap);
                if (N > 4) doubleSparse4(banks, length, gap);
                if (N > 5) doubleSparse5(banks, length, gap);
                if (N > 6) doubleSparse6(banks, length, gap);
                if (N > 7) doubleSparse7(banks, length, gap);
                if (N > 8) doubleSparse8(banks, length, gap);
                if (N > 9) doubleSparse9(banks, length, gap);
                if (N > 10) doubleSparse10(banks, length, gap);
                if (N > 11) doubleSparse11(banks, length, gap);
                if (N > 12) doubleSparse12(banks, length, gap);
                if (N > 13) doubleSparse13(banks, length, gap);
                if (N > 14) doubleSparse14(banks, length, gap);
                if (N > 15) doubleSparse15(banks, length, gap);
            } else {
                if (N > 0) generalSparse0(banks, length, gap);
                if (N > 1) generalSparse1(banks, length, gap);
                if (N > 2) generalSparse2(banks, length, gap);
                if (N > 3) generalSparse3(banks, length, gap);
                if (N > 4) generalSparse4(banks, length, gap);
                if (N > 5) generalSparse5(banks, length, gap);
                if (N > 6) generalSparse6(banks, length, gap);
                if (N > 7) generalSparse7(banks, length, gap);
                if (N > 8) generalSparse8(banks, length, gap);
                if (N > 9) generalSparse9(banks, length, gap);
                if (N > 10) generalSparse10(banks, length, gap);
                if (N > 11) generalSparse11(banks, length, gap);
                if (N > 12) generalSparse12(banks, length, gap);
                if (N > 13) generalSparse13(banks, length, gap);
                if (N > 14) generalSparse14(banks, length, gap);
                if (N > 15) generalSparse15(banks, length, gap);
            }
        }

        private static boolean fire(
                int mask,
                int ak,
                int ab,
                int ap,
                int bk,
                int bb,
                int bp,
                Banks banks,
                int row) {
            if (mask >= 0) {
                long[] words = banks.maskW[mask];
                if ((words != null && !UserCallTemplates.valid(words, row))
                        || banks.maskV[mask][row] != 1) {
                    return false;
                }
            }
            if (ak != 0 && !on(ak, ab, ap, banks, row)) {
                return false;
            }
            if (bk != 0 && !on(bk, bb, bp, banks, row)) {
                return false;
            }
            return true;
        }

        private static boolean on(int kind, int bank, int presence, Banks banks, int row) {
            if (presence == 1) {
                boolean[] bits = presentOf(kind, bank, banks);
                return bits == null || bits[row];
            }
            long[] words = wordsOf(kind, bank, banks);
            return words == null || UserCallTemplates.valid(words, row);
        }

        private static long[] wordsOf(int kind, int bank, Banks banks) {
            if (kind == 1) {
                return banks.dv[bank];
            }
            if (kind == 2) {
                return banks.lv[bank];
            }
            if (kind == 3) {
                return banks.iv[bank];
            }
            if (kind == 4) {
                return banks.fv[bank];
            }
            return banks.mv[bank];
        }

        private static boolean[] presentOf(int kind, int bank, Banks banks) {
            if (kind == 1) {
                return banks.dp[bank];
            }
            if (kind == 2) {
                return banks.lp[bank];
            }
            if (kind == 4) {
                return banks.boolPresent[bank];
            }
            return banks.ip[bank];
        }

        private static Column finish(int step, Banks banks, int length, boolean gap) {
            int kind = CFG.outK[step];
            int bank = CFG.outB[step];
            Validity validity =
                    gap ? Validity.packed(presentOf(kind, bank, banks)) : Validity.allValid(length);
            if (kind == 1) {
                return Float64Column.of(banks.d[bank], validity, length);
            }
            if (kind == 2) {
                return Int64Column.of(banks.l[bank], validity, length);
            }
            if (kind == 4) {
                return BoolColumn.of(banks.boolOut[bank], validity, length);
            }
            return Int32Column.of(banks.i[bank], validity, length);
        }

        /** Drops fractional digits toward zero, matching decimal-to-long casts. */
        private static long decToLong(long unscaled, int scale) {
            if (scale == 0) {
                return unscaled;
            }
            long factor = 1L;
            int left = scale;
            while (left > 0) {
                factor *= 10L;
                left -= 1;
            }
            return unscaled / factor;
        }

        private static void doubleDense0(Banks banks, int length) throws Throwable {
            try {
                doubleDenseLoop0(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(0, ex);
            }
        }

        private static void doubleDenseLoop0(Banks banks, int length) throws Throwable {
            double[] out = banks.d[OB0];
            double[] a = banks.d[AB0];
            if (K0 == 1) {
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H0.invokeExact(a[row]);
                }
            } else {
                double[] b = banks.d[BB0];
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H0.invokeExact(a[row], b[row]);
                }
            }
        }



        private static void doubleSparse0(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                doubleSparseLoop0(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(0, ex);
            }
        }

        private static void doubleSparseLoop0(Banks banks, int length, boolean[] gap) throws Throwable {
            double[] out = banks.d[OB0];
            double[] a = banks.d[AB0];
            boolean[] wrote = banks.dp[OB0];
            long[] maskWords = MS0 >= 0 ? banks.maskW[MS0] : null;
            byte[] maskValues = MS0 >= 0 ? banks.maskV[MS0] : null;
            long[] wordsA = AP0 == 1 ? null : banks.dv[AB0];
            boolean[] bitsA = AP0 == 1 ? banks.dp[AB0] : null;
            if (K0 == 1) {
                for (int row = 0; row < length; row++) {
                    if (MS0 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[0] = true;
                        continue;
                    }
                    if (AP0 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[0] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[0] = true;
                        continue;
                    }
                    out[row] = (double) H0.invokeExact(a[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            } else {
                double[] b = banks.d[BB0];
                long[] wordsB = BP0 == 1 ? null : banks.dv[BB0];
                boolean[] bitsB = BP0 == 1 ? banks.dp[BB0] : null;
                for (int row = 0; row < length; row++) {
                    if (MS0 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[0] = true;
                        continue;
                    }
                    if (AP0 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[0] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[0] = true;
                        continue;
                    }
                    if (BP0 == 1) {
                        if (bitsB != null && !bitsB[row]) {
                            gap[0] = true;
                            continue;
                        }
                    } else if (wordsB != null && !UserCallTemplates.valid(wordsB, row)) {
                        gap[0] = true;
                        continue;
                    }
                    out[row] = (double) H0.invokeExact(a[row], b[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            }
        }



        private static void generalDense0(Banks banks, int length) throws Throwable {
            try {
                generalDenseLoop0(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(0, ex);
            }
        }

        private static void generalDenseLoop0(Banks banks, int length) throws Throwable {
            switch (K0) {
                case 1 -> {
                    double[] out = banks.d[OB0];
                    double[] a = banks.d[AB0];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H0.invokeExact(a[row]);
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB0];
                    double[] a = banks.d[AB0];
                    double[] b = banks.d[BB0];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H0.invokeExact(a[row], b[row]);
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB0];
                    long[] a = banks.l[AB0];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H0.invokeExact(a[row]);
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB0];
                    long[] a = banks.l[AB0];
                    long[] b = banks.l[BB0];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H0.invokeExact(a[row], b[row]);
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB0];
                    int[] a = banks.i[AB0];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H0.invokeExact(a[row]);
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB0];
                    int[] a = banks.i[AB0];
                    int[] b = banks.i[BB0];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H0.invokeExact(a[row], b[row]);
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB0];
                    int[] a = banks.i[AB0];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB0];
                    long[] a = banks.l[AB0];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB0];
                    float[] a = banks.f[AB0];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB0];
                    long[] a = banks.m[AB0];
                    for (int row = 0; row < length; row++) {
                        out[row] = BigDecimal.valueOf(a[row], SC0).doubleValue();
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB0];
                    int[] a = banks.i[AB0];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB0];
                    double[] a = banks.d[AB0];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB0];
                    float[] a = banks.f[AB0];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB0];
                    long[] a = banks.m[AB0];
                    for (int row = 0; row < length; row++) {
                        out[row] = decToLong(a[row], SC0);
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB0];
                    long[] a = banks.l[AB0];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB0];
                    double[] a = banks.d[AB0];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB0];
                    float[] a = banks.f[AB0];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB0];
                    double[] a = banks.d[AB0];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H0.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB0];
                    long[] a = banks.l[AB0];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H0.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB0];
                    int[] a = banks.i[AB0];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H0.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void generalSparse0(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                generalSparseLoop0(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(0, ex);
            }
        }

        private static void generalSparseLoop0(Banks banks, int length, boolean[] gap) throws Throwable {
            boolean[] wrote = presentOf(OK0, OB0, banks);
            switch (K0) {
                case 1 -> {
                    double[] out = banks.d[OB0];
                    double[] a = banks.d[AB0];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS0, AK0, AB0, AP0, BK0, BB0, BP0, banks, row)) {
                            gap[0] = true;
                        } else {
                            out[row] = (double) H0.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB0];
                    double[] a = banks.d[AB0];
                    double[] b = banks.d[BB0];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS0, AK0, AB0, AP0, BK0, BB0, BP0, banks, row)) {
                            gap[0] = true;
                        } else {
                            out[row] = (double) H0.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB0];
                    long[] a = banks.l[AB0];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS0, AK0, AB0, AP0, BK0, BB0, BP0, banks, row)) {
                            gap[0] = true;
                        } else {
                            out[row] = (long) H0.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB0];
                    long[] a = banks.l[AB0];
                    long[] b = banks.l[BB0];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS0, AK0, AB0, AP0, BK0, BB0, BP0, banks, row)) {
                            gap[0] = true;
                        } else {
                            out[row] = (long) H0.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB0];
                    int[] a = banks.i[AB0];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS0, AK0, AB0, AP0, BK0, BB0, BP0, banks, row)) {
                            gap[0] = true;
                        } else {
                            out[row] = (int) H0.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB0];
                    int[] a = banks.i[AB0];
                    int[] b = banks.i[BB0];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS0, AK0, AB0, AP0, BK0, BB0, BP0, banks, row)) {
                            gap[0] = true;
                        } else {
                            out[row] = (int) H0.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB0];
                    int[] a = banks.i[AB0];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS0, AK0, AB0, AP0, BK0, BB0, BP0, banks, row)) {
                            gap[0] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB0];
                    long[] a = banks.l[AB0];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS0, AK0, AB0, AP0, BK0, BB0, BP0, banks, row)) {
                            gap[0] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB0];
                    float[] a = banks.f[AB0];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS0, AK0, AB0, AP0, BK0, BB0, BP0, banks, row)) {
                            gap[0] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB0];
                    long[] a = banks.m[AB0];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS0, AK0, AB0, AP0, BK0, BB0, BP0, banks, row)) {
                            gap[0] = true;
                        } else {
                            out[row] = BigDecimal.valueOf(a[row], SC0).doubleValue();
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB0];
                    int[] a = banks.i[AB0];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS0, AK0, AB0, AP0, BK0, BB0, BP0, banks, row)) {
                            gap[0] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB0];
                    double[] a = banks.d[AB0];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS0, AK0, AB0, AP0, BK0, BB0, BP0, banks, row)) {
                            gap[0] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB0];
                    float[] a = banks.f[AB0];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS0, AK0, AB0, AP0, BK0, BB0, BP0, banks, row)) {
                            gap[0] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB0];
                    long[] a = banks.m[AB0];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS0, AK0, AB0, AP0, BK0, BB0, BP0, banks, row)) {
                            gap[0] = true;
                        } else {
                            out[row] = decToLong(a[row], SC0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB0];
                    long[] a = banks.l[AB0];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS0, AK0, AB0, AP0, BK0, BB0, BP0, banks, row)) {
                            gap[0] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB0];
                    double[] a = banks.d[AB0];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS0, AK0, AB0, AP0, BK0, BB0, BP0, banks, row)) {
                            gap[0] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB0];
                    float[] a = banks.f[AB0];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS0, AK0, AB0, AP0, BK0, BB0, BP0, banks, row)) {
                            gap[0] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB0];
                    double[] a = banks.d[AB0];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS0, AK0, AB0, AP0, BK0, BB0, BP0, banks, row)) {
                            gap[0] = true;
                        } else {
                            out[row] = (byte) (((boolean) H0.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB0];
                    long[] a = banks.l[AB0];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS0, AK0, AB0, AP0, BK0, BB0, BP0, banks, row)) {
                            gap[0] = true;
                        } else {
                            out[row] = (byte) (((boolean) H0.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB0];
                    int[] a = banks.i[AB0];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS0, AK0, AB0, AP0, BK0, BB0, BP0, banks, row)) {
                            gap[0] = true;
                        } else {
                            out[row] = (byte) (((boolean) H0.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void doubleDense1(Banks banks, int length) throws Throwable {
            try {
                doubleDenseLoop1(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(1, ex);
            }
        }

        private static void doubleDenseLoop1(Banks banks, int length) throws Throwable {
            double[] out = banks.d[OB1];
            double[] a = banks.d[AB1];
            if (K1 == 1) {
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H1.invokeExact(a[row]);
                }
            } else {
                double[] b = banks.d[BB1];
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H1.invokeExact(a[row], b[row]);
                }
            }
        }



        private static void doubleSparse1(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                doubleSparseLoop1(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(1, ex);
            }
        }

        private static void doubleSparseLoop1(Banks banks, int length, boolean[] gap) throws Throwable {
            double[] out = banks.d[OB1];
            double[] a = banks.d[AB1];
            boolean[] wrote = banks.dp[OB1];
            long[] maskWords = MS1 >= 0 ? banks.maskW[MS1] : null;
            byte[] maskValues = MS1 >= 0 ? banks.maskV[MS1] : null;
            long[] wordsA = AP1 == 1 ? null : banks.dv[AB1];
            boolean[] bitsA = AP1 == 1 ? banks.dp[AB1] : null;
            if (K1 == 1) {
                for (int row = 0; row < length; row++) {
                    if (MS1 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[1] = true;
                        continue;
                    }
                    if (AP1 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[1] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[1] = true;
                        continue;
                    }
                    out[row] = (double) H1.invokeExact(a[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            } else {
                double[] b = banks.d[BB1];
                long[] wordsB = BP1 == 1 ? null : banks.dv[BB1];
                boolean[] bitsB = BP1 == 1 ? banks.dp[BB1] : null;
                for (int row = 0; row < length; row++) {
                    if (MS1 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[1] = true;
                        continue;
                    }
                    if (AP1 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[1] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[1] = true;
                        continue;
                    }
                    if (BP1 == 1) {
                        if (bitsB != null && !bitsB[row]) {
                            gap[1] = true;
                            continue;
                        }
                    } else if (wordsB != null && !UserCallTemplates.valid(wordsB, row)) {
                        gap[1] = true;
                        continue;
                    }
                    out[row] = (double) H1.invokeExact(a[row], b[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            }
        }



        private static void generalDense1(Banks banks, int length) throws Throwable {
            try {
                generalDenseLoop1(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(1, ex);
            }
        }

        private static void generalDenseLoop1(Banks banks, int length) throws Throwable {
            switch (K1) {
                case 1 -> {
                    double[] out = banks.d[OB1];
                    double[] a = banks.d[AB1];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H1.invokeExact(a[row]);
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB1];
                    double[] a = banks.d[AB1];
                    double[] b = banks.d[BB1];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H1.invokeExact(a[row], b[row]);
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB1];
                    long[] a = banks.l[AB1];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H1.invokeExact(a[row]);
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB1];
                    long[] a = banks.l[AB1];
                    long[] b = banks.l[BB1];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H1.invokeExact(a[row], b[row]);
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB1];
                    int[] a = banks.i[AB1];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H1.invokeExact(a[row]);
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB1];
                    int[] a = banks.i[AB1];
                    int[] b = banks.i[BB1];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H1.invokeExact(a[row], b[row]);
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB1];
                    int[] a = banks.i[AB1];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB1];
                    long[] a = banks.l[AB1];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB1];
                    float[] a = banks.f[AB1];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB1];
                    long[] a = banks.m[AB1];
                    for (int row = 0; row < length; row++) {
                        out[row] = BigDecimal.valueOf(a[row], SC1).doubleValue();
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB1];
                    int[] a = banks.i[AB1];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB1];
                    double[] a = banks.d[AB1];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB1];
                    float[] a = banks.f[AB1];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB1];
                    long[] a = banks.m[AB1];
                    for (int row = 0; row < length; row++) {
                        out[row] = decToLong(a[row], SC1);
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB1];
                    long[] a = banks.l[AB1];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB1];
                    double[] a = banks.d[AB1];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB1];
                    float[] a = banks.f[AB1];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB1];
                    double[] a = banks.d[AB1];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H1.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB1];
                    long[] a = banks.l[AB1];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H1.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB1];
                    int[] a = banks.i[AB1];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H1.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void generalSparse1(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                generalSparseLoop1(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(1, ex);
            }
        }

        private static void generalSparseLoop1(Banks banks, int length, boolean[] gap) throws Throwable {
            boolean[] wrote = presentOf(OK1, OB1, banks);
            switch (K1) {
                case 1 -> {
                    double[] out = banks.d[OB1];
                    double[] a = banks.d[AB1];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS1, AK1, AB1, AP1, BK1, BB1, BP1, banks, row)) {
                            gap[1] = true;
                        } else {
                            out[row] = (double) H1.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB1];
                    double[] a = banks.d[AB1];
                    double[] b = banks.d[BB1];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS1, AK1, AB1, AP1, BK1, BB1, BP1, banks, row)) {
                            gap[1] = true;
                        } else {
                            out[row] = (double) H1.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB1];
                    long[] a = banks.l[AB1];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS1, AK1, AB1, AP1, BK1, BB1, BP1, banks, row)) {
                            gap[1] = true;
                        } else {
                            out[row] = (long) H1.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB1];
                    long[] a = banks.l[AB1];
                    long[] b = banks.l[BB1];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS1, AK1, AB1, AP1, BK1, BB1, BP1, banks, row)) {
                            gap[1] = true;
                        } else {
                            out[row] = (long) H1.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB1];
                    int[] a = banks.i[AB1];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS1, AK1, AB1, AP1, BK1, BB1, BP1, banks, row)) {
                            gap[1] = true;
                        } else {
                            out[row] = (int) H1.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB1];
                    int[] a = banks.i[AB1];
                    int[] b = banks.i[BB1];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS1, AK1, AB1, AP1, BK1, BB1, BP1, banks, row)) {
                            gap[1] = true;
                        } else {
                            out[row] = (int) H1.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB1];
                    int[] a = banks.i[AB1];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS1, AK1, AB1, AP1, BK1, BB1, BP1, banks, row)) {
                            gap[1] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB1];
                    long[] a = banks.l[AB1];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS1, AK1, AB1, AP1, BK1, BB1, BP1, banks, row)) {
                            gap[1] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB1];
                    float[] a = banks.f[AB1];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS1, AK1, AB1, AP1, BK1, BB1, BP1, banks, row)) {
                            gap[1] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB1];
                    long[] a = banks.m[AB1];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS1, AK1, AB1, AP1, BK1, BB1, BP1, banks, row)) {
                            gap[1] = true;
                        } else {
                            out[row] = BigDecimal.valueOf(a[row], SC1).doubleValue();
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB1];
                    int[] a = banks.i[AB1];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS1, AK1, AB1, AP1, BK1, BB1, BP1, banks, row)) {
                            gap[1] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB1];
                    double[] a = banks.d[AB1];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS1, AK1, AB1, AP1, BK1, BB1, BP1, banks, row)) {
                            gap[1] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB1];
                    float[] a = banks.f[AB1];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS1, AK1, AB1, AP1, BK1, BB1, BP1, banks, row)) {
                            gap[1] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB1];
                    long[] a = banks.m[AB1];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS1, AK1, AB1, AP1, BK1, BB1, BP1, banks, row)) {
                            gap[1] = true;
                        } else {
                            out[row] = decToLong(a[row], SC1);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB1];
                    long[] a = banks.l[AB1];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS1, AK1, AB1, AP1, BK1, BB1, BP1, banks, row)) {
                            gap[1] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB1];
                    double[] a = banks.d[AB1];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS1, AK1, AB1, AP1, BK1, BB1, BP1, banks, row)) {
                            gap[1] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB1];
                    float[] a = banks.f[AB1];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS1, AK1, AB1, AP1, BK1, BB1, BP1, banks, row)) {
                            gap[1] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB1];
                    double[] a = banks.d[AB1];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS1, AK1, AB1, AP1, BK1, BB1, BP1, banks, row)) {
                            gap[1] = true;
                        } else {
                            out[row] = (byte) (((boolean) H1.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB1];
                    long[] a = banks.l[AB1];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS1, AK1, AB1, AP1, BK1, BB1, BP1, banks, row)) {
                            gap[1] = true;
                        } else {
                            out[row] = (byte) (((boolean) H1.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB1];
                    int[] a = banks.i[AB1];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS1, AK1, AB1, AP1, BK1, BB1, BP1, banks, row)) {
                            gap[1] = true;
                        } else {
                            out[row] = (byte) (((boolean) H1.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void doubleDense2(Banks banks, int length) throws Throwable {
            try {
                doubleDenseLoop2(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(2, ex);
            }
        }

        private static void doubleDenseLoop2(Banks banks, int length) throws Throwable {
            double[] out = banks.d[OB2];
            double[] a = banks.d[AB2];
            if (K2 == 1) {
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H2.invokeExact(a[row]);
                }
            } else {
                double[] b = banks.d[BB2];
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H2.invokeExact(a[row], b[row]);
                }
            }
        }



        private static void doubleSparse2(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                doubleSparseLoop2(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(2, ex);
            }
        }

        private static void doubleSparseLoop2(Banks banks, int length, boolean[] gap) throws Throwable {
            double[] out = banks.d[OB2];
            double[] a = banks.d[AB2];
            boolean[] wrote = banks.dp[OB2];
            long[] maskWords = MS2 >= 0 ? banks.maskW[MS2] : null;
            byte[] maskValues = MS2 >= 0 ? banks.maskV[MS2] : null;
            long[] wordsA = AP2 == 1 ? null : banks.dv[AB2];
            boolean[] bitsA = AP2 == 1 ? banks.dp[AB2] : null;
            if (K2 == 1) {
                for (int row = 0; row < length; row++) {
                    if (MS2 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[2] = true;
                        continue;
                    }
                    if (AP2 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[2] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[2] = true;
                        continue;
                    }
                    out[row] = (double) H2.invokeExact(a[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            } else {
                double[] b = banks.d[BB2];
                long[] wordsB = BP2 == 1 ? null : banks.dv[BB2];
                boolean[] bitsB = BP2 == 1 ? banks.dp[BB2] : null;
                for (int row = 0; row < length; row++) {
                    if (MS2 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[2] = true;
                        continue;
                    }
                    if (AP2 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[2] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[2] = true;
                        continue;
                    }
                    if (BP2 == 1) {
                        if (bitsB != null && !bitsB[row]) {
                            gap[2] = true;
                            continue;
                        }
                    } else if (wordsB != null && !UserCallTemplates.valid(wordsB, row)) {
                        gap[2] = true;
                        continue;
                    }
                    out[row] = (double) H2.invokeExact(a[row], b[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            }
        }



        private static void generalDense2(Banks banks, int length) throws Throwable {
            try {
                generalDenseLoop2(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(2, ex);
            }
        }

        private static void generalDenseLoop2(Banks banks, int length) throws Throwable {
            switch (K2) {
                case 1 -> {
                    double[] out = banks.d[OB2];
                    double[] a = banks.d[AB2];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H2.invokeExact(a[row]);
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB2];
                    double[] a = banks.d[AB2];
                    double[] b = banks.d[BB2];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H2.invokeExact(a[row], b[row]);
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB2];
                    long[] a = banks.l[AB2];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H2.invokeExact(a[row]);
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB2];
                    long[] a = banks.l[AB2];
                    long[] b = banks.l[BB2];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H2.invokeExact(a[row], b[row]);
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB2];
                    int[] a = banks.i[AB2];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H2.invokeExact(a[row]);
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB2];
                    int[] a = banks.i[AB2];
                    int[] b = banks.i[BB2];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H2.invokeExact(a[row], b[row]);
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB2];
                    int[] a = banks.i[AB2];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB2];
                    long[] a = banks.l[AB2];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB2];
                    float[] a = banks.f[AB2];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB2];
                    long[] a = banks.m[AB2];
                    for (int row = 0; row < length; row++) {
                        out[row] = BigDecimal.valueOf(a[row], SC2).doubleValue();
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB2];
                    int[] a = banks.i[AB2];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB2];
                    double[] a = banks.d[AB2];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB2];
                    float[] a = banks.f[AB2];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB2];
                    long[] a = banks.m[AB2];
                    for (int row = 0; row < length; row++) {
                        out[row] = decToLong(a[row], SC2);
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB2];
                    long[] a = banks.l[AB2];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB2];
                    double[] a = banks.d[AB2];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB2];
                    float[] a = banks.f[AB2];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB2];
                    double[] a = banks.d[AB2];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H2.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB2];
                    long[] a = banks.l[AB2];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H2.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB2];
                    int[] a = banks.i[AB2];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H2.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void generalSparse2(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                generalSparseLoop2(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(2, ex);
            }
        }

        private static void generalSparseLoop2(Banks banks, int length, boolean[] gap) throws Throwable {
            boolean[] wrote = presentOf(OK2, OB2, banks);
            switch (K2) {
                case 1 -> {
                    double[] out = banks.d[OB2];
                    double[] a = banks.d[AB2];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS2, AK2, AB2, AP2, BK2, BB2, BP2, banks, row)) {
                            gap[2] = true;
                        } else {
                            out[row] = (double) H2.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB2];
                    double[] a = banks.d[AB2];
                    double[] b = banks.d[BB2];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS2, AK2, AB2, AP2, BK2, BB2, BP2, banks, row)) {
                            gap[2] = true;
                        } else {
                            out[row] = (double) H2.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB2];
                    long[] a = banks.l[AB2];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS2, AK2, AB2, AP2, BK2, BB2, BP2, banks, row)) {
                            gap[2] = true;
                        } else {
                            out[row] = (long) H2.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB2];
                    long[] a = banks.l[AB2];
                    long[] b = banks.l[BB2];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS2, AK2, AB2, AP2, BK2, BB2, BP2, banks, row)) {
                            gap[2] = true;
                        } else {
                            out[row] = (long) H2.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB2];
                    int[] a = banks.i[AB2];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS2, AK2, AB2, AP2, BK2, BB2, BP2, banks, row)) {
                            gap[2] = true;
                        } else {
                            out[row] = (int) H2.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB2];
                    int[] a = banks.i[AB2];
                    int[] b = banks.i[BB2];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS2, AK2, AB2, AP2, BK2, BB2, BP2, banks, row)) {
                            gap[2] = true;
                        } else {
                            out[row] = (int) H2.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB2];
                    int[] a = banks.i[AB2];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS2, AK2, AB2, AP2, BK2, BB2, BP2, banks, row)) {
                            gap[2] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB2];
                    long[] a = banks.l[AB2];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS2, AK2, AB2, AP2, BK2, BB2, BP2, banks, row)) {
                            gap[2] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB2];
                    float[] a = banks.f[AB2];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS2, AK2, AB2, AP2, BK2, BB2, BP2, banks, row)) {
                            gap[2] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB2];
                    long[] a = banks.m[AB2];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS2, AK2, AB2, AP2, BK2, BB2, BP2, banks, row)) {
                            gap[2] = true;
                        } else {
                            out[row] = BigDecimal.valueOf(a[row], SC2).doubleValue();
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB2];
                    int[] a = banks.i[AB2];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS2, AK2, AB2, AP2, BK2, BB2, BP2, banks, row)) {
                            gap[2] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB2];
                    double[] a = banks.d[AB2];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS2, AK2, AB2, AP2, BK2, BB2, BP2, banks, row)) {
                            gap[2] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB2];
                    float[] a = banks.f[AB2];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS2, AK2, AB2, AP2, BK2, BB2, BP2, banks, row)) {
                            gap[2] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB2];
                    long[] a = banks.m[AB2];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS2, AK2, AB2, AP2, BK2, BB2, BP2, banks, row)) {
                            gap[2] = true;
                        } else {
                            out[row] = decToLong(a[row], SC2);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB2];
                    long[] a = banks.l[AB2];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS2, AK2, AB2, AP2, BK2, BB2, BP2, banks, row)) {
                            gap[2] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB2];
                    double[] a = banks.d[AB2];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS2, AK2, AB2, AP2, BK2, BB2, BP2, banks, row)) {
                            gap[2] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB2];
                    float[] a = banks.f[AB2];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS2, AK2, AB2, AP2, BK2, BB2, BP2, banks, row)) {
                            gap[2] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB2];
                    double[] a = banks.d[AB2];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS2, AK2, AB2, AP2, BK2, BB2, BP2, banks, row)) {
                            gap[2] = true;
                        } else {
                            out[row] = (byte) (((boolean) H2.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB2];
                    long[] a = banks.l[AB2];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS2, AK2, AB2, AP2, BK2, BB2, BP2, banks, row)) {
                            gap[2] = true;
                        } else {
                            out[row] = (byte) (((boolean) H2.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB2];
                    int[] a = banks.i[AB2];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS2, AK2, AB2, AP2, BK2, BB2, BP2, banks, row)) {
                            gap[2] = true;
                        } else {
                            out[row] = (byte) (((boolean) H2.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void doubleDense3(Banks banks, int length) throws Throwable {
            try {
                doubleDenseLoop3(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(3, ex);
            }
        }

        private static void doubleDenseLoop3(Banks banks, int length) throws Throwable {
            double[] out = banks.d[OB3];
            double[] a = banks.d[AB3];
            if (K3 == 1) {
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H3.invokeExact(a[row]);
                }
            } else {
                double[] b = banks.d[BB3];
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H3.invokeExact(a[row], b[row]);
                }
            }
        }



        private static void doubleSparse3(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                doubleSparseLoop3(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(3, ex);
            }
        }

        private static void doubleSparseLoop3(Banks banks, int length, boolean[] gap) throws Throwable {
            double[] out = banks.d[OB3];
            double[] a = banks.d[AB3];
            boolean[] wrote = banks.dp[OB3];
            long[] maskWords = MS3 >= 0 ? banks.maskW[MS3] : null;
            byte[] maskValues = MS3 >= 0 ? banks.maskV[MS3] : null;
            long[] wordsA = AP3 == 1 ? null : banks.dv[AB3];
            boolean[] bitsA = AP3 == 1 ? banks.dp[AB3] : null;
            if (K3 == 1) {
                for (int row = 0; row < length; row++) {
                    if (MS3 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[3] = true;
                        continue;
                    }
                    if (AP3 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[3] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[3] = true;
                        continue;
                    }
                    out[row] = (double) H3.invokeExact(a[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            } else {
                double[] b = banks.d[BB3];
                long[] wordsB = BP3 == 1 ? null : banks.dv[BB3];
                boolean[] bitsB = BP3 == 1 ? banks.dp[BB3] : null;
                for (int row = 0; row < length; row++) {
                    if (MS3 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[3] = true;
                        continue;
                    }
                    if (AP3 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[3] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[3] = true;
                        continue;
                    }
                    if (BP3 == 1) {
                        if (bitsB != null && !bitsB[row]) {
                            gap[3] = true;
                            continue;
                        }
                    } else if (wordsB != null && !UserCallTemplates.valid(wordsB, row)) {
                        gap[3] = true;
                        continue;
                    }
                    out[row] = (double) H3.invokeExact(a[row], b[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            }
        }



        private static void generalDense3(Banks banks, int length) throws Throwable {
            try {
                generalDenseLoop3(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(3, ex);
            }
        }

        private static void generalDenseLoop3(Banks banks, int length) throws Throwable {
            switch (K3) {
                case 1 -> {
                    double[] out = banks.d[OB3];
                    double[] a = banks.d[AB3];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H3.invokeExact(a[row]);
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB3];
                    double[] a = banks.d[AB3];
                    double[] b = banks.d[BB3];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H3.invokeExact(a[row], b[row]);
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB3];
                    long[] a = banks.l[AB3];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H3.invokeExact(a[row]);
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB3];
                    long[] a = banks.l[AB3];
                    long[] b = banks.l[BB3];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H3.invokeExact(a[row], b[row]);
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB3];
                    int[] a = banks.i[AB3];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H3.invokeExact(a[row]);
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB3];
                    int[] a = banks.i[AB3];
                    int[] b = banks.i[BB3];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H3.invokeExact(a[row], b[row]);
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB3];
                    int[] a = banks.i[AB3];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB3];
                    long[] a = banks.l[AB3];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB3];
                    float[] a = banks.f[AB3];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB3];
                    long[] a = banks.m[AB3];
                    for (int row = 0; row < length; row++) {
                        out[row] = BigDecimal.valueOf(a[row], SC3).doubleValue();
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB3];
                    int[] a = banks.i[AB3];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB3];
                    double[] a = banks.d[AB3];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB3];
                    float[] a = banks.f[AB3];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB3];
                    long[] a = banks.m[AB3];
                    for (int row = 0; row < length; row++) {
                        out[row] = decToLong(a[row], SC3);
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB3];
                    long[] a = banks.l[AB3];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB3];
                    double[] a = banks.d[AB3];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB3];
                    float[] a = banks.f[AB3];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB3];
                    double[] a = banks.d[AB3];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H3.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB3];
                    long[] a = banks.l[AB3];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H3.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB3];
                    int[] a = banks.i[AB3];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H3.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void generalSparse3(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                generalSparseLoop3(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(3, ex);
            }
        }

        private static void generalSparseLoop3(Banks banks, int length, boolean[] gap) throws Throwable {
            boolean[] wrote = presentOf(OK3, OB3, banks);
            switch (K3) {
                case 1 -> {
                    double[] out = banks.d[OB3];
                    double[] a = banks.d[AB3];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS3, AK3, AB3, AP3, BK3, BB3, BP3, banks, row)) {
                            gap[3] = true;
                        } else {
                            out[row] = (double) H3.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB3];
                    double[] a = banks.d[AB3];
                    double[] b = banks.d[BB3];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS3, AK3, AB3, AP3, BK3, BB3, BP3, banks, row)) {
                            gap[3] = true;
                        } else {
                            out[row] = (double) H3.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB3];
                    long[] a = banks.l[AB3];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS3, AK3, AB3, AP3, BK3, BB3, BP3, banks, row)) {
                            gap[3] = true;
                        } else {
                            out[row] = (long) H3.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB3];
                    long[] a = banks.l[AB3];
                    long[] b = banks.l[BB3];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS3, AK3, AB3, AP3, BK3, BB3, BP3, banks, row)) {
                            gap[3] = true;
                        } else {
                            out[row] = (long) H3.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB3];
                    int[] a = banks.i[AB3];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS3, AK3, AB3, AP3, BK3, BB3, BP3, banks, row)) {
                            gap[3] = true;
                        } else {
                            out[row] = (int) H3.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB3];
                    int[] a = banks.i[AB3];
                    int[] b = banks.i[BB3];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS3, AK3, AB3, AP3, BK3, BB3, BP3, banks, row)) {
                            gap[3] = true;
                        } else {
                            out[row] = (int) H3.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB3];
                    int[] a = banks.i[AB3];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS3, AK3, AB3, AP3, BK3, BB3, BP3, banks, row)) {
                            gap[3] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB3];
                    long[] a = banks.l[AB3];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS3, AK3, AB3, AP3, BK3, BB3, BP3, banks, row)) {
                            gap[3] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB3];
                    float[] a = banks.f[AB3];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS3, AK3, AB3, AP3, BK3, BB3, BP3, banks, row)) {
                            gap[3] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB3];
                    long[] a = banks.m[AB3];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS3, AK3, AB3, AP3, BK3, BB3, BP3, banks, row)) {
                            gap[3] = true;
                        } else {
                            out[row] = BigDecimal.valueOf(a[row], SC3).doubleValue();
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB3];
                    int[] a = banks.i[AB3];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS3, AK3, AB3, AP3, BK3, BB3, BP3, banks, row)) {
                            gap[3] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB3];
                    double[] a = banks.d[AB3];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS3, AK3, AB3, AP3, BK3, BB3, BP3, banks, row)) {
                            gap[3] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB3];
                    float[] a = banks.f[AB3];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS3, AK3, AB3, AP3, BK3, BB3, BP3, banks, row)) {
                            gap[3] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB3];
                    long[] a = banks.m[AB3];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS3, AK3, AB3, AP3, BK3, BB3, BP3, banks, row)) {
                            gap[3] = true;
                        } else {
                            out[row] = decToLong(a[row], SC3);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB3];
                    long[] a = banks.l[AB3];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS3, AK3, AB3, AP3, BK3, BB3, BP3, banks, row)) {
                            gap[3] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB3];
                    double[] a = banks.d[AB3];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS3, AK3, AB3, AP3, BK3, BB3, BP3, banks, row)) {
                            gap[3] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB3];
                    float[] a = banks.f[AB3];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS3, AK3, AB3, AP3, BK3, BB3, BP3, banks, row)) {
                            gap[3] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB3];
                    double[] a = banks.d[AB3];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS3, AK3, AB3, AP3, BK3, BB3, BP3, banks, row)) {
                            gap[3] = true;
                        } else {
                            out[row] = (byte) (((boolean) H3.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB3];
                    long[] a = banks.l[AB3];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS3, AK3, AB3, AP3, BK3, BB3, BP3, banks, row)) {
                            gap[3] = true;
                        } else {
                            out[row] = (byte) (((boolean) H3.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB3];
                    int[] a = banks.i[AB3];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS3, AK3, AB3, AP3, BK3, BB3, BP3, banks, row)) {
                            gap[3] = true;
                        } else {
                            out[row] = (byte) (((boolean) H3.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void doubleDense4(Banks banks, int length) throws Throwable {
            try {
                doubleDenseLoop4(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(4, ex);
            }
        }

        private static void doubleDenseLoop4(Banks banks, int length) throws Throwable {
            double[] out = banks.d[OB4];
            double[] a = banks.d[AB4];
            if (K4 == 1) {
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H4.invokeExact(a[row]);
                }
            } else {
                double[] b = banks.d[BB4];
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H4.invokeExact(a[row], b[row]);
                }
            }
        }



        private static void doubleSparse4(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                doubleSparseLoop4(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(4, ex);
            }
        }

        private static void doubleSparseLoop4(Banks banks, int length, boolean[] gap) throws Throwable {
            double[] out = banks.d[OB4];
            double[] a = banks.d[AB4];
            boolean[] wrote = banks.dp[OB4];
            long[] maskWords = MS4 >= 0 ? banks.maskW[MS4] : null;
            byte[] maskValues = MS4 >= 0 ? banks.maskV[MS4] : null;
            long[] wordsA = AP4 == 1 ? null : banks.dv[AB4];
            boolean[] bitsA = AP4 == 1 ? banks.dp[AB4] : null;
            if (K4 == 1) {
                for (int row = 0; row < length; row++) {
                    if (MS4 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[4] = true;
                        continue;
                    }
                    if (AP4 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[4] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[4] = true;
                        continue;
                    }
                    out[row] = (double) H4.invokeExact(a[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            } else {
                double[] b = banks.d[BB4];
                long[] wordsB = BP4 == 1 ? null : banks.dv[BB4];
                boolean[] bitsB = BP4 == 1 ? banks.dp[BB4] : null;
                for (int row = 0; row < length; row++) {
                    if (MS4 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[4] = true;
                        continue;
                    }
                    if (AP4 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[4] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[4] = true;
                        continue;
                    }
                    if (BP4 == 1) {
                        if (bitsB != null && !bitsB[row]) {
                            gap[4] = true;
                            continue;
                        }
                    } else if (wordsB != null && !UserCallTemplates.valid(wordsB, row)) {
                        gap[4] = true;
                        continue;
                    }
                    out[row] = (double) H4.invokeExact(a[row], b[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            }
        }



        private static void generalDense4(Banks banks, int length) throws Throwable {
            try {
                generalDenseLoop4(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(4, ex);
            }
        }

        private static void generalDenseLoop4(Banks banks, int length) throws Throwable {
            switch (K4) {
                case 1 -> {
                    double[] out = banks.d[OB4];
                    double[] a = banks.d[AB4];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H4.invokeExact(a[row]);
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB4];
                    double[] a = banks.d[AB4];
                    double[] b = banks.d[BB4];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H4.invokeExact(a[row], b[row]);
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB4];
                    long[] a = banks.l[AB4];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H4.invokeExact(a[row]);
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB4];
                    long[] a = banks.l[AB4];
                    long[] b = banks.l[BB4];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H4.invokeExact(a[row], b[row]);
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB4];
                    int[] a = banks.i[AB4];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H4.invokeExact(a[row]);
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB4];
                    int[] a = banks.i[AB4];
                    int[] b = banks.i[BB4];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H4.invokeExact(a[row], b[row]);
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB4];
                    int[] a = banks.i[AB4];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB4];
                    long[] a = banks.l[AB4];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB4];
                    float[] a = banks.f[AB4];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB4];
                    long[] a = banks.m[AB4];
                    for (int row = 0; row < length; row++) {
                        out[row] = BigDecimal.valueOf(a[row], SC4).doubleValue();
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB4];
                    int[] a = banks.i[AB4];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB4];
                    double[] a = banks.d[AB4];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB4];
                    float[] a = banks.f[AB4];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB4];
                    long[] a = banks.m[AB4];
                    for (int row = 0; row < length; row++) {
                        out[row] = decToLong(a[row], SC4);
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB4];
                    long[] a = banks.l[AB4];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB4];
                    double[] a = banks.d[AB4];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB4];
                    float[] a = banks.f[AB4];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB4];
                    double[] a = banks.d[AB4];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H4.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB4];
                    long[] a = banks.l[AB4];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H4.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB4];
                    int[] a = banks.i[AB4];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H4.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void generalSparse4(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                generalSparseLoop4(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(4, ex);
            }
        }

        private static void generalSparseLoop4(Banks banks, int length, boolean[] gap) throws Throwable {
            boolean[] wrote = presentOf(OK4, OB4, banks);
            switch (K4) {
                case 1 -> {
                    double[] out = banks.d[OB4];
                    double[] a = banks.d[AB4];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS4, AK4, AB4, AP4, BK4, BB4, BP4, banks, row)) {
                            gap[4] = true;
                        } else {
                            out[row] = (double) H4.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB4];
                    double[] a = banks.d[AB4];
                    double[] b = banks.d[BB4];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS4, AK4, AB4, AP4, BK4, BB4, BP4, banks, row)) {
                            gap[4] = true;
                        } else {
                            out[row] = (double) H4.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB4];
                    long[] a = banks.l[AB4];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS4, AK4, AB4, AP4, BK4, BB4, BP4, banks, row)) {
                            gap[4] = true;
                        } else {
                            out[row] = (long) H4.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB4];
                    long[] a = banks.l[AB4];
                    long[] b = banks.l[BB4];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS4, AK4, AB4, AP4, BK4, BB4, BP4, banks, row)) {
                            gap[4] = true;
                        } else {
                            out[row] = (long) H4.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB4];
                    int[] a = banks.i[AB4];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS4, AK4, AB4, AP4, BK4, BB4, BP4, banks, row)) {
                            gap[4] = true;
                        } else {
                            out[row] = (int) H4.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB4];
                    int[] a = banks.i[AB4];
                    int[] b = banks.i[BB4];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS4, AK4, AB4, AP4, BK4, BB4, BP4, banks, row)) {
                            gap[4] = true;
                        } else {
                            out[row] = (int) H4.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB4];
                    int[] a = banks.i[AB4];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS4, AK4, AB4, AP4, BK4, BB4, BP4, banks, row)) {
                            gap[4] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB4];
                    long[] a = banks.l[AB4];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS4, AK4, AB4, AP4, BK4, BB4, BP4, banks, row)) {
                            gap[4] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB4];
                    float[] a = banks.f[AB4];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS4, AK4, AB4, AP4, BK4, BB4, BP4, banks, row)) {
                            gap[4] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB4];
                    long[] a = banks.m[AB4];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS4, AK4, AB4, AP4, BK4, BB4, BP4, banks, row)) {
                            gap[4] = true;
                        } else {
                            out[row] = BigDecimal.valueOf(a[row], SC4).doubleValue();
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB4];
                    int[] a = banks.i[AB4];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS4, AK4, AB4, AP4, BK4, BB4, BP4, banks, row)) {
                            gap[4] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB4];
                    double[] a = banks.d[AB4];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS4, AK4, AB4, AP4, BK4, BB4, BP4, banks, row)) {
                            gap[4] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB4];
                    float[] a = banks.f[AB4];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS4, AK4, AB4, AP4, BK4, BB4, BP4, banks, row)) {
                            gap[4] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB4];
                    long[] a = banks.m[AB4];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS4, AK4, AB4, AP4, BK4, BB4, BP4, banks, row)) {
                            gap[4] = true;
                        } else {
                            out[row] = decToLong(a[row], SC4);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB4];
                    long[] a = banks.l[AB4];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS4, AK4, AB4, AP4, BK4, BB4, BP4, banks, row)) {
                            gap[4] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB4];
                    double[] a = banks.d[AB4];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS4, AK4, AB4, AP4, BK4, BB4, BP4, banks, row)) {
                            gap[4] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB4];
                    float[] a = banks.f[AB4];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS4, AK4, AB4, AP4, BK4, BB4, BP4, banks, row)) {
                            gap[4] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB4];
                    double[] a = banks.d[AB4];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS4, AK4, AB4, AP4, BK4, BB4, BP4, banks, row)) {
                            gap[4] = true;
                        } else {
                            out[row] = (byte) (((boolean) H4.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB4];
                    long[] a = banks.l[AB4];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS4, AK4, AB4, AP4, BK4, BB4, BP4, banks, row)) {
                            gap[4] = true;
                        } else {
                            out[row] = (byte) (((boolean) H4.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB4];
                    int[] a = banks.i[AB4];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS4, AK4, AB4, AP4, BK4, BB4, BP4, banks, row)) {
                            gap[4] = true;
                        } else {
                            out[row] = (byte) (((boolean) H4.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void doubleDense5(Banks banks, int length) throws Throwable {
            try {
                doubleDenseLoop5(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(5, ex);
            }
        }

        private static void doubleDenseLoop5(Banks banks, int length) throws Throwable {
            double[] out = banks.d[OB5];
            double[] a = banks.d[AB5];
            if (K5 == 1) {
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H5.invokeExact(a[row]);
                }
            } else {
                double[] b = banks.d[BB5];
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H5.invokeExact(a[row], b[row]);
                }
            }
        }



        private static void doubleSparse5(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                doubleSparseLoop5(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(5, ex);
            }
        }

        private static void doubleSparseLoop5(Banks banks, int length, boolean[] gap) throws Throwable {
            double[] out = banks.d[OB5];
            double[] a = banks.d[AB5];
            boolean[] wrote = banks.dp[OB5];
            long[] maskWords = MS5 >= 0 ? banks.maskW[MS5] : null;
            byte[] maskValues = MS5 >= 0 ? banks.maskV[MS5] : null;
            long[] wordsA = AP5 == 1 ? null : banks.dv[AB5];
            boolean[] bitsA = AP5 == 1 ? banks.dp[AB5] : null;
            if (K5 == 1) {
                for (int row = 0; row < length; row++) {
                    if (MS5 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[5] = true;
                        continue;
                    }
                    if (AP5 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[5] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[5] = true;
                        continue;
                    }
                    out[row] = (double) H5.invokeExact(a[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            } else {
                double[] b = banks.d[BB5];
                long[] wordsB = BP5 == 1 ? null : banks.dv[BB5];
                boolean[] bitsB = BP5 == 1 ? banks.dp[BB5] : null;
                for (int row = 0; row < length; row++) {
                    if (MS5 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[5] = true;
                        continue;
                    }
                    if (AP5 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[5] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[5] = true;
                        continue;
                    }
                    if (BP5 == 1) {
                        if (bitsB != null && !bitsB[row]) {
                            gap[5] = true;
                            continue;
                        }
                    } else if (wordsB != null && !UserCallTemplates.valid(wordsB, row)) {
                        gap[5] = true;
                        continue;
                    }
                    out[row] = (double) H5.invokeExact(a[row], b[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            }
        }



        private static void generalDense5(Banks banks, int length) throws Throwable {
            try {
                generalDenseLoop5(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(5, ex);
            }
        }

        private static void generalDenseLoop5(Banks banks, int length) throws Throwable {
            switch (K5) {
                case 1 -> {
                    double[] out = banks.d[OB5];
                    double[] a = banks.d[AB5];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H5.invokeExact(a[row]);
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB5];
                    double[] a = banks.d[AB5];
                    double[] b = banks.d[BB5];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H5.invokeExact(a[row], b[row]);
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB5];
                    long[] a = banks.l[AB5];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H5.invokeExact(a[row]);
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB5];
                    long[] a = banks.l[AB5];
                    long[] b = banks.l[BB5];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H5.invokeExact(a[row], b[row]);
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB5];
                    int[] a = banks.i[AB5];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H5.invokeExact(a[row]);
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB5];
                    int[] a = banks.i[AB5];
                    int[] b = banks.i[BB5];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H5.invokeExact(a[row], b[row]);
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB5];
                    int[] a = banks.i[AB5];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB5];
                    long[] a = banks.l[AB5];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB5];
                    float[] a = banks.f[AB5];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB5];
                    long[] a = banks.m[AB5];
                    for (int row = 0; row < length; row++) {
                        out[row] = BigDecimal.valueOf(a[row], SC5).doubleValue();
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB5];
                    int[] a = banks.i[AB5];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB5];
                    double[] a = banks.d[AB5];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB5];
                    float[] a = banks.f[AB5];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB5];
                    long[] a = banks.m[AB5];
                    for (int row = 0; row < length; row++) {
                        out[row] = decToLong(a[row], SC5);
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB5];
                    long[] a = banks.l[AB5];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB5];
                    double[] a = banks.d[AB5];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB5];
                    float[] a = banks.f[AB5];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB5];
                    double[] a = banks.d[AB5];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H5.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB5];
                    long[] a = banks.l[AB5];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H5.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB5];
                    int[] a = banks.i[AB5];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H5.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void generalSparse5(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                generalSparseLoop5(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(5, ex);
            }
        }

        private static void generalSparseLoop5(Banks banks, int length, boolean[] gap) throws Throwable {
            boolean[] wrote = presentOf(OK5, OB5, banks);
            switch (K5) {
                case 1 -> {
                    double[] out = banks.d[OB5];
                    double[] a = banks.d[AB5];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS5, AK5, AB5, AP5, BK5, BB5, BP5, banks, row)) {
                            gap[5] = true;
                        } else {
                            out[row] = (double) H5.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB5];
                    double[] a = banks.d[AB5];
                    double[] b = banks.d[BB5];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS5, AK5, AB5, AP5, BK5, BB5, BP5, banks, row)) {
                            gap[5] = true;
                        } else {
                            out[row] = (double) H5.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB5];
                    long[] a = banks.l[AB5];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS5, AK5, AB5, AP5, BK5, BB5, BP5, banks, row)) {
                            gap[5] = true;
                        } else {
                            out[row] = (long) H5.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB5];
                    long[] a = banks.l[AB5];
                    long[] b = banks.l[BB5];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS5, AK5, AB5, AP5, BK5, BB5, BP5, banks, row)) {
                            gap[5] = true;
                        } else {
                            out[row] = (long) H5.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB5];
                    int[] a = banks.i[AB5];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS5, AK5, AB5, AP5, BK5, BB5, BP5, banks, row)) {
                            gap[5] = true;
                        } else {
                            out[row] = (int) H5.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB5];
                    int[] a = banks.i[AB5];
                    int[] b = banks.i[BB5];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS5, AK5, AB5, AP5, BK5, BB5, BP5, banks, row)) {
                            gap[5] = true;
                        } else {
                            out[row] = (int) H5.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB5];
                    int[] a = banks.i[AB5];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS5, AK5, AB5, AP5, BK5, BB5, BP5, banks, row)) {
                            gap[5] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB5];
                    long[] a = banks.l[AB5];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS5, AK5, AB5, AP5, BK5, BB5, BP5, banks, row)) {
                            gap[5] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB5];
                    float[] a = banks.f[AB5];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS5, AK5, AB5, AP5, BK5, BB5, BP5, banks, row)) {
                            gap[5] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB5];
                    long[] a = banks.m[AB5];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS5, AK5, AB5, AP5, BK5, BB5, BP5, banks, row)) {
                            gap[5] = true;
                        } else {
                            out[row] = BigDecimal.valueOf(a[row], SC5).doubleValue();
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB5];
                    int[] a = banks.i[AB5];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS5, AK5, AB5, AP5, BK5, BB5, BP5, banks, row)) {
                            gap[5] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB5];
                    double[] a = banks.d[AB5];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS5, AK5, AB5, AP5, BK5, BB5, BP5, banks, row)) {
                            gap[5] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB5];
                    float[] a = banks.f[AB5];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS5, AK5, AB5, AP5, BK5, BB5, BP5, banks, row)) {
                            gap[5] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB5];
                    long[] a = banks.m[AB5];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS5, AK5, AB5, AP5, BK5, BB5, BP5, banks, row)) {
                            gap[5] = true;
                        } else {
                            out[row] = decToLong(a[row], SC5);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB5];
                    long[] a = banks.l[AB5];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS5, AK5, AB5, AP5, BK5, BB5, BP5, banks, row)) {
                            gap[5] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB5];
                    double[] a = banks.d[AB5];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS5, AK5, AB5, AP5, BK5, BB5, BP5, banks, row)) {
                            gap[5] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB5];
                    float[] a = banks.f[AB5];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS5, AK5, AB5, AP5, BK5, BB5, BP5, banks, row)) {
                            gap[5] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB5];
                    double[] a = banks.d[AB5];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS5, AK5, AB5, AP5, BK5, BB5, BP5, banks, row)) {
                            gap[5] = true;
                        } else {
                            out[row] = (byte) (((boolean) H5.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB5];
                    long[] a = banks.l[AB5];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS5, AK5, AB5, AP5, BK5, BB5, BP5, banks, row)) {
                            gap[5] = true;
                        } else {
                            out[row] = (byte) (((boolean) H5.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB5];
                    int[] a = banks.i[AB5];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS5, AK5, AB5, AP5, BK5, BB5, BP5, banks, row)) {
                            gap[5] = true;
                        } else {
                            out[row] = (byte) (((boolean) H5.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void doubleDense6(Banks banks, int length) throws Throwable {
            try {
                doubleDenseLoop6(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(6, ex);
            }
        }

        private static void doubleDenseLoop6(Banks banks, int length) throws Throwable {
            double[] out = banks.d[OB6];
            double[] a = banks.d[AB6];
            if (K6 == 1) {
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H6.invokeExact(a[row]);
                }
            } else {
                double[] b = banks.d[BB6];
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H6.invokeExact(a[row], b[row]);
                }
            }
        }



        private static void doubleSparse6(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                doubleSparseLoop6(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(6, ex);
            }
        }

        private static void doubleSparseLoop6(Banks banks, int length, boolean[] gap) throws Throwable {
            double[] out = banks.d[OB6];
            double[] a = banks.d[AB6];
            boolean[] wrote = banks.dp[OB6];
            long[] maskWords = MS6 >= 0 ? banks.maskW[MS6] : null;
            byte[] maskValues = MS6 >= 0 ? banks.maskV[MS6] : null;
            long[] wordsA = AP6 == 1 ? null : banks.dv[AB6];
            boolean[] bitsA = AP6 == 1 ? banks.dp[AB6] : null;
            if (K6 == 1) {
                for (int row = 0; row < length; row++) {
                    if (MS6 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[6] = true;
                        continue;
                    }
                    if (AP6 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[6] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[6] = true;
                        continue;
                    }
                    out[row] = (double) H6.invokeExact(a[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            } else {
                double[] b = banks.d[BB6];
                long[] wordsB = BP6 == 1 ? null : banks.dv[BB6];
                boolean[] bitsB = BP6 == 1 ? banks.dp[BB6] : null;
                for (int row = 0; row < length; row++) {
                    if (MS6 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[6] = true;
                        continue;
                    }
                    if (AP6 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[6] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[6] = true;
                        continue;
                    }
                    if (BP6 == 1) {
                        if (bitsB != null && !bitsB[row]) {
                            gap[6] = true;
                            continue;
                        }
                    } else if (wordsB != null && !UserCallTemplates.valid(wordsB, row)) {
                        gap[6] = true;
                        continue;
                    }
                    out[row] = (double) H6.invokeExact(a[row], b[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            }
        }



        private static void generalDense6(Banks banks, int length) throws Throwable {
            try {
                generalDenseLoop6(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(6, ex);
            }
        }

        private static void generalDenseLoop6(Banks banks, int length) throws Throwable {
            switch (K6) {
                case 1 -> {
                    double[] out = banks.d[OB6];
                    double[] a = banks.d[AB6];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H6.invokeExact(a[row]);
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB6];
                    double[] a = banks.d[AB6];
                    double[] b = banks.d[BB6];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H6.invokeExact(a[row], b[row]);
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB6];
                    long[] a = banks.l[AB6];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H6.invokeExact(a[row]);
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB6];
                    long[] a = banks.l[AB6];
                    long[] b = banks.l[BB6];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H6.invokeExact(a[row], b[row]);
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB6];
                    int[] a = banks.i[AB6];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H6.invokeExact(a[row]);
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB6];
                    int[] a = banks.i[AB6];
                    int[] b = banks.i[BB6];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H6.invokeExact(a[row], b[row]);
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB6];
                    int[] a = banks.i[AB6];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB6];
                    long[] a = banks.l[AB6];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB6];
                    float[] a = banks.f[AB6];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB6];
                    long[] a = banks.m[AB6];
                    for (int row = 0; row < length; row++) {
                        out[row] = BigDecimal.valueOf(a[row], SC6).doubleValue();
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB6];
                    int[] a = banks.i[AB6];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB6];
                    double[] a = banks.d[AB6];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB6];
                    float[] a = banks.f[AB6];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB6];
                    long[] a = banks.m[AB6];
                    for (int row = 0; row < length; row++) {
                        out[row] = decToLong(a[row], SC6);
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB6];
                    long[] a = banks.l[AB6];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB6];
                    double[] a = banks.d[AB6];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB6];
                    float[] a = banks.f[AB6];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB6];
                    double[] a = banks.d[AB6];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H6.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB6];
                    long[] a = banks.l[AB6];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H6.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB6];
                    int[] a = banks.i[AB6];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H6.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void generalSparse6(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                generalSparseLoop6(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(6, ex);
            }
        }

        private static void generalSparseLoop6(Banks banks, int length, boolean[] gap) throws Throwable {
            boolean[] wrote = presentOf(OK6, OB6, banks);
            switch (K6) {
                case 1 -> {
                    double[] out = banks.d[OB6];
                    double[] a = banks.d[AB6];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS6, AK6, AB6, AP6, BK6, BB6, BP6, banks, row)) {
                            gap[6] = true;
                        } else {
                            out[row] = (double) H6.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB6];
                    double[] a = banks.d[AB6];
                    double[] b = banks.d[BB6];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS6, AK6, AB6, AP6, BK6, BB6, BP6, banks, row)) {
                            gap[6] = true;
                        } else {
                            out[row] = (double) H6.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB6];
                    long[] a = banks.l[AB6];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS6, AK6, AB6, AP6, BK6, BB6, BP6, banks, row)) {
                            gap[6] = true;
                        } else {
                            out[row] = (long) H6.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB6];
                    long[] a = banks.l[AB6];
                    long[] b = banks.l[BB6];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS6, AK6, AB6, AP6, BK6, BB6, BP6, banks, row)) {
                            gap[6] = true;
                        } else {
                            out[row] = (long) H6.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB6];
                    int[] a = banks.i[AB6];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS6, AK6, AB6, AP6, BK6, BB6, BP6, banks, row)) {
                            gap[6] = true;
                        } else {
                            out[row] = (int) H6.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB6];
                    int[] a = banks.i[AB6];
                    int[] b = banks.i[BB6];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS6, AK6, AB6, AP6, BK6, BB6, BP6, banks, row)) {
                            gap[6] = true;
                        } else {
                            out[row] = (int) H6.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB6];
                    int[] a = banks.i[AB6];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS6, AK6, AB6, AP6, BK6, BB6, BP6, banks, row)) {
                            gap[6] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB6];
                    long[] a = banks.l[AB6];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS6, AK6, AB6, AP6, BK6, BB6, BP6, banks, row)) {
                            gap[6] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB6];
                    float[] a = banks.f[AB6];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS6, AK6, AB6, AP6, BK6, BB6, BP6, banks, row)) {
                            gap[6] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB6];
                    long[] a = banks.m[AB6];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS6, AK6, AB6, AP6, BK6, BB6, BP6, banks, row)) {
                            gap[6] = true;
                        } else {
                            out[row] = BigDecimal.valueOf(a[row], SC6).doubleValue();
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB6];
                    int[] a = banks.i[AB6];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS6, AK6, AB6, AP6, BK6, BB6, BP6, banks, row)) {
                            gap[6] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB6];
                    double[] a = banks.d[AB6];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS6, AK6, AB6, AP6, BK6, BB6, BP6, banks, row)) {
                            gap[6] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB6];
                    float[] a = banks.f[AB6];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS6, AK6, AB6, AP6, BK6, BB6, BP6, banks, row)) {
                            gap[6] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB6];
                    long[] a = banks.m[AB6];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS6, AK6, AB6, AP6, BK6, BB6, BP6, banks, row)) {
                            gap[6] = true;
                        } else {
                            out[row] = decToLong(a[row], SC6);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB6];
                    long[] a = banks.l[AB6];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS6, AK6, AB6, AP6, BK6, BB6, BP6, banks, row)) {
                            gap[6] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB6];
                    double[] a = banks.d[AB6];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS6, AK6, AB6, AP6, BK6, BB6, BP6, banks, row)) {
                            gap[6] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB6];
                    float[] a = banks.f[AB6];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS6, AK6, AB6, AP6, BK6, BB6, BP6, banks, row)) {
                            gap[6] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB6];
                    double[] a = banks.d[AB6];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS6, AK6, AB6, AP6, BK6, BB6, BP6, banks, row)) {
                            gap[6] = true;
                        } else {
                            out[row] = (byte) (((boolean) H6.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB6];
                    long[] a = banks.l[AB6];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS6, AK6, AB6, AP6, BK6, BB6, BP6, banks, row)) {
                            gap[6] = true;
                        } else {
                            out[row] = (byte) (((boolean) H6.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB6];
                    int[] a = banks.i[AB6];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS6, AK6, AB6, AP6, BK6, BB6, BP6, banks, row)) {
                            gap[6] = true;
                        } else {
                            out[row] = (byte) (((boolean) H6.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void doubleDense7(Banks banks, int length) throws Throwable {
            try {
                doubleDenseLoop7(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(7, ex);
            }
        }

        private static void doubleDenseLoop7(Banks banks, int length) throws Throwable {
            double[] out = banks.d[OB7];
            double[] a = banks.d[AB7];
            if (K7 == 1) {
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H7.invokeExact(a[row]);
                }
            } else {
                double[] b = banks.d[BB7];
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H7.invokeExact(a[row], b[row]);
                }
            }
        }



        private static void doubleSparse7(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                doubleSparseLoop7(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(7, ex);
            }
        }

        private static void doubleSparseLoop7(Banks banks, int length, boolean[] gap) throws Throwable {
            double[] out = banks.d[OB7];
            double[] a = banks.d[AB7];
            boolean[] wrote = banks.dp[OB7];
            long[] maskWords = MS7 >= 0 ? banks.maskW[MS7] : null;
            byte[] maskValues = MS7 >= 0 ? banks.maskV[MS7] : null;
            long[] wordsA = AP7 == 1 ? null : banks.dv[AB7];
            boolean[] bitsA = AP7 == 1 ? banks.dp[AB7] : null;
            if (K7 == 1) {
                for (int row = 0; row < length; row++) {
                    if (MS7 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[7] = true;
                        continue;
                    }
                    if (AP7 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[7] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[7] = true;
                        continue;
                    }
                    out[row] = (double) H7.invokeExact(a[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            } else {
                double[] b = banks.d[BB7];
                long[] wordsB = BP7 == 1 ? null : banks.dv[BB7];
                boolean[] bitsB = BP7 == 1 ? banks.dp[BB7] : null;
                for (int row = 0; row < length; row++) {
                    if (MS7 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[7] = true;
                        continue;
                    }
                    if (AP7 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[7] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[7] = true;
                        continue;
                    }
                    if (BP7 == 1) {
                        if (bitsB != null && !bitsB[row]) {
                            gap[7] = true;
                            continue;
                        }
                    } else if (wordsB != null && !UserCallTemplates.valid(wordsB, row)) {
                        gap[7] = true;
                        continue;
                    }
                    out[row] = (double) H7.invokeExact(a[row], b[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            }
        }



        private static void generalDense7(Banks banks, int length) throws Throwable {
            try {
                generalDenseLoop7(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(7, ex);
            }
        }

        private static void generalDenseLoop7(Banks banks, int length) throws Throwable {
            switch (K7) {
                case 1 -> {
                    double[] out = banks.d[OB7];
                    double[] a = banks.d[AB7];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H7.invokeExact(a[row]);
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB7];
                    double[] a = banks.d[AB7];
                    double[] b = banks.d[BB7];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H7.invokeExact(a[row], b[row]);
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB7];
                    long[] a = banks.l[AB7];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H7.invokeExact(a[row]);
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB7];
                    long[] a = banks.l[AB7];
                    long[] b = banks.l[BB7];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H7.invokeExact(a[row], b[row]);
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB7];
                    int[] a = banks.i[AB7];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H7.invokeExact(a[row]);
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB7];
                    int[] a = banks.i[AB7];
                    int[] b = banks.i[BB7];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H7.invokeExact(a[row], b[row]);
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB7];
                    int[] a = banks.i[AB7];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB7];
                    long[] a = banks.l[AB7];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB7];
                    float[] a = banks.f[AB7];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB7];
                    long[] a = banks.m[AB7];
                    for (int row = 0; row < length; row++) {
                        out[row] = BigDecimal.valueOf(a[row], SC7).doubleValue();
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB7];
                    int[] a = banks.i[AB7];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB7];
                    double[] a = banks.d[AB7];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB7];
                    float[] a = banks.f[AB7];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB7];
                    long[] a = banks.m[AB7];
                    for (int row = 0; row < length; row++) {
                        out[row] = decToLong(a[row], SC7);
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB7];
                    long[] a = banks.l[AB7];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB7];
                    double[] a = banks.d[AB7];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB7];
                    float[] a = banks.f[AB7];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB7];
                    double[] a = banks.d[AB7];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H7.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB7];
                    long[] a = banks.l[AB7];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H7.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB7];
                    int[] a = banks.i[AB7];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H7.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void generalSparse7(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                generalSparseLoop7(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(7, ex);
            }
        }

        private static void generalSparseLoop7(Banks banks, int length, boolean[] gap) throws Throwable {
            boolean[] wrote = presentOf(OK7, OB7, banks);
            switch (K7) {
                case 1 -> {
                    double[] out = banks.d[OB7];
                    double[] a = banks.d[AB7];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS7, AK7, AB7, AP7, BK7, BB7, BP7, banks, row)) {
                            gap[7] = true;
                        } else {
                            out[row] = (double) H7.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB7];
                    double[] a = banks.d[AB7];
                    double[] b = banks.d[BB7];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS7, AK7, AB7, AP7, BK7, BB7, BP7, banks, row)) {
                            gap[7] = true;
                        } else {
                            out[row] = (double) H7.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB7];
                    long[] a = banks.l[AB7];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS7, AK7, AB7, AP7, BK7, BB7, BP7, banks, row)) {
                            gap[7] = true;
                        } else {
                            out[row] = (long) H7.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB7];
                    long[] a = banks.l[AB7];
                    long[] b = banks.l[BB7];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS7, AK7, AB7, AP7, BK7, BB7, BP7, banks, row)) {
                            gap[7] = true;
                        } else {
                            out[row] = (long) H7.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB7];
                    int[] a = banks.i[AB7];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS7, AK7, AB7, AP7, BK7, BB7, BP7, banks, row)) {
                            gap[7] = true;
                        } else {
                            out[row] = (int) H7.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB7];
                    int[] a = banks.i[AB7];
                    int[] b = banks.i[BB7];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS7, AK7, AB7, AP7, BK7, BB7, BP7, banks, row)) {
                            gap[7] = true;
                        } else {
                            out[row] = (int) H7.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB7];
                    int[] a = banks.i[AB7];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS7, AK7, AB7, AP7, BK7, BB7, BP7, banks, row)) {
                            gap[7] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB7];
                    long[] a = banks.l[AB7];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS7, AK7, AB7, AP7, BK7, BB7, BP7, banks, row)) {
                            gap[7] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB7];
                    float[] a = banks.f[AB7];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS7, AK7, AB7, AP7, BK7, BB7, BP7, banks, row)) {
                            gap[7] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB7];
                    long[] a = banks.m[AB7];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS7, AK7, AB7, AP7, BK7, BB7, BP7, banks, row)) {
                            gap[7] = true;
                        } else {
                            out[row] = BigDecimal.valueOf(a[row], SC7).doubleValue();
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB7];
                    int[] a = banks.i[AB7];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS7, AK7, AB7, AP7, BK7, BB7, BP7, banks, row)) {
                            gap[7] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB7];
                    double[] a = banks.d[AB7];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS7, AK7, AB7, AP7, BK7, BB7, BP7, banks, row)) {
                            gap[7] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB7];
                    float[] a = banks.f[AB7];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS7, AK7, AB7, AP7, BK7, BB7, BP7, banks, row)) {
                            gap[7] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB7];
                    long[] a = banks.m[AB7];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS7, AK7, AB7, AP7, BK7, BB7, BP7, banks, row)) {
                            gap[7] = true;
                        } else {
                            out[row] = decToLong(a[row], SC7);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB7];
                    long[] a = banks.l[AB7];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS7, AK7, AB7, AP7, BK7, BB7, BP7, banks, row)) {
                            gap[7] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB7];
                    double[] a = banks.d[AB7];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS7, AK7, AB7, AP7, BK7, BB7, BP7, banks, row)) {
                            gap[7] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB7];
                    float[] a = banks.f[AB7];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS7, AK7, AB7, AP7, BK7, BB7, BP7, banks, row)) {
                            gap[7] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB7];
                    double[] a = banks.d[AB7];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS7, AK7, AB7, AP7, BK7, BB7, BP7, banks, row)) {
                            gap[7] = true;
                        } else {
                            out[row] = (byte) (((boolean) H7.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB7];
                    long[] a = banks.l[AB7];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS7, AK7, AB7, AP7, BK7, BB7, BP7, banks, row)) {
                            gap[7] = true;
                        } else {
                            out[row] = (byte) (((boolean) H7.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB7];
                    int[] a = banks.i[AB7];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS7, AK7, AB7, AP7, BK7, BB7, BP7, banks, row)) {
                            gap[7] = true;
                        } else {
                            out[row] = (byte) (((boolean) H7.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void doubleDense8(Banks banks, int length) throws Throwable {
            try {
                doubleDenseLoop8(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(8, ex);
            }
        }

        private static void doubleDenseLoop8(Banks banks, int length) throws Throwable {
            double[] out = banks.d[OB8];
            double[] a = banks.d[AB8];
            if (K8 == 1) {
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H8.invokeExact(a[row]);
                }
            } else {
                double[] b = banks.d[BB8];
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H8.invokeExact(a[row], b[row]);
                }
            }
        }



        private static void doubleSparse8(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                doubleSparseLoop8(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(8, ex);
            }
        }

        private static void doubleSparseLoop8(Banks banks, int length, boolean[] gap) throws Throwable {
            double[] out = banks.d[OB8];
            double[] a = banks.d[AB8];
            boolean[] wrote = banks.dp[OB8];
            long[] maskWords = MS8 >= 0 ? banks.maskW[MS8] : null;
            byte[] maskValues = MS8 >= 0 ? banks.maskV[MS8] : null;
            long[] wordsA = AP8 == 1 ? null : banks.dv[AB8];
            boolean[] bitsA = AP8 == 1 ? banks.dp[AB8] : null;
            if (K8 == 1) {
                for (int row = 0; row < length; row++) {
                    if (MS8 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[8] = true;
                        continue;
                    }
                    if (AP8 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[8] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[8] = true;
                        continue;
                    }
                    out[row] = (double) H8.invokeExact(a[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            } else {
                double[] b = banks.d[BB8];
                long[] wordsB = BP8 == 1 ? null : banks.dv[BB8];
                boolean[] bitsB = BP8 == 1 ? banks.dp[BB8] : null;
                for (int row = 0; row < length; row++) {
                    if (MS8 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[8] = true;
                        continue;
                    }
                    if (AP8 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[8] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[8] = true;
                        continue;
                    }
                    if (BP8 == 1) {
                        if (bitsB != null && !bitsB[row]) {
                            gap[8] = true;
                            continue;
                        }
                    } else if (wordsB != null && !UserCallTemplates.valid(wordsB, row)) {
                        gap[8] = true;
                        continue;
                    }
                    out[row] = (double) H8.invokeExact(a[row], b[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            }
        }



        private static void generalDense8(Banks banks, int length) throws Throwable {
            try {
                generalDenseLoop8(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(8, ex);
            }
        }

        private static void generalDenseLoop8(Banks banks, int length) throws Throwable {
            switch (K8) {
                case 1 -> {
                    double[] out = banks.d[OB8];
                    double[] a = banks.d[AB8];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H8.invokeExact(a[row]);
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB8];
                    double[] a = banks.d[AB8];
                    double[] b = banks.d[BB8];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H8.invokeExact(a[row], b[row]);
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB8];
                    long[] a = banks.l[AB8];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H8.invokeExact(a[row]);
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB8];
                    long[] a = banks.l[AB8];
                    long[] b = banks.l[BB8];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H8.invokeExact(a[row], b[row]);
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB8];
                    int[] a = banks.i[AB8];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H8.invokeExact(a[row]);
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB8];
                    int[] a = banks.i[AB8];
                    int[] b = banks.i[BB8];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H8.invokeExact(a[row], b[row]);
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB8];
                    int[] a = banks.i[AB8];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB8];
                    long[] a = banks.l[AB8];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB8];
                    float[] a = banks.f[AB8];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB8];
                    long[] a = banks.m[AB8];
                    for (int row = 0; row < length; row++) {
                        out[row] = BigDecimal.valueOf(a[row], SC8).doubleValue();
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB8];
                    int[] a = banks.i[AB8];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB8];
                    double[] a = banks.d[AB8];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB8];
                    float[] a = banks.f[AB8];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB8];
                    long[] a = banks.m[AB8];
                    for (int row = 0; row < length; row++) {
                        out[row] = decToLong(a[row], SC8);
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB8];
                    long[] a = banks.l[AB8];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB8];
                    double[] a = banks.d[AB8];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB8];
                    float[] a = banks.f[AB8];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB8];
                    double[] a = banks.d[AB8];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H8.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB8];
                    long[] a = banks.l[AB8];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H8.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB8];
                    int[] a = banks.i[AB8];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H8.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void generalSparse8(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                generalSparseLoop8(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(8, ex);
            }
        }

        private static void generalSparseLoop8(Banks banks, int length, boolean[] gap) throws Throwable {
            boolean[] wrote = presentOf(OK8, OB8, banks);
            switch (K8) {
                case 1 -> {
                    double[] out = banks.d[OB8];
                    double[] a = banks.d[AB8];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS8, AK8, AB8, AP8, BK8, BB8, BP8, banks, row)) {
                            gap[8] = true;
                        } else {
                            out[row] = (double) H8.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB8];
                    double[] a = banks.d[AB8];
                    double[] b = banks.d[BB8];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS8, AK8, AB8, AP8, BK8, BB8, BP8, banks, row)) {
                            gap[8] = true;
                        } else {
                            out[row] = (double) H8.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB8];
                    long[] a = banks.l[AB8];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS8, AK8, AB8, AP8, BK8, BB8, BP8, banks, row)) {
                            gap[8] = true;
                        } else {
                            out[row] = (long) H8.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB8];
                    long[] a = banks.l[AB8];
                    long[] b = banks.l[BB8];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS8, AK8, AB8, AP8, BK8, BB8, BP8, banks, row)) {
                            gap[8] = true;
                        } else {
                            out[row] = (long) H8.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB8];
                    int[] a = banks.i[AB8];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS8, AK8, AB8, AP8, BK8, BB8, BP8, banks, row)) {
                            gap[8] = true;
                        } else {
                            out[row] = (int) H8.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB8];
                    int[] a = banks.i[AB8];
                    int[] b = banks.i[BB8];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS8, AK8, AB8, AP8, BK8, BB8, BP8, banks, row)) {
                            gap[8] = true;
                        } else {
                            out[row] = (int) H8.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB8];
                    int[] a = banks.i[AB8];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS8, AK8, AB8, AP8, BK8, BB8, BP8, banks, row)) {
                            gap[8] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB8];
                    long[] a = banks.l[AB8];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS8, AK8, AB8, AP8, BK8, BB8, BP8, banks, row)) {
                            gap[8] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB8];
                    float[] a = banks.f[AB8];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS8, AK8, AB8, AP8, BK8, BB8, BP8, banks, row)) {
                            gap[8] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB8];
                    long[] a = banks.m[AB8];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS8, AK8, AB8, AP8, BK8, BB8, BP8, banks, row)) {
                            gap[8] = true;
                        } else {
                            out[row] = BigDecimal.valueOf(a[row], SC8).doubleValue();
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB8];
                    int[] a = banks.i[AB8];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS8, AK8, AB8, AP8, BK8, BB8, BP8, banks, row)) {
                            gap[8] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB8];
                    double[] a = banks.d[AB8];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS8, AK8, AB8, AP8, BK8, BB8, BP8, banks, row)) {
                            gap[8] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB8];
                    float[] a = banks.f[AB8];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS8, AK8, AB8, AP8, BK8, BB8, BP8, banks, row)) {
                            gap[8] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB8];
                    long[] a = banks.m[AB8];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS8, AK8, AB8, AP8, BK8, BB8, BP8, banks, row)) {
                            gap[8] = true;
                        } else {
                            out[row] = decToLong(a[row], SC8);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB8];
                    long[] a = banks.l[AB8];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS8, AK8, AB8, AP8, BK8, BB8, BP8, banks, row)) {
                            gap[8] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB8];
                    double[] a = banks.d[AB8];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS8, AK8, AB8, AP8, BK8, BB8, BP8, banks, row)) {
                            gap[8] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB8];
                    float[] a = banks.f[AB8];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS8, AK8, AB8, AP8, BK8, BB8, BP8, banks, row)) {
                            gap[8] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB8];
                    double[] a = banks.d[AB8];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS8, AK8, AB8, AP8, BK8, BB8, BP8, banks, row)) {
                            gap[8] = true;
                        } else {
                            out[row] = (byte) (((boolean) H8.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB8];
                    long[] a = banks.l[AB8];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS8, AK8, AB8, AP8, BK8, BB8, BP8, banks, row)) {
                            gap[8] = true;
                        } else {
                            out[row] = (byte) (((boolean) H8.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB8];
                    int[] a = banks.i[AB8];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS8, AK8, AB8, AP8, BK8, BB8, BP8, banks, row)) {
                            gap[8] = true;
                        } else {
                            out[row] = (byte) (((boolean) H8.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void doubleDense9(Banks banks, int length) throws Throwable {
            try {
                doubleDenseLoop9(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(9, ex);
            }
        }

        private static void doubleDenseLoop9(Banks banks, int length) throws Throwable {
            double[] out = banks.d[OB9];
            double[] a = banks.d[AB9];
            if (K9 == 1) {
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H9.invokeExact(a[row]);
                }
            } else {
                double[] b = banks.d[BB9];
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H9.invokeExact(a[row], b[row]);
                }
            }
        }



        private static void doubleSparse9(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                doubleSparseLoop9(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(9, ex);
            }
        }

        private static void doubleSparseLoop9(Banks banks, int length, boolean[] gap) throws Throwable {
            double[] out = banks.d[OB9];
            double[] a = banks.d[AB9];
            boolean[] wrote = banks.dp[OB9];
            long[] maskWords = MS9 >= 0 ? banks.maskW[MS9] : null;
            byte[] maskValues = MS9 >= 0 ? banks.maskV[MS9] : null;
            long[] wordsA = AP9 == 1 ? null : banks.dv[AB9];
            boolean[] bitsA = AP9 == 1 ? banks.dp[AB9] : null;
            if (K9 == 1) {
                for (int row = 0; row < length; row++) {
                    if (MS9 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[9] = true;
                        continue;
                    }
                    if (AP9 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[9] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[9] = true;
                        continue;
                    }
                    out[row] = (double) H9.invokeExact(a[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            } else {
                double[] b = banks.d[BB9];
                long[] wordsB = BP9 == 1 ? null : banks.dv[BB9];
                boolean[] bitsB = BP9 == 1 ? banks.dp[BB9] : null;
                for (int row = 0; row < length; row++) {
                    if (MS9 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[9] = true;
                        continue;
                    }
                    if (AP9 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[9] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[9] = true;
                        continue;
                    }
                    if (BP9 == 1) {
                        if (bitsB != null && !bitsB[row]) {
                            gap[9] = true;
                            continue;
                        }
                    } else if (wordsB != null && !UserCallTemplates.valid(wordsB, row)) {
                        gap[9] = true;
                        continue;
                    }
                    out[row] = (double) H9.invokeExact(a[row], b[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            }
        }



        private static void generalDense9(Banks banks, int length) throws Throwable {
            try {
                generalDenseLoop9(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(9, ex);
            }
        }

        private static void generalDenseLoop9(Banks banks, int length) throws Throwable {
            switch (K9) {
                case 1 -> {
                    double[] out = banks.d[OB9];
                    double[] a = banks.d[AB9];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H9.invokeExact(a[row]);
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB9];
                    double[] a = banks.d[AB9];
                    double[] b = banks.d[BB9];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H9.invokeExact(a[row], b[row]);
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB9];
                    long[] a = banks.l[AB9];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H9.invokeExact(a[row]);
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB9];
                    long[] a = banks.l[AB9];
                    long[] b = banks.l[BB9];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H9.invokeExact(a[row], b[row]);
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB9];
                    int[] a = banks.i[AB9];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H9.invokeExact(a[row]);
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB9];
                    int[] a = banks.i[AB9];
                    int[] b = banks.i[BB9];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H9.invokeExact(a[row], b[row]);
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB9];
                    int[] a = banks.i[AB9];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB9];
                    long[] a = banks.l[AB9];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB9];
                    float[] a = banks.f[AB9];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB9];
                    long[] a = banks.m[AB9];
                    for (int row = 0; row < length; row++) {
                        out[row] = BigDecimal.valueOf(a[row], SC9).doubleValue();
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB9];
                    int[] a = banks.i[AB9];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB9];
                    double[] a = banks.d[AB9];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB9];
                    float[] a = banks.f[AB9];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB9];
                    long[] a = banks.m[AB9];
                    for (int row = 0; row < length; row++) {
                        out[row] = decToLong(a[row], SC9);
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB9];
                    long[] a = banks.l[AB9];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB9];
                    double[] a = banks.d[AB9];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB9];
                    float[] a = banks.f[AB9];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB9];
                    double[] a = banks.d[AB9];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H9.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB9];
                    long[] a = banks.l[AB9];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H9.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB9];
                    int[] a = banks.i[AB9];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H9.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void generalSparse9(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                generalSparseLoop9(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(9, ex);
            }
        }

        private static void generalSparseLoop9(Banks banks, int length, boolean[] gap) throws Throwable {
            boolean[] wrote = presentOf(OK9, OB9, banks);
            switch (K9) {
                case 1 -> {
                    double[] out = banks.d[OB9];
                    double[] a = banks.d[AB9];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS9, AK9, AB9, AP9, BK9, BB9, BP9, banks, row)) {
                            gap[9] = true;
                        } else {
                            out[row] = (double) H9.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB9];
                    double[] a = banks.d[AB9];
                    double[] b = banks.d[BB9];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS9, AK9, AB9, AP9, BK9, BB9, BP9, banks, row)) {
                            gap[9] = true;
                        } else {
                            out[row] = (double) H9.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB9];
                    long[] a = banks.l[AB9];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS9, AK9, AB9, AP9, BK9, BB9, BP9, banks, row)) {
                            gap[9] = true;
                        } else {
                            out[row] = (long) H9.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB9];
                    long[] a = banks.l[AB9];
                    long[] b = banks.l[BB9];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS9, AK9, AB9, AP9, BK9, BB9, BP9, banks, row)) {
                            gap[9] = true;
                        } else {
                            out[row] = (long) H9.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB9];
                    int[] a = banks.i[AB9];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS9, AK9, AB9, AP9, BK9, BB9, BP9, banks, row)) {
                            gap[9] = true;
                        } else {
                            out[row] = (int) H9.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB9];
                    int[] a = banks.i[AB9];
                    int[] b = banks.i[BB9];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS9, AK9, AB9, AP9, BK9, BB9, BP9, banks, row)) {
                            gap[9] = true;
                        } else {
                            out[row] = (int) H9.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB9];
                    int[] a = banks.i[AB9];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS9, AK9, AB9, AP9, BK9, BB9, BP9, banks, row)) {
                            gap[9] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB9];
                    long[] a = banks.l[AB9];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS9, AK9, AB9, AP9, BK9, BB9, BP9, banks, row)) {
                            gap[9] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB9];
                    float[] a = banks.f[AB9];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS9, AK9, AB9, AP9, BK9, BB9, BP9, banks, row)) {
                            gap[9] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB9];
                    long[] a = banks.m[AB9];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS9, AK9, AB9, AP9, BK9, BB9, BP9, banks, row)) {
                            gap[9] = true;
                        } else {
                            out[row] = BigDecimal.valueOf(a[row], SC9).doubleValue();
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB9];
                    int[] a = banks.i[AB9];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS9, AK9, AB9, AP9, BK9, BB9, BP9, banks, row)) {
                            gap[9] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB9];
                    double[] a = banks.d[AB9];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS9, AK9, AB9, AP9, BK9, BB9, BP9, banks, row)) {
                            gap[9] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB9];
                    float[] a = banks.f[AB9];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS9, AK9, AB9, AP9, BK9, BB9, BP9, banks, row)) {
                            gap[9] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB9];
                    long[] a = banks.m[AB9];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS9, AK9, AB9, AP9, BK9, BB9, BP9, banks, row)) {
                            gap[9] = true;
                        } else {
                            out[row] = decToLong(a[row], SC9);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB9];
                    long[] a = banks.l[AB9];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS9, AK9, AB9, AP9, BK9, BB9, BP9, banks, row)) {
                            gap[9] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB9];
                    double[] a = banks.d[AB9];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS9, AK9, AB9, AP9, BK9, BB9, BP9, banks, row)) {
                            gap[9] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB9];
                    float[] a = banks.f[AB9];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS9, AK9, AB9, AP9, BK9, BB9, BP9, banks, row)) {
                            gap[9] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB9];
                    double[] a = banks.d[AB9];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS9, AK9, AB9, AP9, BK9, BB9, BP9, banks, row)) {
                            gap[9] = true;
                        } else {
                            out[row] = (byte) (((boolean) H9.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB9];
                    long[] a = banks.l[AB9];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS9, AK9, AB9, AP9, BK9, BB9, BP9, banks, row)) {
                            gap[9] = true;
                        } else {
                            out[row] = (byte) (((boolean) H9.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB9];
                    int[] a = banks.i[AB9];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS9, AK9, AB9, AP9, BK9, BB9, BP9, banks, row)) {
                            gap[9] = true;
                        } else {
                            out[row] = (byte) (((boolean) H9.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void doubleDense10(Banks banks, int length) throws Throwable {
            try {
                doubleDenseLoop10(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(10, ex);
            }
        }

        private static void doubleDenseLoop10(Banks banks, int length) throws Throwable {
            double[] out = banks.d[OB10];
            double[] a = banks.d[AB10];
            if (K10 == 1) {
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H10.invokeExact(a[row]);
                }
            } else {
                double[] b = banks.d[BB10];
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H10.invokeExact(a[row], b[row]);
                }
            }
        }



        private static void doubleSparse10(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                doubleSparseLoop10(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(10, ex);
            }
        }

        private static void doubleSparseLoop10(Banks banks, int length, boolean[] gap) throws Throwable {
            double[] out = banks.d[OB10];
            double[] a = banks.d[AB10];
            boolean[] wrote = banks.dp[OB10];
            long[] maskWords = MS10 >= 0 ? banks.maskW[MS10] : null;
            byte[] maskValues = MS10 >= 0 ? banks.maskV[MS10] : null;
            long[] wordsA = AP10 == 1 ? null : banks.dv[AB10];
            boolean[] bitsA = AP10 == 1 ? banks.dp[AB10] : null;
            if (K10 == 1) {
                for (int row = 0; row < length; row++) {
                    if (MS10 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[10] = true;
                        continue;
                    }
                    if (AP10 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[10] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[10] = true;
                        continue;
                    }
                    out[row] = (double) H10.invokeExact(a[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            } else {
                double[] b = banks.d[BB10];
                long[] wordsB = BP10 == 1 ? null : banks.dv[BB10];
                boolean[] bitsB = BP10 == 1 ? banks.dp[BB10] : null;
                for (int row = 0; row < length; row++) {
                    if (MS10 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[10] = true;
                        continue;
                    }
                    if (AP10 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[10] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[10] = true;
                        continue;
                    }
                    if (BP10 == 1) {
                        if (bitsB != null && !bitsB[row]) {
                            gap[10] = true;
                            continue;
                        }
                    } else if (wordsB != null && !UserCallTemplates.valid(wordsB, row)) {
                        gap[10] = true;
                        continue;
                    }
                    out[row] = (double) H10.invokeExact(a[row], b[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            }
        }



        private static void generalDense10(Banks banks, int length) throws Throwable {
            try {
                generalDenseLoop10(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(10, ex);
            }
        }

        private static void generalDenseLoop10(Banks banks, int length) throws Throwable {
            switch (K10) {
                case 1 -> {
                    double[] out = banks.d[OB10];
                    double[] a = banks.d[AB10];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H10.invokeExact(a[row]);
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB10];
                    double[] a = banks.d[AB10];
                    double[] b = banks.d[BB10];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H10.invokeExact(a[row], b[row]);
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB10];
                    long[] a = banks.l[AB10];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H10.invokeExact(a[row]);
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB10];
                    long[] a = banks.l[AB10];
                    long[] b = banks.l[BB10];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H10.invokeExact(a[row], b[row]);
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB10];
                    int[] a = banks.i[AB10];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H10.invokeExact(a[row]);
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB10];
                    int[] a = banks.i[AB10];
                    int[] b = banks.i[BB10];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H10.invokeExact(a[row], b[row]);
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB10];
                    int[] a = banks.i[AB10];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB10];
                    long[] a = banks.l[AB10];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB10];
                    float[] a = banks.f[AB10];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB10];
                    long[] a = banks.m[AB10];
                    for (int row = 0; row < length; row++) {
                        out[row] = BigDecimal.valueOf(a[row], SC10).doubleValue();
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB10];
                    int[] a = banks.i[AB10];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB10];
                    double[] a = banks.d[AB10];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB10];
                    float[] a = banks.f[AB10];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB10];
                    long[] a = banks.m[AB10];
                    for (int row = 0; row < length; row++) {
                        out[row] = decToLong(a[row], SC10);
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB10];
                    long[] a = banks.l[AB10];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB10];
                    double[] a = banks.d[AB10];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB10];
                    float[] a = banks.f[AB10];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB10];
                    double[] a = banks.d[AB10];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H10.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB10];
                    long[] a = banks.l[AB10];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H10.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB10];
                    int[] a = banks.i[AB10];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H10.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void generalSparse10(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                generalSparseLoop10(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(10, ex);
            }
        }

        private static void generalSparseLoop10(Banks banks, int length, boolean[] gap) throws Throwable {
            boolean[] wrote = presentOf(OK10, OB10, banks);
            switch (K10) {
                case 1 -> {
                    double[] out = banks.d[OB10];
                    double[] a = banks.d[AB10];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS10, AK10, AB10, AP10, BK10, BB10, BP10, banks, row)) {
                            gap[10] = true;
                        } else {
                            out[row] = (double) H10.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB10];
                    double[] a = banks.d[AB10];
                    double[] b = banks.d[BB10];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS10, AK10, AB10, AP10, BK10, BB10, BP10, banks, row)) {
                            gap[10] = true;
                        } else {
                            out[row] = (double) H10.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB10];
                    long[] a = banks.l[AB10];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS10, AK10, AB10, AP10, BK10, BB10, BP10, banks, row)) {
                            gap[10] = true;
                        } else {
                            out[row] = (long) H10.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB10];
                    long[] a = banks.l[AB10];
                    long[] b = banks.l[BB10];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS10, AK10, AB10, AP10, BK10, BB10, BP10, banks, row)) {
                            gap[10] = true;
                        } else {
                            out[row] = (long) H10.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB10];
                    int[] a = banks.i[AB10];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS10, AK10, AB10, AP10, BK10, BB10, BP10, banks, row)) {
                            gap[10] = true;
                        } else {
                            out[row] = (int) H10.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB10];
                    int[] a = banks.i[AB10];
                    int[] b = banks.i[BB10];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS10, AK10, AB10, AP10, BK10, BB10, BP10, banks, row)) {
                            gap[10] = true;
                        } else {
                            out[row] = (int) H10.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB10];
                    int[] a = banks.i[AB10];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS10, AK10, AB10, AP10, BK10, BB10, BP10, banks, row)) {
                            gap[10] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB10];
                    long[] a = banks.l[AB10];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS10, AK10, AB10, AP10, BK10, BB10, BP10, banks, row)) {
                            gap[10] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB10];
                    float[] a = banks.f[AB10];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS10, AK10, AB10, AP10, BK10, BB10, BP10, banks, row)) {
                            gap[10] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB10];
                    long[] a = banks.m[AB10];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS10, AK10, AB10, AP10, BK10, BB10, BP10, banks, row)) {
                            gap[10] = true;
                        } else {
                            out[row] = BigDecimal.valueOf(a[row], SC10).doubleValue();
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB10];
                    int[] a = banks.i[AB10];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS10, AK10, AB10, AP10, BK10, BB10, BP10, banks, row)) {
                            gap[10] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB10];
                    double[] a = banks.d[AB10];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS10, AK10, AB10, AP10, BK10, BB10, BP10, banks, row)) {
                            gap[10] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB10];
                    float[] a = banks.f[AB10];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS10, AK10, AB10, AP10, BK10, BB10, BP10, banks, row)) {
                            gap[10] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB10];
                    long[] a = banks.m[AB10];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS10, AK10, AB10, AP10, BK10, BB10, BP10, banks, row)) {
                            gap[10] = true;
                        } else {
                            out[row] = decToLong(a[row], SC10);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB10];
                    long[] a = banks.l[AB10];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS10, AK10, AB10, AP10, BK10, BB10, BP10, banks, row)) {
                            gap[10] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB10];
                    double[] a = banks.d[AB10];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS10, AK10, AB10, AP10, BK10, BB10, BP10, banks, row)) {
                            gap[10] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB10];
                    float[] a = banks.f[AB10];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS10, AK10, AB10, AP10, BK10, BB10, BP10, banks, row)) {
                            gap[10] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB10];
                    double[] a = banks.d[AB10];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS10, AK10, AB10, AP10, BK10, BB10, BP10, banks, row)) {
                            gap[10] = true;
                        } else {
                            out[row] = (byte) (((boolean) H10.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB10];
                    long[] a = banks.l[AB10];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS10, AK10, AB10, AP10, BK10, BB10, BP10, banks, row)) {
                            gap[10] = true;
                        } else {
                            out[row] = (byte) (((boolean) H10.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB10];
                    int[] a = banks.i[AB10];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS10, AK10, AB10, AP10, BK10, BB10, BP10, banks, row)) {
                            gap[10] = true;
                        } else {
                            out[row] = (byte) (((boolean) H10.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void doubleDense11(Banks banks, int length) throws Throwable {
            try {
                doubleDenseLoop11(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(11, ex);
            }
        }

        private static void doubleDenseLoop11(Banks banks, int length) throws Throwable {
            double[] out = banks.d[OB11];
            double[] a = banks.d[AB11];
            if (K11 == 1) {
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H11.invokeExact(a[row]);
                }
            } else {
                double[] b = banks.d[BB11];
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H11.invokeExact(a[row], b[row]);
                }
            }
        }



        private static void doubleSparse11(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                doubleSparseLoop11(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(11, ex);
            }
        }

        private static void doubleSparseLoop11(Banks banks, int length, boolean[] gap) throws Throwable {
            double[] out = banks.d[OB11];
            double[] a = banks.d[AB11];
            boolean[] wrote = banks.dp[OB11];
            long[] maskWords = MS11 >= 0 ? banks.maskW[MS11] : null;
            byte[] maskValues = MS11 >= 0 ? banks.maskV[MS11] : null;
            long[] wordsA = AP11 == 1 ? null : banks.dv[AB11];
            boolean[] bitsA = AP11 == 1 ? banks.dp[AB11] : null;
            if (K11 == 1) {
                for (int row = 0; row < length; row++) {
                    if (MS11 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[11] = true;
                        continue;
                    }
                    if (AP11 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[11] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[11] = true;
                        continue;
                    }
                    out[row] = (double) H11.invokeExact(a[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            } else {
                double[] b = banks.d[BB11];
                long[] wordsB = BP11 == 1 ? null : banks.dv[BB11];
                boolean[] bitsB = BP11 == 1 ? banks.dp[BB11] : null;
                for (int row = 0; row < length; row++) {
                    if (MS11 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[11] = true;
                        continue;
                    }
                    if (AP11 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[11] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[11] = true;
                        continue;
                    }
                    if (BP11 == 1) {
                        if (bitsB != null && !bitsB[row]) {
                            gap[11] = true;
                            continue;
                        }
                    } else if (wordsB != null && !UserCallTemplates.valid(wordsB, row)) {
                        gap[11] = true;
                        continue;
                    }
                    out[row] = (double) H11.invokeExact(a[row], b[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            }
        }



        private static void generalDense11(Banks banks, int length) throws Throwable {
            try {
                generalDenseLoop11(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(11, ex);
            }
        }

        private static void generalDenseLoop11(Banks banks, int length) throws Throwable {
            switch (K11) {
                case 1 -> {
                    double[] out = banks.d[OB11];
                    double[] a = banks.d[AB11];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H11.invokeExact(a[row]);
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB11];
                    double[] a = banks.d[AB11];
                    double[] b = banks.d[BB11];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H11.invokeExact(a[row], b[row]);
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB11];
                    long[] a = banks.l[AB11];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H11.invokeExact(a[row]);
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB11];
                    long[] a = banks.l[AB11];
                    long[] b = banks.l[BB11];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H11.invokeExact(a[row], b[row]);
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB11];
                    int[] a = banks.i[AB11];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H11.invokeExact(a[row]);
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB11];
                    int[] a = banks.i[AB11];
                    int[] b = banks.i[BB11];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H11.invokeExact(a[row], b[row]);
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB11];
                    int[] a = banks.i[AB11];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB11];
                    long[] a = banks.l[AB11];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB11];
                    float[] a = banks.f[AB11];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB11];
                    long[] a = banks.m[AB11];
                    for (int row = 0; row < length; row++) {
                        out[row] = BigDecimal.valueOf(a[row], SC11).doubleValue();
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB11];
                    int[] a = banks.i[AB11];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB11];
                    double[] a = banks.d[AB11];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB11];
                    float[] a = banks.f[AB11];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB11];
                    long[] a = banks.m[AB11];
                    for (int row = 0; row < length; row++) {
                        out[row] = decToLong(a[row], SC11);
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB11];
                    long[] a = banks.l[AB11];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB11];
                    double[] a = banks.d[AB11];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB11];
                    float[] a = banks.f[AB11];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB11];
                    double[] a = banks.d[AB11];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H11.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB11];
                    long[] a = banks.l[AB11];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H11.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB11];
                    int[] a = banks.i[AB11];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H11.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void generalSparse11(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                generalSparseLoop11(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(11, ex);
            }
        }

        private static void generalSparseLoop11(Banks banks, int length, boolean[] gap) throws Throwable {
            boolean[] wrote = presentOf(OK11, OB11, banks);
            switch (K11) {
                case 1 -> {
                    double[] out = banks.d[OB11];
                    double[] a = banks.d[AB11];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS11, AK11, AB11, AP11, BK11, BB11, BP11, banks, row)) {
                            gap[11] = true;
                        } else {
                            out[row] = (double) H11.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB11];
                    double[] a = banks.d[AB11];
                    double[] b = banks.d[BB11];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS11, AK11, AB11, AP11, BK11, BB11, BP11, banks, row)) {
                            gap[11] = true;
                        } else {
                            out[row] = (double) H11.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB11];
                    long[] a = banks.l[AB11];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS11, AK11, AB11, AP11, BK11, BB11, BP11, banks, row)) {
                            gap[11] = true;
                        } else {
                            out[row] = (long) H11.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB11];
                    long[] a = banks.l[AB11];
                    long[] b = banks.l[BB11];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS11, AK11, AB11, AP11, BK11, BB11, BP11, banks, row)) {
                            gap[11] = true;
                        } else {
                            out[row] = (long) H11.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB11];
                    int[] a = banks.i[AB11];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS11, AK11, AB11, AP11, BK11, BB11, BP11, banks, row)) {
                            gap[11] = true;
                        } else {
                            out[row] = (int) H11.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB11];
                    int[] a = banks.i[AB11];
                    int[] b = banks.i[BB11];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS11, AK11, AB11, AP11, BK11, BB11, BP11, banks, row)) {
                            gap[11] = true;
                        } else {
                            out[row] = (int) H11.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB11];
                    int[] a = banks.i[AB11];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS11, AK11, AB11, AP11, BK11, BB11, BP11, banks, row)) {
                            gap[11] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB11];
                    long[] a = banks.l[AB11];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS11, AK11, AB11, AP11, BK11, BB11, BP11, banks, row)) {
                            gap[11] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB11];
                    float[] a = banks.f[AB11];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS11, AK11, AB11, AP11, BK11, BB11, BP11, banks, row)) {
                            gap[11] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB11];
                    long[] a = banks.m[AB11];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS11, AK11, AB11, AP11, BK11, BB11, BP11, banks, row)) {
                            gap[11] = true;
                        } else {
                            out[row] = BigDecimal.valueOf(a[row], SC11).doubleValue();
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB11];
                    int[] a = banks.i[AB11];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS11, AK11, AB11, AP11, BK11, BB11, BP11, banks, row)) {
                            gap[11] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB11];
                    double[] a = banks.d[AB11];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS11, AK11, AB11, AP11, BK11, BB11, BP11, banks, row)) {
                            gap[11] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB11];
                    float[] a = banks.f[AB11];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS11, AK11, AB11, AP11, BK11, BB11, BP11, banks, row)) {
                            gap[11] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB11];
                    long[] a = banks.m[AB11];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS11, AK11, AB11, AP11, BK11, BB11, BP11, banks, row)) {
                            gap[11] = true;
                        } else {
                            out[row] = decToLong(a[row], SC11);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB11];
                    long[] a = banks.l[AB11];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS11, AK11, AB11, AP11, BK11, BB11, BP11, banks, row)) {
                            gap[11] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB11];
                    double[] a = banks.d[AB11];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS11, AK11, AB11, AP11, BK11, BB11, BP11, banks, row)) {
                            gap[11] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB11];
                    float[] a = banks.f[AB11];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS11, AK11, AB11, AP11, BK11, BB11, BP11, banks, row)) {
                            gap[11] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB11];
                    double[] a = banks.d[AB11];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS11, AK11, AB11, AP11, BK11, BB11, BP11, banks, row)) {
                            gap[11] = true;
                        } else {
                            out[row] = (byte) (((boolean) H11.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB11];
                    long[] a = banks.l[AB11];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS11, AK11, AB11, AP11, BK11, BB11, BP11, banks, row)) {
                            gap[11] = true;
                        } else {
                            out[row] = (byte) (((boolean) H11.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB11];
                    int[] a = banks.i[AB11];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS11, AK11, AB11, AP11, BK11, BB11, BP11, banks, row)) {
                            gap[11] = true;
                        } else {
                            out[row] = (byte) (((boolean) H11.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void doubleDense12(Banks banks, int length) throws Throwable {
            try {
                doubleDenseLoop12(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(12, ex);
            }
        }

        private static void doubleDenseLoop12(Banks banks, int length) throws Throwable {
            double[] out = banks.d[OB12];
            double[] a = banks.d[AB12];
            if (K12 == 1) {
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H12.invokeExact(a[row]);
                }
            } else {
                double[] b = banks.d[BB12];
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H12.invokeExact(a[row], b[row]);
                }
            }
        }



        private static void doubleSparse12(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                doubleSparseLoop12(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(12, ex);
            }
        }

        private static void doubleSparseLoop12(Banks banks, int length, boolean[] gap) throws Throwable {
            double[] out = banks.d[OB12];
            double[] a = banks.d[AB12];
            boolean[] wrote = banks.dp[OB12];
            long[] maskWords = MS12 >= 0 ? banks.maskW[MS12] : null;
            byte[] maskValues = MS12 >= 0 ? banks.maskV[MS12] : null;
            long[] wordsA = AP12 == 1 ? null : banks.dv[AB12];
            boolean[] bitsA = AP12 == 1 ? banks.dp[AB12] : null;
            if (K12 == 1) {
                for (int row = 0; row < length; row++) {
                    if (MS12 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[12] = true;
                        continue;
                    }
                    if (AP12 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[12] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[12] = true;
                        continue;
                    }
                    out[row] = (double) H12.invokeExact(a[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            } else {
                double[] b = banks.d[BB12];
                long[] wordsB = BP12 == 1 ? null : banks.dv[BB12];
                boolean[] bitsB = BP12 == 1 ? banks.dp[BB12] : null;
                for (int row = 0; row < length; row++) {
                    if (MS12 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[12] = true;
                        continue;
                    }
                    if (AP12 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[12] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[12] = true;
                        continue;
                    }
                    if (BP12 == 1) {
                        if (bitsB != null && !bitsB[row]) {
                            gap[12] = true;
                            continue;
                        }
                    } else if (wordsB != null && !UserCallTemplates.valid(wordsB, row)) {
                        gap[12] = true;
                        continue;
                    }
                    out[row] = (double) H12.invokeExact(a[row], b[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            }
        }



        private static void generalDense12(Banks banks, int length) throws Throwable {
            try {
                generalDenseLoop12(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(12, ex);
            }
        }

        private static void generalDenseLoop12(Banks banks, int length) throws Throwable {
            switch (K12) {
                case 1 -> {
                    double[] out = banks.d[OB12];
                    double[] a = banks.d[AB12];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H12.invokeExact(a[row]);
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB12];
                    double[] a = banks.d[AB12];
                    double[] b = banks.d[BB12];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H12.invokeExact(a[row], b[row]);
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB12];
                    long[] a = banks.l[AB12];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H12.invokeExact(a[row]);
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB12];
                    long[] a = banks.l[AB12];
                    long[] b = banks.l[BB12];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H12.invokeExact(a[row], b[row]);
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB12];
                    int[] a = banks.i[AB12];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H12.invokeExact(a[row]);
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB12];
                    int[] a = banks.i[AB12];
                    int[] b = banks.i[BB12];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H12.invokeExact(a[row], b[row]);
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB12];
                    int[] a = banks.i[AB12];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB12];
                    long[] a = banks.l[AB12];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB12];
                    float[] a = banks.f[AB12];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB12];
                    long[] a = banks.m[AB12];
                    for (int row = 0; row < length; row++) {
                        out[row] = BigDecimal.valueOf(a[row], SC12).doubleValue();
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB12];
                    int[] a = banks.i[AB12];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB12];
                    double[] a = banks.d[AB12];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB12];
                    float[] a = banks.f[AB12];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB12];
                    long[] a = banks.m[AB12];
                    for (int row = 0; row < length; row++) {
                        out[row] = decToLong(a[row], SC12);
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB12];
                    long[] a = banks.l[AB12];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB12];
                    double[] a = banks.d[AB12];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB12];
                    float[] a = banks.f[AB12];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB12];
                    double[] a = banks.d[AB12];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H12.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB12];
                    long[] a = banks.l[AB12];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H12.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB12];
                    int[] a = banks.i[AB12];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H12.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void generalSparse12(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                generalSparseLoop12(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(12, ex);
            }
        }

        private static void generalSparseLoop12(Banks banks, int length, boolean[] gap) throws Throwable {
            boolean[] wrote = presentOf(OK12, OB12, banks);
            switch (K12) {
                case 1 -> {
                    double[] out = banks.d[OB12];
                    double[] a = banks.d[AB12];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS12, AK12, AB12, AP12, BK12, BB12, BP12, banks, row)) {
                            gap[12] = true;
                        } else {
                            out[row] = (double) H12.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB12];
                    double[] a = banks.d[AB12];
                    double[] b = banks.d[BB12];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS12, AK12, AB12, AP12, BK12, BB12, BP12, banks, row)) {
                            gap[12] = true;
                        } else {
                            out[row] = (double) H12.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB12];
                    long[] a = banks.l[AB12];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS12, AK12, AB12, AP12, BK12, BB12, BP12, banks, row)) {
                            gap[12] = true;
                        } else {
                            out[row] = (long) H12.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB12];
                    long[] a = banks.l[AB12];
                    long[] b = banks.l[BB12];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS12, AK12, AB12, AP12, BK12, BB12, BP12, banks, row)) {
                            gap[12] = true;
                        } else {
                            out[row] = (long) H12.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB12];
                    int[] a = banks.i[AB12];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS12, AK12, AB12, AP12, BK12, BB12, BP12, banks, row)) {
                            gap[12] = true;
                        } else {
                            out[row] = (int) H12.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB12];
                    int[] a = banks.i[AB12];
                    int[] b = banks.i[BB12];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS12, AK12, AB12, AP12, BK12, BB12, BP12, banks, row)) {
                            gap[12] = true;
                        } else {
                            out[row] = (int) H12.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB12];
                    int[] a = banks.i[AB12];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS12, AK12, AB12, AP12, BK12, BB12, BP12, banks, row)) {
                            gap[12] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB12];
                    long[] a = banks.l[AB12];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS12, AK12, AB12, AP12, BK12, BB12, BP12, banks, row)) {
                            gap[12] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB12];
                    float[] a = banks.f[AB12];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS12, AK12, AB12, AP12, BK12, BB12, BP12, banks, row)) {
                            gap[12] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB12];
                    long[] a = banks.m[AB12];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS12, AK12, AB12, AP12, BK12, BB12, BP12, banks, row)) {
                            gap[12] = true;
                        } else {
                            out[row] = BigDecimal.valueOf(a[row], SC12).doubleValue();
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB12];
                    int[] a = banks.i[AB12];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS12, AK12, AB12, AP12, BK12, BB12, BP12, banks, row)) {
                            gap[12] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB12];
                    double[] a = banks.d[AB12];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS12, AK12, AB12, AP12, BK12, BB12, BP12, banks, row)) {
                            gap[12] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB12];
                    float[] a = banks.f[AB12];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS12, AK12, AB12, AP12, BK12, BB12, BP12, banks, row)) {
                            gap[12] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB12];
                    long[] a = banks.m[AB12];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS12, AK12, AB12, AP12, BK12, BB12, BP12, banks, row)) {
                            gap[12] = true;
                        } else {
                            out[row] = decToLong(a[row], SC12);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB12];
                    long[] a = banks.l[AB12];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS12, AK12, AB12, AP12, BK12, BB12, BP12, banks, row)) {
                            gap[12] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB12];
                    double[] a = banks.d[AB12];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS12, AK12, AB12, AP12, BK12, BB12, BP12, banks, row)) {
                            gap[12] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB12];
                    float[] a = banks.f[AB12];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS12, AK12, AB12, AP12, BK12, BB12, BP12, banks, row)) {
                            gap[12] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB12];
                    double[] a = banks.d[AB12];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS12, AK12, AB12, AP12, BK12, BB12, BP12, banks, row)) {
                            gap[12] = true;
                        } else {
                            out[row] = (byte) (((boolean) H12.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB12];
                    long[] a = banks.l[AB12];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS12, AK12, AB12, AP12, BK12, BB12, BP12, banks, row)) {
                            gap[12] = true;
                        } else {
                            out[row] = (byte) (((boolean) H12.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB12];
                    int[] a = banks.i[AB12];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS12, AK12, AB12, AP12, BK12, BB12, BP12, banks, row)) {
                            gap[12] = true;
                        } else {
                            out[row] = (byte) (((boolean) H12.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void doubleDense13(Banks banks, int length) throws Throwable {
            try {
                doubleDenseLoop13(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(13, ex);
            }
        }

        private static void doubleDenseLoop13(Banks banks, int length) throws Throwable {
            double[] out = banks.d[OB13];
            double[] a = banks.d[AB13];
            if (K13 == 1) {
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H13.invokeExact(a[row]);
                }
            } else {
                double[] b = banks.d[BB13];
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H13.invokeExact(a[row], b[row]);
                }
            }
        }



        private static void doubleSparse13(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                doubleSparseLoop13(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(13, ex);
            }
        }

        private static void doubleSparseLoop13(Banks banks, int length, boolean[] gap) throws Throwable {
            double[] out = banks.d[OB13];
            double[] a = banks.d[AB13];
            boolean[] wrote = banks.dp[OB13];
            long[] maskWords = MS13 >= 0 ? banks.maskW[MS13] : null;
            byte[] maskValues = MS13 >= 0 ? banks.maskV[MS13] : null;
            long[] wordsA = AP13 == 1 ? null : banks.dv[AB13];
            boolean[] bitsA = AP13 == 1 ? banks.dp[AB13] : null;
            if (K13 == 1) {
                for (int row = 0; row < length; row++) {
                    if (MS13 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[13] = true;
                        continue;
                    }
                    if (AP13 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[13] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[13] = true;
                        continue;
                    }
                    out[row] = (double) H13.invokeExact(a[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            } else {
                double[] b = banks.d[BB13];
                long[] wordsB = BP13 == 1 ? null : banks.dv[BB13];
                boolean[] bitsB = BP13 == 1 ? banks.dp[BB13] : null;
                for (int row = 0; row < length; row++) {
                    if (MS13 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[13] = true;
                        continue;
                    }
                    if (AP13 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[13] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[13] = true;
                        continue;
                    }
                    if (BP13 == 1) {
                        if (bitsB != null && !bitsB[row]) {
                            gap[13] = true;
                            continue;
                        }
                    } else if (wordsB != null && !UserCallTemplates.valid(wordsB, row)) {
                        gap[13] = true;
                        continue;
                    }
                    out[row] = (double) H13.invokeExact(a[row], b[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            }
        }



        private static void generalDense13(Banks banks, int length) throws Throwable {
            try {
                generalDenseLoop13(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(13, ex);
            }
        }

        private static void generalDenseLoop13(Banks banks, int length) throws Throwable {
            switch (K13) {
                case 1 -> {
                    double[] out = banks.d[OB13];
                    double[] a = banks.d[AB13];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H13.invokeExact(a[row]);
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB13];
                    double[] a = banks.d[AB13];
                    double[] b = banks.d[BB13];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H13.invokeExact(a[row], b[row]);
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB13];
                    long[] a = banks.l[AB13];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H13.invokeExact(a[row]);
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB13];
                    long[] a = banks.l[AB13];
                    long[] b = banks.l[BB13];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H13.invokeExact(a[row], b[row]);
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB13];
                    int[] a = banks.i[AB13];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H13.invokeExact(a[row]);
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB13];
                    int[] a = banks.i[AB13];
                    int[] b = banks.i[BB13];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H13.invokeExact(a[row], b[row]);
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB13];
                    int[] a = banks.i[AB13];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB13];
                    long[] a = banks.l[AB13];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB13];
                    float[] a = banks.f[AB13];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB13];
                    long[] a = banks.m[AB13];
                    for (int row = 0; row < length; row++) {
                        out[row] = BigDecimal.valueOf(a[row], SC13).doubleValue();
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB13];
                    int[] a = banks.i[AB13];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB13];
                    double[] a = banks.d[AB13];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB13];
                    float[] a = banks.f[AB13];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB13];
                    long[] a = banks.m[AB13];
                    for (int row = 0; row < length; row++) {
                        out[row] = decToLong(a[row], SC13);
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB13];
                    long[] a = banks.l[AB13];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB13];
                    double[] a = banks.d[AB13];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB13];
                    float[] a = banks.f[AB13];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB13];
                    double[] a = banks.d[AB13];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H13.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB13];
                    long[] a = banks.l[AB13];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H13.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB13];
                    int[] a = banks.i[AB13];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H13.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void generalSparse13(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                generalSparseLoop13(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(13, ex);
            }
        }

        private static void generalSparseLoop13(Banks banks, int length, boolean[] gap) throws Throwable {
            boolean[] wrote = presentOf(OK13, OB13, banks);
            switch (K13) {
                case 1 -> {
                    double[] out = banks.d[OB13];
                    double[] a = banks.d[AB13];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS13, AK13, AB13, AP13, BK13, BB13, BP13, banks, row)) {
                            gap[13] = true;
                        } else {
                            out[row] = (double) H13.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB13];
                    double[] a = banks.d[AB13];
                    double[] b = banks.d[BB13];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS13, AK13, AB13, AP13, BK13, BB13, BP13, banks, row)) {
                            gap[13] = true;
                        } else {
                            out[row] = (double) H13.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB13];
                    long[] a = banks.l[AB13];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS13, AK13, AB13, AP13, BK13, BB13, BP13, banks, row)) {
                            gap[13] = true;
                        } else {
                            out[row] = (long) H13.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB13];
                    long[] a = banks.l[AB13];
                    long[] b = banks.l[BB13];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS13, AK13, AB13, AP13, BK13, BB13, BP13, banks, row)) {
                            gap[13] = true;
                        } else {
                            out[row] = (long) H13.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB13];
                    int[] a = banks.i[AB13];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS13, AK13, AB13, AP13, BK13, BB13, BP13, banks, row)) {
                            gap[13] = true;
                        } else {
                            out[row] = (int) H13.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB13];
                    int[] a = banks.i[AB13];
                    int[] b = banks.i[BB13];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS13, AK13, AB13, AP13, BK13, BB13, BP13, banks, row)) {
                            gap[13] = true;
                        } else {
                            out[row] = (int) H13.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB13];
                    int[] a = banks.i[AB13];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS13, AK13, AB13, AP13, BK13, BB13, BP13, banks, row)) {
                            gap[13] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB13];
                    long[] a = banks.l[AB13];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS13, AK13, AB13, AP13, BK13, BB13, BP13, banks, row)) {
                            gap[13] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB13];
                    float[] a = banks.f[AB13];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS13, AK13, AB13, AP13, BK13, BB13, BP13, banks, row)) {
                            gap[13] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB13];
                    long[] a = banks.m[AB13];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS13, AK13, AB13, AP13, BK13, BB13, BP13, banks, row)) {
                            gap[13] = true;
                        } else {
                            out[row] = BigDecimal.valueOf(a[row], SC13).doubleValue();
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB13];
                    int[] a = banks.i[AB13];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS13, AK13, AB13, AP13, BK13, BB13, BP13, banks, row)) {
                            gap[13] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB13];
                    double[] a = banks.d[AB13];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS13, AK13, AB13, AP13, BK13, BB13, BP13, banks, row)) {
                            gap[13] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB13];
                    float[] a = banks.f[AB13];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS13, AK13, AB13, AP13, BK13, BB13, BP13, banks, row)) {
                            gap[13] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB13];
                    long[] a = banks.m[AB13];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS13, AK13, AB13, AP13, BK13, BB13, BP13, banks, row)) {
                            gap[13] = true;
                        } else {
                            out[row] = decToLong(a[row], SC13);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB13];
                    long[] a = banks.l[AB13];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS13, AK13, AB13, AP13, BK13, BB13, BP13, banks, row)) {
                            gap[13] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB13];
                    double[] a = banks.d[AB13];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS13, AK13, AB13, AP13, BK13, BB13, BP13, banks, row)) {
                            gap[13] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB13];
                    float[] a = banks.f[AB13];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS13, AK13, AB13, AP13, BK13, BB13, BP13, banks, row)) {
                            gap[13] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB13];
                    double[] a = banks.d[AB13];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS13, AK13, AB13, AP13, BK13, BB13, BP13, banks, row)) {
                            gap[13] = true;
                        } else {
                            out[row] = (byte) (((boolean) H13.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB13];
                    long[] a = banks.l[AB13];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS13, AK13, AB13, AP13, BK13, BB13, BP13, banks, row)) {
                            gap[13] = true;
                        } else {
                            out[row] = (byte) (((boolean) H13.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB13];
                    int[] a = banks.i[AB13];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS13, AK13, AB13, AP13, BK13, BB13, BP13, banks, row)) {
                            gap[13] = true;
                        } else {
                            out[row] = (byte) (((boolean) H13.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void doubleDense14(Banks banks, int length) throws Throwable {
            try {
                doubleDenseLoop14(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(14, ex);
            }
        }

        private static void doubleDenseLoop14(Banks banks, int length) throws Throwable {
            double[] out = banks.d[OB14];
            double[] a = banks.d[AB14];
            if (K14 == 1) {
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H14.invokeExact(a[row]);
                }
            } else {
                double[] b = banks.d[BB14];
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H14.invokeExact(a[row], b[row]);
                }
            }
        }



        private static void doubleSparse14(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                doubleSparseLoop14(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(14, ex);
            }
        }

        private static void doubleSparseLoop14(Banks banks, int length, boolean[] gap) throws Throwable {
            double[] out = banks.d[OB14];
            double[] a = banks.d[AB14];
            boolean[] wrote = banks.dp[OB14];
            long[] maskWords = MS14 >= 0 ? banks.maskW[MS14] : null;
            byte[] maskValues = MS14 >= 0 ? banks.maskV[MS14] : null;
            long[] wordsA = AP14 == 1 ? null : banks.dv[AB14];
            boolean[] bitsA = AP14 == 1 ? banks.dp[AB14] : null;
            if (K14 == 1) {
                for (int row = 0; row < length; row++) {
                    if (MS14 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[14] = true;
                        continue;
                    }
                    if (AP14 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[14] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[14] = true;
                        continue;
                    }
                    out[row] = (double) H14.invokeExact(a[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            } else {
                double[] b = banks.d[BB14];
                long[] wordsB = BP14 == 1 ? null : banks.dv[BB14];
                boolean[] bitsB = BP14 == 1 ? banks.dp[BB14] : null;
                for (int row = 0; row < length; row++) {
                    if (MS14 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[14] = true;
                        continue;
                    }
                    if (AP14 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[14] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[14] = true;
                        continue;
                    }
                    if (BP14 == 1) {
                        if (bitsB != null && !bitsB[row]) {
                            gap[14] = true;
                            continue;
                        }
                    } else if (wordsB != null && !UserCallTemplates.valid(wordsB, row)) {
                        gap[14] = true;
                        continue;
                    }
                    out[row] = (double) H14.invokeExact(a[row], b[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            }
        }



        private static void generalDense14(Banks banks, int length) throws Throwable {
            try {
                generalDenseLoop14(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(14, ex);
            }
        }

        private static void generalDenseLoop14(Banks banks, int length) throws Throwable {
            switch (K14) {
                case 1 -> {
                    double[] out = banks.d[OB14];
                    double[] a = banks.d[AB14];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H14.invokeExact(a[row]);
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB14];
                    double[] a = banks.d[AB14];
                    double[] b = banks.d[BB14];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H14.invokeExact(a[row], b[row]);
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB14];
                    long[] a = banks.l[AB14];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H14.invokeExact(a[row]);
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB14];
                    long[] a = banks.l[AB14];
                    long[] b = banks.l[BB14];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H14.invokeExact(a[row], b[row]);
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB14];
                    int[] a = banks.i[AB14];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H14.invokeExact(a[row]);
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB14];
                    int[] a = banks.i[AB14];
                    int[] b = banks.i[BB14];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H14.invokeExact(a[row], b[row]);
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB14];
                    int[] a = banks.i[AB14];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB14];
                    long[] a = banks.l[AB14];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB14];
                    float[] a = banks.f[AB14];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB14];
                    long[] a = banks.m[AB14];
                    for (int row = 0; row < length; row++) {
                        out[row] = BigDecimal.valueOf(a[row], SC14).doubleValue();
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB14];
                    int[] a = banks.i[AB14];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB14];
                    double[] a = banks.d[AB14];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB14];
                    float[] a = banks.f[AB14];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB14];
                    long[] a = banks.m[AB14];
                    for (int row = 0; row < length; row++) {
                        out[row] = decToLong(a[row], SC14);
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB14];
                    long[] a = banks.l[AB14];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB14];
                    double[] a = banks.d[AB14];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB14];
                    float[] a = banks.f[AB14];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB14];
                    double[] a = banks.d[AB14];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H14.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB14];
                    long[] a = banks.l[AB14];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H14.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB14];
                    int[] a = banks.i[AB14];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H14.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void generalSparse14(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                generalSparseLoop14(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(14, ex);
            }
        }

        private static void generalSparseLoop14(Banks banks, int length, boolean[] gap) throws Throwable {
            boolean[] wrote = presentOf(OK14, OB14, banks);
            switch (K14) {
                case 1 -> {
                    double[] out = banks.d[OB14];
                    double[] a = banks.d[AB14];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS14, AK14, AB14, AP14, BK14, BB14, BP14, banks, row)) {
                            gap[14] = true;
                        } else {
                            out[row] = (double) H14.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB14];
                    double[] a = banks.d[AB14];
                    double[] b = banks.d[BB14];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS14, AK14, AB14, AP14, BK14, BB14, BP14, banks, row)) {
                            gap[14] = true;
                        } else {
                            out[row] = (double) H14.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB14];
                    long[] a = banks.l[AB14];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS14, AK14, AB14, AP14, BK14, BB14, BP14, banks, row)) {
                            gap[14] = true;
                        } else {
                            out[row] = (long) H14.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB14];
                    long[] a = banks.l[AB14];
                    long[] b = banks.l[BB14];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS14, AK14, AB14, AP14, BK14, BB14, BP14, banks, row)) {
                            gap[14] = true;
                        } else {
                            out[row] = (long) H14.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB14];
                    int[] a = banks.i[AB14];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS14, AK14, AB14, AP14, BK14, BB14, BP14, banks, row)) {
                            gap[14] = true;
                        } else {
                            out[row] = (int) H14.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB14];
                    int[] a = banks.i[AB14];
                    int[] b = banks.i[BB14];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS14, AK14, AB14, AP14, BK14, BB14, BP14, banks, row)) {
                            gap[14] = true;
                        } else {
                            out[row] = (int) H14.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB14];
                    int[] a = banks.i[AB14];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS14, AK14, AB14, AP14, BK14, BB14, BP14, banks, row)) {
                            gap[14] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB14];
                    long[] a = banks.l[AB14];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS14, AK14, AB14, AP14, BK14, BB14, BP14, banks, row)) {
                            gap[14] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB14];
                    float[] a = banks.f[AB14];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS14, AK14, AB14, AP14, BK14, BB14, BP14, banks, row)) {
                            gap[14] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB14];
                    long[] a = banks.m[AB14];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS14, AK14, AB14, AP14, BK14, BB14, BP14, banks, row)) {
                            gap[14] = true;
                        } else {
                            out[row] = BigDecimal.valueOf(a[row], SC14).doubleValue();
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB14];
                    int[] a = banks.i[AB14];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS14, AK14, AB14, AP14, BK14, BB14, BP14, banks, row)) {
                            gap[14] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB14];
                    double[] a = banks.d[AB14];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS14, AK14, AB14, AP14, BK14, BB14, BP14, banks, row)) {
                            gap[14] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB14];
                    float[] a = banks.f[AB14];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS14, AK14, AB14, AP14, BK14, BB14, BP14, banks, row)) {
                            gap[14] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB14];
                    long[] a = banks.m[AB14];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS14, AK14, AB14, AP14, BK14, BB14, BP14, banks, row)) {
                            gap[14] = true;
                        } else {
                            out[row] = decToLong(a[row], SC14);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB14];
                    long[] a = banks.l[AB14];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS14, AK14, AB14, AP14, BK14, BB14, BP14, banks, row)) {
                            gap[14] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB14];
                    double[] a = banks.d[AB14];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS14, AK14, AB14, AP14, BK14, BB14, BP14, banks, row)) {
                            gap[14] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB14];
                    float[] a = banks.f[AB14];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS14, AK14, AB14, AP14, BK14, BB14, BP14, banks, row)) {
                            gap[14] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB14];
                    double[] a = banks.d[AB14];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS14, AK14, AB14, AP14, BK14, BB14, BP14, banks, row)) {
                            gap[14] = true;
                        } else {
                            out[row] = (byte) (((boolean) H14.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB14];
                    long[] a = banks.l[AB14];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS14, AK14, AB14, AP14, BK14, BB14, BP14, banks, row)) {
                            gap[14] = true;
                        } else {
                            out[row] = (byte) (((boolean) H14.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB14];
                    int[] a = banks.i[AB14];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS14, AK14, AB14, AP14, BK14, BB14, BP14, banks, row)) {
                            gap[14] = true;
                        } else {
                            out[row] = (byte) (((boolean) H14.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void doubleDense15(Banks banks, int length) throws Throwable {
            try {
                doubleDenseLoop15(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(15, ex);
            }
        }

        private static void doubleDenseLoop15(Banks banks, int length) throws Throwable {
            double[] out = banks.d[OB15];
            double[] a = banks.d[AB15];
            if (K15 == 1) {
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H15.invokeExact(a[row]);
                }
            } else {
                double[] b = banks.d[BB15];
                for (int row = 0; row < length; row++) {
                    out[row] = (double) H15.invokeExact(a[row], b[row]);
                }
            }
        }



        private static void doubleSparse15(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                doubleSparseLoop15(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(15, ex);
            }
        }

        private static void doubleSparseLoop15(Banks banks, int length, boolean[] gap) throws Throwable {
            double[] out = banks.d[OB15];
            double[] a = banks.d[AB15];
            boolean[] wrote = banks.dp[OB15];
            long[] maskWords = MS15 >= 0 ? banks.maskW[MS15] : null;
            byte[] maskValues = MS15 >= 0 ? banks.maskV[MS15] : null;
            long[] wordsA = AP15 == 1 ? null : banks.dv[AB15];
            boolean[] bitsA = AP15 == 1 ? banks.dp[AB15] : null;
            if (K15 == 1) {
                for (int row = 0; row < length; row++) {
                    if (MS15 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[15] = true;
                        continue;
                    }
                    if (AP15 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[15] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[15] = true;
                        continue;
                    }
                    out[row] = (double) H15.invokeExact(a[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            } else {
                double[] b = banks.d[BB15];
                long[] wordsB = BP15 == 1 ? null : banks.dv[BB15];
                boolean[] bitsB = BP15 == 1 ? banks.dp[BB15] : null;
                for (int row = 0; row < length; row++) {
                    if (MS15 >= 0
                            && ((maskWords != null && !UserCallTemplates.valid(maskWords, row))
                                    || maskValues[row] != 1)) {
                        gap[15] = true;
                        continue;
                    }
                    if (AP15 == 1) {
                        if (bitsA != null && !bitsA[row]) {
                            gap[15] = true;
                            continue;
                        }
                    } else if (wordsA != null && !UserCallTemplates.valid(wordsA, row)) {
                        gap[15] = true;
                        continue;
                    }
                    if (BP15 == 1) {
                        if (bitsB != null && !bitsB[row]) {
                            gap[15] = true;
                            continue;
                        }
                    } else if (wordsB != null && !UserCallTemplates.valid(wordsB, row)) {
                        gap[15] = true;
                        continue;
                    }
                    out[row] = (double) H15.invokeExact(a[row], b[row]);
                    if (wrote != null) {
                        wrote[row] = true;
                    }
                }
            }
        }



        private static void generalDense15(Banks banks, int length) throws Throwable {
            try {
                generalDenseLoop15(banks, length);
            } catch (Exception ex) {
                throw new StepFailed(15, ex);
            }
        }

        private static void generalDenseLoop15(Banks banks, int length) throws Throwable {
            switch (K15) {
                case 1 -> {
                    double[] out = banks.d[OB15];
                    double[] a = banks.d[AB15];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H15.invokeExact(a[row]);
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB15];
                    double[] a = banks.d[AB15];
                    double[] b = banks.d[BB15];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) H15.invokeExact(a[row], b[row]);
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB15];
                    long[] a = banks.l[AB15];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H15.invokeExact(a[row]);
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB15];
                    long[] a = banks.l[AB15];
                    long[] b = banks.l[BB15];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) H15.invokeExact(a[row], b[row]);
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB15];
                    int[] a = banks.i[AB15];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H15.invokeExact(a[row]);
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB15];
                    int[] a = banks.i[AB15];
                    int[] b = banks.i[BB15];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) H15.invokeExact(a[row], b[row]);
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB15];
                    int[] a = banks.i[AB15];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB15];
                    long[] a = banks.l[AB15];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB15];
                    float[] a = banks.f[AB15];
                    for (int row = 0; row < length; row++) {
                        out[row] = (double) a[row];
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB15];
                    long[] a = banks.m[AB15];
                    for (int row = 0; row < length; row++) {
                        out[row] = BigDecimal.valueOf(a[row], SC15).doubleValue();
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB15];
                    int[] a = banks.i[AB15];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB15];
                    double[] a = banks.d[AB15];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB15];
                    float[] a = banks.f[AB15];
                    for (int row = 0; row < length; row++) {
                        out[row] = (long) a[row];
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB15];
                    long[] a = banks.m[AB15];
                    for (int row = 0; row < length; row++) {
                        out[row] = decToLong(a[row], SC15);
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB15];
                    long[] a = banks.l[AB15];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB15];
                    double[] a = banks.d[AB15];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB15];
                    float[] a = banks.f[AB15];
                    for (int row = 0; row < length; row++) {
                        out[row] = (int) a[row];
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB15];
                    double[] a = banks.d[AB15];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H15.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB15];
                    long[] a = banks.l[AB15];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H15.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB15];
                    int[] a = banks.i[AB15];
                    for (int row = 0; row < length; row++) {
                        out[row] = (byte) (((boolean) H15.invokeExact(a[row])) ? 1 : 0);
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }



        private static void generalSparse15(Banks banks, int length, boolean[] gap) throws Throwable {
            try {
                generalSparseLoop15(banks, length, gap);
            } catch (Exception ex) {
                throw new StepFailed(15, ex);
            }
        }

        private static void generalSparseLoop15(Banks banks, int length, boolean[] gap) throws Throwable {
            boolean[] wrote = presentOf(OK15, OB15, banks);
            switch (K15) {
                case 1 -> {
                    double[] out = banks.d[OB15];
                    double[] a = banks.d[AB15];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS15, AK15, AB15, AP15, BK15, BB15, BP15, banks, row)) {
                            gap[15] = true;
                        } else {
                            out[row] = (double) H15.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 2 -> {
                    double[] out = banks.d[OB15];
                    double[] a = banks.d[AB15];
                    double[] b = banks.d[BB15];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS15, AK15, AB15, AP15, BK15, BB15, BP15, banks, row)) {
                            gap[15] = true;
                        } else {
                            out[row] = (double) H15.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 3 -> {
                    long[] out = banks.l[OB15];
                    long[] a = banks.l[AB15];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS15, AK15, AB15, AP15, BK15, BB15, BP15, banks, row)) {
                            gap[15] = true;
                        } else {
                            out[row] = (long) H15.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 4 -> {
                    long[] out = banks.l[OB15];
                    long[] a = banks.l[AB15];
                    long[] b = banks.l[BB15];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS15, AK15, AB15, AP15, BK15, BB15, BP15, banks, row)) {
                            gap[15] = true;
                        } else {
                            out[row] = (long) H15.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 5 -> {
                    int[] out = banks.i[OB15];
                    int[] a = banks.i[AB15];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS15, AK15, AB15, AP15, BK15, BB15, BP15, banks, row)) {
                            gap[15] = true;
                        } else {
                            out[row] = (int) H15.invokeExact(a[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 6 -> {
                    int[] out = banks.i[OB15];
                    int[] a = banks.i[AB15];
                    int[] b = banks.i[BB15];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS15, AK15, AB15, AP15, BK15, BB15, BP15, banks, row)) {
                            gap[15] = true;
                        } else {
                            out[row] = (int) H15.invokeExact(a[row], b[row]);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 11 -> {
                    double[] out = banks.d[OB15];
                    int[] a = banks.i[AB15];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS15, AK15, AB15, AP15, BK15, BB15, BP15, banks, row)) {
                            gap[15] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 12 -> {
                    double[] out = banks.d[OB15];
                    long[] a = banks.l[AB15];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS15, AK15, AB15, AP15, BK15, BB15, BP15, banks, row)) {
                            gap[15] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 14 -> {
                    double[] out = banks.d[OB15];
                    float[] a = banks.f[AB15];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS15, AK15, AB15, AP15, BK15, BB15, BP15, banks, row)) {
                            gap[15] = true;
                        } else {
                            out[row] = (double) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 15 -> {
                    double[] out = banks.d[OB15];
                    long[] a = banks.m[AB15];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS15, AK15, AB15, AP15, BK15, BB15, BP15, banks, row)) {
                            gap[15] = true;
                        } else {
                            out[row] = BigDecimal.valueOf(a[row], SC15).doubleValue();
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 21 -> {
                    long[] out = banks.l[OB15];
                    int[] a = banks.i[AB15];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS15, AK15, AB15, AP15, BK15, BB15, BP15, banks, row)) {
                            gap[15] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 23 -> {
                    long[] out = banks.l[OB15];
                    double[] a = banks.d[AB15];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS15, AK15, AB15, AP15, BK15, BB15, BP15, banks, row)) {
                            gap[15] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 24 -> {
                    long[] out = banks.l[OB15];
                    float[] a = banks.f[AB15];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS15, AK15, AB15, AP15, BK15, BB15, BP15, banks, row)) {
                            gap[15] = true;
                        } else {
                            out[row] = (long) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 25 -> {
                    long[] out = banks.l[OB15];
                    long[] a = banks.m[AB15];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS15, AK15, AB15, AP15, BK15, BB15, BP15, banks, row)) {
                            gap[15] = true;
                        } else {
                            out[row] = decToLong(a[row], SC15);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 32 -> {
                    int[] out = banks.i[OB15];
                    long[] a = banks.l[AB15];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS15, AK15, AB15, AP15, BK15, BB15, BP15, banks, row)) {
                            gap[15] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 33 -> {
                    int[] out = banks.i[OB15];
                    double[] a = banks.d[AB15];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS15, AK15, AB15, AP15, BK15, BB15, BP15, banks, row)) {
                            gap[15] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 34 -> {
                    int[] out = banks.i[OB15];
                    float[] a = banks.f[AB15];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS15, AK15, AB15, AP15, BK15, BB15, BP15, banks, row)) {
                            gap[15] = true;
                        } else {
                            out[row] = (int) a[row];
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 7 -> {
                    byte[] out = banks.boolOut[OB15];
                    double[] a = banks.d[AB15];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS15, AK15, AB15, AP15, BK15, BB15, BP15, banks, row)) {
                            gap[15] = true;
                        } else {
                            out[row] = (byte) (((boolean) H15.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 8 -> {
                    byte[] out = banks.boolOut[OB15];
                    long[] a = banks.l[AB15];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS15, AK15, AB15, AP15, BK15, BB15, BP15, banks, row)) {
                            gap[15] = true;
                        } else {
                            out[row] = (byte) (((boolean) H15.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                case 9 -> {
                    byte[] out = banks.boolOut[OB15];
                    int[] a = banks.i[AB15];
                    for (int row = 0; row < length; row++) {
                        if (!fire(MS15, AK15, AB15, AP15, BK15, BB15, BP15, banks, row)) {
                            gap[15] = true;
                        } else {
                            out[row] = (byte) (((boolean) H15.invokeExact(a[row])) ? 1 : 0);
                            if (wrote != null) {
                                wrote[row] = true;
                            }
                        }
                    }
                }
                default -> throw new IllegalStateException("fused user step");
            }
        }


    }
}
