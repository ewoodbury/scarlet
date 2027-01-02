package userfunctions;

/** C6 chain functions for assignment 1629: numeric stages and a boolean predicate. */
public final class LambdaPredicateFixtures1629 {
    private LambdaPredicateFixtures1629() {}

    public static double f1(double value) {
        return value + 1.0;
    }

    public static double f2(double value) {
        return value * 1.01;
    }

    public static double f3(double value) {
        return value - 2.0;
    }

    public static double fall(double value) {
        return (value + 1.0) * 1.01 - 2.0;
    }

    public static boolean positive(double value) {
        return value > 10.0;
    }

    public static boolean boom(double value) {
        throw new IllegalStateException("predicate boom");
    }
}
