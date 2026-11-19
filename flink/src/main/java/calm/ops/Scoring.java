package calm.ops;

/**
 * IQR band and anomaly score. Must stay operation-for-operation identical to
 * bench/calm_bench/scoring.py (interp band, continuous score) so the pipeline reproduces
 * Phase 0 exactly (D-03, D-13). The Phase 1 scorer checks the two agree.
 */
public final class Scoring {
    public static final double K = 1.5;
    public static final double IQR_FLOOR = 1e-6;

    private Scoring() {}

    /** {lo, hi, iqr} with Q1 = (q20+q30)/2, Q3 = (q70+q80)/2. */
    public static double[] band(double q20, double q30, double q70, double q80) {
        double q1 = (q20 + q30) / 2.0;
        double q3 = (q70 + q80) / 2.0;
        double iqr = Math.max(q3 - q1, 0.0);
        return new double[] {q1 - K * iqr, q3 + K * iqr, iqr};
    }

    /** Distance outside the band in IQR units; 0 inside. */
    public static double score(double x, double lo, double hi, double iqr) {
        double dist = Math.max(Math.max(lo - x, x - hi), 0.0);
        return dist / Math.max(iqr, IQR_FLOOR);
    }

    public static boolean isAnomaly(double x, double lo, double hi) {
        return x < lo || x > hi;
    }
}
