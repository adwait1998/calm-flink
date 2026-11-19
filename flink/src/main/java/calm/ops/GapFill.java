package calm.ops;

/**
 * Fills missing points in a window (D-09): linear interpolation between present
 * neighbours; leading gaps take the first present value, trailing gaps the last.
 */
public final class GapFill {
    private GapFill() {}

    /** Fills {@code values} in place where {@code present[i]} is false. Returns the count filled. */
    public static int fill(double[] values, boolean[] present) {
        if (values.length != present.length) {
            throw new IllegalArgumentException("length mismatch");
        }
        int n = values.length;
        int first = -1;
        int last = -1;
        for (int i = 0; i < n; i++) {
            if (present[i]) {
                if (first < 0) first = i;
                last = i;
            }
        }
        if (first < 0) {
            throw new IllegalArgumentException("window has no present points");
        }
        int filled = 0;
        for (int i = 0; i < first; i++) {
            values[i] = values[first];
            filled++;
        }
        for (int i = last + 1; i < n; i++) {
            values[i] = values[last];
            filled++;
        }
        int prev = first;
        for (int i = first + 1; i <= last; i++) {
            if (present[i]) {
                if (i - prev > 1) {
                    double a = values[prev];
                    double b = values[i];
                    for (int j = prev + 1; j < i; j++) {
                        values[j] = a + (b - a) * (j - prev) / (double) (i - prev);
                        filled++;
                    }
                }
                prev = i;
            }
        }
        return filled;
    }
}
