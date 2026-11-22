package calm.model;

/**
 * A forecasting window on the grid (D-18): context = the points before {@code start},
 * actual = the points from {@code start} on. Timestamps are implied:
 * context[i] is at {@code start - (context.length - i) * interval}, actual[i] at
 * {@code start + i * interval}.
 */
public class Window {
    public String runId;
    public String seriesId;
    public long start;
    public long interval;
    public double[] context;
    public double[] actual;
    /** Points that were missing and gap-filled (context + actual). */
    public int filled;
    /** Latest model version Flink has seen on model.versions for this series (Phase 3), or null. */
    public String modelHint;

    public Window() {}

    public Window(String runId, String seriesId, long start, long interval,
                  double[] context, double[] actual, int filled) {
        this.runId = runId;
        this.seriesId = seriesId;
        this.start = start;
        this.interval = interval;
        this.context = context;
        this.actual = actual;
        this.filled = filled;
    }

    public long tsOfActual(int i) {
        return start + i * interval;
    }
}
