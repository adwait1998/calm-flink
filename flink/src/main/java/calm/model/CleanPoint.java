package calm.model;

/**
 * A judged point after routing (paper §3.5): KEEP keeps the actual value (and feeds
 * fine-tuning in Phase 3); REMOVE replaces it with the forecast.
 */
public class CleanPoint {
    public String runId;
    public String seriesId;
    public long ts;
    public double value;
    public boolean replaced;

    public CleanPoint() {}

    public CleanPoint(String runId, String seriesId, long ts, double value, boolean replaced) {
        this.runId = runId;
        this.seriesId = seriesId;
        this.ts = ts;
        this.value = value;
        this.replaced = replaced;
    }
}
