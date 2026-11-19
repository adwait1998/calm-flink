package calm.model;

/** One scored point, written to `anomaly.scores`. */
public class ScoredPoint {
    public String runId;
    public String seriesId;
    public long ts;
    public double actual;
    public double point;
    public double q20;
    public double q30;
    public double q70;
    public double q80;
    public double lo;
    public double hi;
    public double score;
    public boolean isAnomaly;
    public String modelVersion;
    public long windowStart;

    public ScoredPoint() {}
}
