package calm.model;

/**
 * A flagged point waiting for its LLM judgment (paper §3.4). {@code before} comes from the
 * window that scored it (its context and earlier actual points), so it is always complete;
 * {@code after} holds the following points available so far, in order, and grows as later
 * windows arrive (see {@link calm.ops.DelayedJudgeFunction}).
 */
public class AnomalyCandidate {
    public String runId;
    public String seriesId;
    public long ts;
    public long interval;
    public double actual;
    public double predicted;
    public double lo;
    public double hi;
    public double score;
    public String modelVersion;
    public long windowStart;
    public double[] before;
    public double[] after;

    public AnomalyCandidate() {}

    /** Timestamp of the last after-point held, or ts if none. */
    public long lastAfterTs() {
        return ts + (long) after.length * interval;
    }
}
