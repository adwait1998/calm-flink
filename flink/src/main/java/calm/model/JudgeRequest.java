package calm.model;

/** Body of POST /judge (judge/calm_judge/app.py JudgeRequest). */
public class JudgeRequest {
    public String runId;
    public String seriesId;
    public long ts;
    public double actual;
    public double predicted;
    public double lo;
    public double hi;
    public double score;
    public double[] before;
    public double[] after;
    public String modelVersion;
    /** Event-time bookkeeping only: which window scored the point. */
    public long windowStart;

    public JudgeRequest() {}

    public static JudgeRequest of(AnomalyCandidate c) {
        JudgeRequest r = new JudgeRequest();
        r.runId = c.runId;
        r.seriesId = c.seriesId;
        r.ts = c.ts;
        r.actual = c.actual;
        r.predicted = c.predicted;
        r.lo = c.lo;
        r.hi = c.hi;
        r.score = c.score;
        r.before = c.before;
        r.after = c.after;
        r.modelVersion = c.modelVersion;
        r.windowStart = c.windowStart;
        return r;
    }
}
