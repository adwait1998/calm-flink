package calm.model;

/** The judge's answer for one flagged point, as written to judge.verdicts and calm.verdicts. */
public class Verdict {
    public static final String KEEP = "KEEP";
    public static final String REMOVE = "REMOVE";

    public String runId;
    public String seriesId;
    public long ts;
    public double actual;
    public double predicted;
    public double lo;
    public double hi;
    public double score;
    public String modelVersion;
    public String decision;
    public double confidence;
    public String reasoning;
    public boolean cacheHit;
    public boolean parseFailed;
    public boolean budgetExhausted;
    public boolean judgeFailed;
    public boolean refused;
    public int beforeCount;
    public int afterCount;
    public String judgeModel;
    public String promptVersion;
    public long inputTokens;
    public long outputTokens;
    public double usd;
    public long latencyMs;
    public String error;

    public Verdict() {}

    /** A verdict for a request the judge never answered: REMOVE, as for an exhausted budget. */
    public static Verdict failed(JudgeRequest r, String error) {
        Verdict v = base(r);
        v.decision = REMOVE;
        v.confidence = 0.0;
        v.reasoning = "";
        v.judgeFailed = true;
        v.error = error == null ? "" : error.substring(0, Math.min(300, error.length()));
        return v;
    }

    public static Verdict base(JudgeRequest r) {
        Verdict v = new Verdict();
        v.runId = r.runId;
        v.seriesId = r.seriesId;
        v.ts = r.ts;
        v.actual = r.actual;
        v.predicted = r.predicted;
        v.lo = r.lo;
        v.hi = r.hi;
        v.score = r.score;
        v.modelVersion = r.modelVersion;
        v.beforeCount = r.before == null ? 0 : r.before.length;
        v.afterCount = r.after == null ? 0 : r.after.length;
        return v;
    }

    public boolean keep() {
        return KEEP.equals(decision);
    }
}
