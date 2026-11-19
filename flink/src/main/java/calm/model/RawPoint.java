package calm.model;

/** One observation from `ts.raw`. Public fields + no-arg constructor = Flink POJO. */
public class RawPoint {
    public String runId;
    public String seriesId;
    public long ts;
    public double value;
    public long seq;
    /** End-of-stream marker: carries a far-future ts so watermarks reach "infinity" (D-12). */
    public boolean eos;

    public RawPoint() {}

    public RawPoint(String runId, String seriesId, long ts, double value, long seq) {
        this.runId = runId;
        this.seriesId = seriesId;
        this.ts = ts;
        this.value = value;
        this.seq = seq;
    }

    @Override
    public String toString() {
        return "RawPoint{" + seriesId + "@" + ts + "=" + value + (eos ? ",eos" : "") + "}";
    }
}
