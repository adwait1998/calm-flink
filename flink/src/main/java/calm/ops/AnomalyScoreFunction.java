package calm.ops;

import calm.model.AnomalyCandidate;
import calm.model.ForecastedWindow;
import calm.model.ScoredPoint;
import calm.model.Window;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * Scores the first {@code stride} actual points of each window against its forecast band
 * (paper §3.3). Failed forecasts go to {@link #FAILED}. With {@code judgeContext > 0}, every
 * flagged point also goes to {@link #CANDIDATES} with up to {@code judgeContext} points before
 * it (from this window's context and actual values) and the points after it that this window
 * already holds; {@link DelayedJudgeFunction} completes the rest.
 */
public class AnomalyScoreFunction extends ProcessFunction<ForecastedWindow, ScoredPoint> {
    public static final OutputTag<ForecastedWindow> FAILED = new OutputTag<ForecastedWindow>("forecast-failed") {};
    public static final OutputTag<AnomalyCandidate> CANDIDATES = new OutputTag<AnomalyCandidate>("anomaly-candidates") {};

    private final int stride;
    private final int judgeContext;
    private transient Counter scored;
    private transient Counter anomalies;

    public AnomalyScoreFunction(int stride) {
        this(stride, 0);
    }

    public AnomalyScoreFunction(int stride, int judgeContext) {
        this.stride = stride;
        this.judgeContext = judgeContext;
    }

    @Override
    public void open(OpenContext openContext) {
        scored = getRuntimeContext().getMetricGroup().counter("points_scored");
        anomalies = getRuntimeContext().getMetricGroup().counter("anomalies");
    }

    @Override
    public void processElement(ForecastedWindow f, Context ctx, Collector<ScoredPoint> out) {
        if (f.failed) {
            ctx.output(FAILED, f);
            return;
        }
        Window w = f.window;
        int n = Math.min(stride, w.actual.length);
        for (int i = 0; i < n; i++) {
            double[] b = Scoring.band(f.q20[i], f.q30[i], f.q70[i], f.q80[i]);
            ScoredPoint p = new ScoredPoint();
            p.runId = w.runId;
            p.seriesId = w.seriesId;
            p.ts = w.tsOfActual(i);
            p.actual = w.actual[i];
            p.point = f.point != null && f.point.length > i ? f.point[i] : Double.NaN;
            p.q20 = f.q20[i];
            p.q30 = f.q30[i];
            p.q70 = f.q70[i];
            p.q80 = f.q80[i];
            p.lo = b[0];
            p.hi = b[1];
            p.score = Scoring.score(p.actual, b[0], b[1], b[2]);
            p.isAnomaly = Scoring.isAnomaly(p.actual, b[0], b[1]);
            p.modelVersion = f.modelVersion;
            p.windowStart = w.start;
            scored.inc();
            if (p.isAnomaly) {
                anomalies.inc();
                if (judgeContext > 0) {
                    ctx.output(CANDIDATES, candidate(f, i, p));
                }
            }
            out.collect(p);
        }
    }

    AnomalyCandidate candidate(ForecastedWindow f, int i, ScoredPoint p) {
        Window w = f.window;
        AnomalyCandidate c = new AnomalyCandidate();
        c.runId = p.runId;
        c.seriesId = p.seriesId;
        c.ts = p.ts;
        c.interval = w.interval;
        c.actual = p.actual;
        // TimesFM's point forecast; the band's middle if the server sent none
        c.predicted = Double.isFinite(p.point) ? p.point : (p.q30 + p.q70) / 2;
        c.lo = p.lo;
        c.hi = p.hi;
        c.score = p.score;
        c.modelVersion = p.modelVersion;
        c.windowStart = w.start;
        int pos = w.context.length + i;                       // index in context ++ actual
        int from = Math.max(0, pos - judgeContext);
        c.before = new double[pos - from];
        for (int k = from; k < pos; k++) {
            c.before[k - from] = k < w.context.length ? w.context[k] : w.actual[k - w.context.length];
        }
        int nAfter = Math.min(judgeContext, w.actual.length - 1 - i);
        c.after = new double[Math.max(0, nAfter)];
        System.arraycopy(w.actual, i + 1, c.after, 0, c.after.length);
        return c;
    }
}
