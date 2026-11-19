package calm.ops;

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
 * (paper §3.3). Failed forecasts go to {@link #FAILED}.
 */
public class AnomalyScoreFunction extends ProcessFunction<ForecastedWindow, ScoredPoint> {
    public static final OutputTag<ForecastedWindow> FAILED = new OutputTag<ForecastedWindow>("forecast-failed") {};

    private final int stride;
    private transient Counter scored;
    private transient Counter anomalies;

    public AnomalyScoreFunction(int stride) {
        this.stride = stride;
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
            }
            out.collect(p);
        }
    }
}
