package calm.ops;

import calm.model.CleanPoint;
import calm.model.Verdict;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * KEEP/REMOVE routing (paper §3.5). The verdict itself passes through (to judge.verdicts and
 * calm.verdicts). {@link #KEEP}: the point with its actual value, for fine-tuning (Phase 3).
 * {@link #CLEANED}: the point's value for the cleaned stream: actual for KEEP, the forecast for
 * REMOVE.
 */
public class RouteVerdictFunction extends ProcessFunction<Verdict, Verdict> {
    public static final OutputTag<CleanPoint> KEEP = new OutputTag<CleanPoint>("keep") {};
    public static final OutputTag<CleanPoint> CLEANED = new OutputTag<CleanPoint>("cleaned") {};

    @Override
    public void processElement(Verdict v, Context ctx, Collector<Verdict> out) {
        if (v.keep()) {
            CleanPoint p = new CleanPoint(v.runId, v.seriesId, v.ts, v.actual, false);
            ctx.output(KEEP, p);
            ctx.output(CLEANED, p);
        } else {
            ctx.output(CLEANED, new CleanPoint(v.runId, v.seriesId, v.ts, v.predicted, true));
        }
        out.collect(v);
    }
}
