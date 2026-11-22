package calm.ops;

import calm.model.FinetuneBatch;
import calm.model.ScoredPoint;
import calm.model.Verdict;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

/**
 * Batching for fine-tuning (paper §3.6, D-26). Input 1: every scored point. Input 2: every
 * verdict. The cleaned stream is the scored stream with each REMOVE point replaced by its forecast
 * (paper §3.5); KEEP points and unflagged points keep their actual value.
 *
 * <ul>
 *   <li>{@code window} (default): a batch is the N cleaned points ending at a KEEP point. Batches
 *       do not overlap: the next one must end at least N points after the last.</li>
 *   <li>{@code strict}: a batch is N consecutive points that were all flagged and all KEPT (the
 *       paper's literal "contiguous segment" of KEEP data).</li>
 * </ul>
 *
 * <p>Deterministic whatever order the inputs arrive in: a KEEP point at ts is only considered
 * once the watermark passes the end of the window holding {@code ts + need}, when every verdict for
 * a flagged point up to ts has been released by {@link DelayedJudgeFunction} (it emits before
 * forwarding that watermark, and the async judge keeps the order of records and watermarks) and
 * every scored point up to ts has arrived. Candidates are then taken in timestamp order. A batch
 * whose span lacks a point (a failed forecast window) is skipped and counted.
 */
public class FinetuneBatchFunction extends KeyedCoProcessFunction<String, ScoredPoint, Verdict, FinetuneBatch> {
    public static final String WINDOW = "window";
    public static final String STRICT = "strict";

    private final String mode;
    private final int n;
    private final int need;
    private final int horizon;
    private final int stride;
    private final long interval;

    private transient MapState<Long, Double> actual;      // ts -> actual value of every scored point
    private transient MapState<Long, Boolean> flagged;    // ts -> true for flagged points
    private transient MapState<Long, String> versionAt;   // ts -> model version that scored it
    private transient MapState<Long, Double> forecast;    // ts -> point forecast, flagged points only
    private transient MapState<Long, Boolean> decision;   // ts -> true = KEEP, false = REMOVE
    private transient MapState<Long, Boolean> candidates; // KEEP ts waiting for their release time
    private transient ValueState<Long> lastEnd;
    private transient ValueState<String> runId;
    private transient Counter emitted;
    private transient Counter skipped;

    public FinetuneBatchFunction(String mode, int n, int need, int horizon, int stride, long interval) {
        if (!WINDOW.equals(mode) && !STRICT.equals(mode)) {
            throw new IllegalArgumentException("batch mode must be window or strict: " + mode);
        }
        if (n < 1) {
            throw new IllegalArgumentException("batch size must be positive");
        }
        this.mode = mode;
        this.n = n;
        this.need = need;
        this.horizon = horizon;
        this.stride = stride;
        this.interval = interval;
    }

    @Override
    public void open(OpenContext openContext) {
        actual = getRuntimeContext().getMapState(new MapStateDescriptor<>("actual", Types.LONG, Types.DOUBLE));
        flagged = getRuntimeContext().getMapState(new MapStateDescriptor<>("flagged", Types.LONG, Types.BOOLEAN));
        versionAt = getRuntimeContext().getMapState(new MapStateDescriptor<>("version", Types.LONG, Types.STRING));
        forecast = getRuntimeContext().getMapState(new MapStateDescriptor<>("forecast", Types.LONG, Types.DOUBLE));
        decision = getRuntimeContext().getMapState(new MapStateDescriptor<>("decision", Types.LONG, Types.BOOLEAN));
        candidates = getRuntimeContext().getMapState(new MapStateDescriptor<>("candidates", Types.LONG, Types.BOOLEAN));
        lastEnd = getRuntimeContext().getState(new ValueStateDescriptor<>("lastEnd", Types.LONG));
        runId = getRuntimeContext().getState(new ValueStateDescriptor<>("runId", Types.STRING));
        emitted = getRuntimeContext().getMetricGroup().counter("finetune_batches");
        skipped = getRuntimeContext().getMetricGroup().counter("finetune_batches_skipped");
    }

    /** End of the scoring window that holds ts (D-18 grid; OrderedBufferFunction's timer). */
    long windowFires(long ts) {
        long span = (long) stride * interval;
        return Math.floorDiv(ts, span) * span + (long) horizon * interval - 1;
    }

    /** Watermark at which every verdict and point up to ts is known (see class comment). */
    long releaseTime(long ts) {
        return windowFires(ts + (long) need * interval);
    }

    @Override
    public void processElement1(ScoredPoint p, Context ctx, Collector<FinetuneBatch> out) throws Exception {
        if (runId.value() == null) {
            runId.update(p.runId);
        }
        Long last = lastEnd.value();
        if (last != null && p.ts <= last) {
            return;                       // before the last batch: can never be used again
        }
        actual.put(p.ts, p.actual);
        versionAt.put(p.ts, p.modelVersion == null ? "" : p.modelVersion);
        if (p.isAnomaly) {
            flagged.put(p.ts, true);
        }
        if (Math.floorMod(p.ts, (long) stride * interval) == 0) {
            ctx.timerService().registerEventTimeTimer(windowFires(p.ts));   // periodic pruning
        }
    }

    @Override
    public void processElement2(Verdict v, Context ctx, Collector<FinetuneBatch> out) throws Exception {
        if (runId.value() == null) {
            runId.update(v.runId);
        }
        Long last = lastEnd.value();
        if (last != null && v.ts <= last) {
            return;
        }
        boolean keep = v.keep();
        decision.put(v.ts, keep);
        forecast.put(v.ts, v.predicted);
        if (keep) {
            candidates.put(v.ts, true);
            ctx.timerService().registerEventTimeTimer(releaseTime(v.ts));
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<FinetuneBatch> out) throws Exception {
        List<Long> ready = new ArrayList<>();
        for (Long ts : candidates.keys()) {
            if (releaseTime(ts) <= timestamp) {
                ready.add(ts);
            }
        }
        Collections.sort(ready);
        for (long k : ready) {
            candidates.remove(k);
            if (WINDOW.equals(mode)) {
                tryWindow(k, ctx.getCurrentKey(), out);
            } else {
                tryStrict(k, ctx.getCurrentKey(), out);
            }
        }
        prune(timestamp);
    }

    private long minStart() throws Exception {
        Long last = lastEnd.value();
        return last == null ? Long.MIN_VALUE : last + interval;
    }

    private void tryWindow(long end, String seriesId, Collector<FinetuneBatch> out) throws Exception {
        long start = end - (long) (n - 1) * interval;
        if (start < minStart() || start < firstScored()) {
            return;                       // overlaps the previous batch, or not enough history yet
        }
        double[] values = new double[n];
        int nFlagged = 0, nKeep = 0, nReplaced = 0;
        for (int i = 0; i < n; i++) {
            long t = start + (long) i * interval;
            Double a = actual.get(t);
            if (a == null) {
                skipped.inc();            // a gap inside the span (a failed forecast window)
                return;
            }
            double value = a;
            if (Boolean.TRUE.equals(flagged.get(t))) {
                nFlagged++;
                Boolean keep = decision.get(t);
                if (keep == null) {
                    skipped.inc();        // should not happen once released
                    return;
                }
                if (keep) {
                    nKeep++;
                } else {
                    Double f = forecast.get(t);
                    value = f == null || !Double.isFinite(f) ? a : f;
                    nReplaced++;
                }
            }
            values[i] = value;
        }
        emit(seriesId, start, end, values, nFlagged, nKeep, nReplaced, out);
    }

    private void tryStrict(long k, String seriesId, Collector<FinetuneBatch> out) throws Exception {
        // the run of consecutive KEEP points ending at k, if it is exactly n long so far
        long start = k - (long) (n - 1) * interval;
        if (start < minStart() || start < firstScored()) {
            return;
        }
        double[] values = new double[n];
        for (int i = 0; i < n; i++) {
            long t = start + (long) i * interval;
            Boolean keep = decision.get(t);
            Double a = actual.get(t);
            if (keep == null || !keep || a == null) {
                return;
            }
            values[i] = a;
        }
        emit(seriesId, start, k, values, n, n, 0, out);
    }

    private long firstScored() {
        return (long) stride * interval;   // OrderedBufferFunction's first window starts here
    }

    private void emit(String seriesId, long start, long end, double[] values, int nFlagged, int nKeep,
                      int nReplaced, Collector<FinetuneBatch> out) throws Exception {
        FinetuneBatch b = new FinetuneBatch();
        b.runId = runId.value();
        b.seriesId = seriesId;
        b.batchId = FinetuneBatch.id(b.runId, seriesId, end);
        b.mode = mode;
        b.startTs = start;
        b.endTs = end;
        b.interval = interval;
        b.values = values;
        b.flagged = nFlagged;
        b.keep = nKeep;
        b.replaced = nReplaced;
        String v = versionAt.get(end);
        b.modelVersion = v == null ? "" : v;
        lastEnd.update(end);
        emitted.inc();
        out.collect(b);
    }

    /** Drop what no future batch can use: everything up to the last batch's end, and points too
     *  old to fall inside a batch that ends at a KEEP point not yet released. */
    private void prune(long watermark) throws Exception {
        Long last = lastEnd.value();
        long horizonBack = (long) (n + need + horizon + 2 * stride) * interval;
        long keepFrom = watermark == Long.MAX_VALUE ? Long.MAX_VALUE : watermark - horizonBack;
        if (last != null) {
            keepFrom = Math.max(keepFrom, last + interval);
        }
        for (MapState<Long, ?> m : List.<MapState<Long, ?>>of(actual, flagged, versionAt, forecast, decision)) {
            Iterator<? extends Map.Entry<Long, ?>> it = m.iterator();
            while (it.hasNext()) {
                if (it.next().getKey() < keepFrom) {
                    it.remove();
                }
            }
        }
    }
}
