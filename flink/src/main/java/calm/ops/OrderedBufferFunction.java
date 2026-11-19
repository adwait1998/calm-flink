package calm.ops;

import calm.model.RawPoint;
import calm.model.Window;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Per-series ordered buffer (paper §3.2 on Flink): keeps points in keyed MapState
 * (Flink has no OrderedListState, so it sorts on emit) and emits grid-aligned windows from
 * event-time timers (D-18).
 *
 * <p>Window k starts at {@code s = k * stride} (k >= 1: the window at t=0 has no context).
 * Its timer fires once the watermark passes {@code s + horizon - 1}, i.e. once every point
 * the window scores has arrived. It then emits context = points in
 * {@code [max(0, s - context), s)} and actual = points in {@code [s, s + horizon)},
 * gap-filling anything missing. The last window of a series is trimmed to the last point
 * that arrived.
 *
 * <p>A point whose timestamp lies before the next window start arrived after the window
 * that needed it fired: it goes to {@link #LATE} and is kept only as context for later windows.
 */
public class OrderedBufferFunction extends KeyedProcessFunction<String, RawPoint, Window> {
    public static final OutputTag<RawPoint> LATE = new OutputTag<RawPoint>("late") {};

    private final int contextLen;
    private final int horizon;
    private final int stride;
    private final long interval;

    private transient MapState<Long, Double> points;
    private transient ValueState<Long> nextStart;
    private transient ValueState<Boolean> emittedAny;
    private transient ValueState<String> runId;
    private transient Counter lateCounter;
    private transient Counter duplicateCounter;
    private transient Counter windowCounter;
    private transient Counter filledCounter;

    public OrderedBufferFunction(int contextLen, int horizon, int stride, long interval) {
        if (stride <= 0 || stride > horizon) {
            throw new IllegalArgumentException("need 0 < stride <= horizon");
        }
        this.contextLen = contextLen;
        this.horizon = horizon;
        this.stride = stride;
        this.interval = interval;
    }

    @Override
    public void open(OpenContext openContext) {
        points = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("points", Types.LONG, Types.DOUBLE));
        nextStart = getRuntimeContext().getState(new ValueStateDescriptor<>("nextStart", Types.LONG));
        emittedAny = getRuntimeContext().getState(new ValueStateDescriptor<>("emittedAny", Types.BOOLEAN));
        runId = getRuntimeContext().getState(new ValueStateDescriptor<>("runId", Types.STRING));
        lateCounter = getRuntimeContext().getMetricGroup().counter("late_points");
        duplicateCounter = getRuntimeContext().getMetricGroup().counter("duplicate_points");
        windowCounter = getRuntimeContext().getMetricGroup().counter("windows_emitted");
        filledCounter = getRuntimeContext().getMetricGroup().counter("gaps_filled");
    }

    private long timerFor(long start) {
        return start + horizon * interval - 1;
    }

    @Override
    public void processElement(RawPoint p, Context ctx, Collector<Window> out) throws Exception {
        if (runId.value() == null) {
            runId.update(p.runId);
        }
        Long next = nextStart.value();
        if (Boolean.TRUE.equals(emittedAny.value()) && next != null && p.ts < next) {
            lateCounter.inc();
            ctx.output(LATE, p);
            if (p.ts >= next - (long) contextLen * interval) {
                points.put(p.ts, p.value);      // still useful as context for later windows
            }
            return;
        }
        if (points.contains(p.ts)) {
            duplicateCounter.inc();             // last write wins
        }
        points.put(p.ts, p.value);
        if (next == null) {
            long first = (long) stride * interval;
            nextStart.update(first);
            ctx.timerService().registerEventTimeTimer(timerFor(first));
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<Window> out) throws Exception {
        Long sBoxed = nextStart.value();
        if (sBoxed == null || timestamp != timerFor(sBoxed)) {
            return;                             // stale timer
        }
        long s = sBoxed;
        long ctxStart = Math.max(0L, s - (long) contextLen * interval);
        long end = s + (long) horizon * interval;   // exclusive

        TreeMap<Long, Double> inRange = new TreeMap<>();
        boolean beyond = false;
        for (Map.Entry<Long, Double> e : points.entries()) {
            long t = e.getKey();
            if (t >= ctxStart && t < end) {
                inRange.put(t, e.getValue());
            } else if (t >= end) {
                beyond = true;
            }
        }
        Long lastTs = inRange.isEmpty() ? null : inRange.lastKey();
        if (lastTs == null || lastTs < s) {
            if (beyond) {
                advance(s, ctx);                // empty segment mid-series: skip it
            } else {
                clearAll();                     // the series has ended
            }
            return;
        }
        int nCtx = (int) ((s - ctxStart) / interval);
        int nAct = beyond ? horizon : (int) ((lastTs - s) / interval) + 1;
        double[] vals = new double[nCtx + nAct];
        boolean[] present = new boolean[nCtx + nAct];
        for (int i = 0; i < vals.length; i++) {
            Double v = inRange.get(ctxStart + i * interval);
            if (v != null) {
                vals[i] = v;
                present[i] = true;
            }
        }
        int filled = GapFill.fill(vals, present);
        filledCounter.inc(filled);
        double[] context = new double[nCtx];
        double[] actual = new double[nAct];
        System.arraycopy(vals, 0, context, 0, nCtx);
        System.arraycopy(vals, nCtx, actual, 0, nAct);
        out.collect(new Window(runId.value(), ctx.getCurrentKey(), s, interval, context, actual, filled));
        windowCounter.inc();
        emittedAny.update(true);
        advance(s, ctx);
    }

    private void advance(long s, OnTimerContext ctx) throws Exception {
        long next = s + (long) stride * interval;
        nextStart.update(next);
        ctx.timerService().registerEventTimeTimer(timerFor(next));
        long keepFrom = next - (long) contextLen * interval;
        List<Long> drop = new ArrayList<>();
        for (Long t : points.keys()) {
            if (t < keepFrom) {
                drop.add(t);
            }
        }
        for (Long t : drop) {
            points.remove(t);
        }
    }

    private void clearAll() {
        points.clear();
        nextStart.clear();
        emittedAny.clear();
    }
}
