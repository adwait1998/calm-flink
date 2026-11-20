package calm.ops;

import calm.model.AnomalyCandidate;
import calm.model.JudgeRequest;
import calm.model.ScoredPoint;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

/**
 * Delayed judgment (paper §3.4): a flagged point is sent to the LLM judge only once it has
 * {@code need} points after it, or once they can no longer arrive.
 *
 * <p>Input 1: candidates from {@link AnomalyScoreFunction#CANDIDATES}, already holding their
 * points before and the points after them that their own window contains. Input 2: every scored
 * point, used to supply after-points from the next window. Only the first {@code need} points of
 * each window can ever be needed for that, so only those are kept ({@code heads}).
 *
 * <p>Paths: (1) the window already holds {@code need} after-points: emit at once; (2) the rest
 * arrives with the next window (before or after the candidate: the async forecast operator can
 * reorder windows): emit when complete; (3) otherwise an event-time timer at the end of the
 * window that holds {@code ts + need * interval} fires. Watermarks pass the async operator only
 * after every window before them, so when that timer fires everything that could still arrive
 * has arrived, and the candidate goes out with what it has (end of stream, or a window whose
 * forecast failed). Watermark MAX at end of stream fires every remaining timer.
 */
public class DelayedJudgeFunction extends KeyedCoProcessFunction<String, AnomalyCandidate, ScoredPoint, JudgeRequest> {
    private final int need;
    private final int horizon;
    private final int stride;
    private final long interval;

    private transient MapState<Long, AnomalyCandidate> pending;   // ts -> candidate
    private transient MapState<Long, Double> heads;               // ts -> actual, first `need` points of each window
    private transient Counter immediate;
    private transient Counter completedLater;
    private transient Counter partial;

    public DelayedJudgeFunction(int need, int horizon, int stride, long interval) {
        if (need <= 0 || need > stride) {
            throw new IllegalArgumentException("need 0 < context points <= stride");
        }
        this.need = need;
        this.horizon = horizon;
        this.stride = stride;
        this.interval = interval;
    }

    @Override
    public void open(OpenContext openContext) {
        pending = getRuntimeContext().getMapState(new MapStateDescriptor<>("pending", Types.LONG,
                TypeInformation.of(AnomalyCandidate.class)));
        heads = getRuntimeContext().getMapState(new MapStateDescriptor<>("heads", Types.LONG, Types.DOUBLE));
        immediate = getRuntimeContext().getMetricGroup().counter("judge_immediate");
        completedLater = getRuntimeContext().getMetricGroup().counter("judge_completed_later");
        partial = getRuntimeContext().getMetricGroup().counter("judge_partial_context");
    }

    /** Start of the scoring window (D-18 grid) that holds ts. */
    long windowStart(long ts) {
        long span = (long) stride * interval;
        return Math.floorDiv(ts, span) * span;
    }

    /** The ordered buffer emits a window when the watermark passes this (OrderedBufferFunction). */
    long windowFires(long ts) {
        return windowStart(ts) + (long) horizon * interval - 1;
    }

    long deadline(AnomalyCandidate c) {
        return windowFires(c.ts + (long) need * interval);
    }

    boolean isHead(long ts) {
        return (ts - windowStart(ts)) / interval < need;
    }

    @Override
    public void processElement1(AnomalyCandidate c, Context ctx, Collector<JudgeRequest> out) throws Exception {
        if (c.after.length >= need) {
            immediate.inc();
            out.collect(JudgeRequest.of(c));
            return;
        }
        extend(c);
        if (c.after.length >= need) {
            completedLater.inc();
            out.collect(JudgeRequest.of(c));
            return;
        }
        pending.put(c.ts, c);
        ctx.timerService().registerEventTimeTimer(deadline(c));
    }

    @Override
    public void processElement2(ScoredPoint p, Context ctx, Collector<JudgeRequest> out) throws Exception {
        if (!isHead(p.ts)) {
            return;
        }
        long wm = ctx.timerService().currentWatermark();
        if (wm != Long.MIN_VALUE && p.ts < wm - (long) (horizon + need) * interval) {
            return;   // too old to be anyone's after-point (see onTimer pruning)
        }
        heads.put(p.ts, p.actual);
        if (p.ts == windowStart(p.ts)) {
            // the first point of a window schedules the cleanup of heads two windows later
            ctx.timerService().registerEventTimeTimer(windowFires(p.ts) + (long) stride * interval);
        }
        List<Long> done = new ArrayList<>();
        for (Map.Entry<Long, AnomalyCandidate> e : pending.entries()) {
            AnomalyCandidate c = e.getValue();
            if (p.ts > c.ts && p.ts <= c.ts + (long) need * interval) {
                int before = c.after.length;
                extend(c);
                if (c.after.length >= need) {
                    completedLater.inc();
                    out.collect(JudgeRequest.of(c));
                    done.add(e.getKey());
                } else if (c.after.length != before) {
                    pending.put(e.getKey(), c);
                }
            }
        }
        for (long k : done) {
            pending.remove(k);
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<JudgeRequest> out) throws Exception {
        List<Long> due = new ArrayList<>();
        for (Map.Entry<Long, AnomalyCandidate> e : pending.entries()) {
            if (deadline(e.getValue()) <= timestamp) {
                due.add(e.getKey());
            }
        }
        due.sort(Long::compare);
        for (long k : due) {
            AnomalyCandidate c = pending.get(k);
            extend(c);
            if (c.after.length < need) {
                partial.inc();
            }
            out.collect(JudgeRequest.of(c));
            pending.remove(k);
        }
        // Every window that fires at or before `timestamp` has arrived, so a candidate still to come
        // is newer than timestamp - horizon and needs heads after its own ts; older heads are dead.
        long keepFrom = timestamp - (long) (horizon + need) * interval;
        Iterator<Map.Entry<Long, Double>> it = heads.iterator();
        while (it.hasNext()) {
            if (it.next().getKey() < keepFrom) {
                it.remove();
            }
        }
    }

    /** Append the consecutive heads that follow c's current after-points (stops at a gap). */
    private void extend(AnomalyCandidate c) throws Exception {
        int have = c.after.length;
        if (have >= need) {
            return;
        }
        double[] grown = Arrays.copyOf(c.after, need);
        int n = have;
        long t = c.lastAfterTs() + interval;
        while (n < need) {
            Double v = heads.get(t);
            if (v == null) {
                break;
            }
            grown[n++] = v;
            t += interval;
        }
        if (n != have) {
            c.after = Arrays.copyOf(grown, n);
        }
    }
}
