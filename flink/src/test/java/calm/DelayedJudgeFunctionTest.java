package calm;

import calm.model.AnomalyCandidate;
import calm.model.JudgeRequest;
import calm.model.ScoredPoint;
import calm.ops.DelayedJudgeFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.operators.co.KeyedCoProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedTwoInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/** The four cases plan §6.4 asks for, plus out-of-order windows, gaps and failed windows. */
class DelayedJudgeFunctionTest {
    static final int NEED = 25, H = 128, STRIDE = 128;

    static KeyedTwoInputStreamOperatorTestHarness<String, AnomalyCandidate, ScoredPoint, JudgeRequest> harness()
            throws Exception {
        KeyedTwoInputStreamOperatorTestHarness<String, AnomalyCandidate, ScoredPoint, JudgeRequest> h =
                new KeyedTwoInputStreamOperatorTestHarness<>(
                new KeyedCoProcessOperator<>(new DelayedJudgeFunction(NEED, H, STRIDE, 1)),
                (KeySelector<AnomalyCandidate, String>) c -> c.seriesId,
                (KeySelector<ScoredPoint, String>) p -> p.seriesId, Types.STRING);
        h.open();
        return h;
    }

    /** A flagged point at ts whose own window holds `inWindow` points after it (values = their ts). */
    static AnomalyCandidate cand(String s, long ts, int inWindow) {
        AnomalyCandidate c = new AnomalyCandidate();
        c.runId = "r1";
        c.seriesId = s;
        c.ts = ts;
        c.interval = 1;
        c.actual = 99;
        c.predicted = 1;
        c.lo = 0;
        c.hi = 2;
        c.score = 48;
        c.modelVersion = "base";
        c.windowStart = ts - ts % STRIDE;
        c.before = new double[NEED];
        for (int i = 0; i < NEED; i++) c.before[i] = ts - NEED + i;
        c.after = new double[inWindow];
        for (int i = 0; i < inWindow; i++) c.after[i] = ts + 1 + i;
        return c;
    }

    static ScoredPoint sp(String s, long ts) {
        ScoredPoint p = new ScoredPoint();
        p.runId = "r1";
        p.seriesId = s;
        p.ts = ts;
        p.actual = ts;
        return p;
    }

    static void points(KeyedTwoInputStreamOperatorTestHarness<String, AnomalyCandidate, ScoredPoint, JudgeRequest> h,
                       String s, long from, long toInclusive) throws Exception {
        for (long t = from; t <= toInclusive; t++) h.processElement2(new StreamRecord<>(sp(s, t), t));
    }

    static void watermark(KeyedTwoInputStreamOperatorTestHarness<?, ?, ?, ?> h, long wm) throws Exception {
        h.processWatermark1(new org.apache.flink.streaming.api.watermark.Watermark(wm));
        h.processWatermark2(new org.apache.flink.streaming.api.watermark.Watermark(wm));
    }

    static void assertAfter(JudgeRequest r, long firstTs, int n) {
        assertEquals(n, r.after.length, "after count");
        for (int i = 0; i < n; i++) assertEquals(firstTs + i, r.after[i], 0.0, "after[" + i + "]");
        assertEquals(NEED, r.before.length);
    }

    @Test
    void anomalyMidWindowIsJudgedImmediately() throws Exception {
        var h = harness();
        h.processElement1(new StreamRecord<>(cand("a", 200, 25), 255));
        List<JudgeRequest> out = h.extractOutputValues();
        assertEquals(1, out.size());
        assertAfter(out.get(0), 201, 25);
    }

    @Test
    void anomalyAtTheEndOfAWindowWaitsForTheNextWindow() throws Exception {
        var h = harness();
        h.processElement1(new StreamRecord<>(cand("a", 250, 5), 255));    // 251..255 in its window
        points(h, "a", 256, 274);
        assertTrue(h.extractOutputValues().isEmpty(), "needs 25 after-points");
        points(h, "a", 275, 300);
        List<JudgeRequest> out = h.extractOutputValues();
        assertEquals(1, out.size());
        assertAfter(out.get(0), 251, 25);
        watermark(h, Long.MAX_VALUE);
        assertEquals(1, h.extractOutputValues().size(), "no second request from the timer");
    }

    @Test
    void nextWindowArrivingFirstCompletesTheCandidateOnArrival() throws Exception {
        var h = harness();
        points(h, "a", 256, 383);                                      // window 256 scored before window 128
        h.processElement1(new StreamRecord<>(cand("a", 250, 5), 255));
        List<JudgeRequest> out = h.extractOutputValues();
        assertEquals(1, out.size());
        assertAfter(out.get(0), 251, 25);
    }

    @Test
    void endOfStreamJudgesWithPartialContext() throws Exception {
        var h = harness();
        h.processElement1(new StreamRecord<>(cand("a", 990, 9), 999));     // last points 991..999
        watermark(h, 998);
        assertTrue(h.extractOutputValues().isEmpty());
        watermark(h, Long.MAX_VALUE);
        List<JudgeRequest> out = h.extractOutputValues();
        assertEquals(1, out.size());
        assertAfter(out.get(0), 991, 9);
    }

    @Test
    void twoOverlappingAnomaliesEachGetTheirOwnContext() throws Exception {
        var h = harness();
        h.processElement1(new StreamRecord<>(cand("a", 240, 15), 255));
        h.processElement1(new StreamRecord<>(cand("a", 250, 5), 255));
        points(h, "a", 256, 265);
        List<JudgeRequest> out = h.extractOutputValues();
        assertEquals(1, out.size());
        assertEquals(240, out.get(0).ts);
        assertAfter(out.get(0), 241, 25);
        points(h, "a", 266, 290);
        out = h.extractOutputValues();
        assertEquals(2, out.size());
        assertEquals(250, out.get(1).ts);
        assertAfter(out.get(1), 251, 25);
    }

    @Test
    void timerFiresOnceTheNextWindowCanNoLongerArrive() throws Exception {
        var h = harness();
        h.processElement1(new StreamRecord<>(cand("a", 250, 5), 255));
        // the window holding 275 is [256, 384) and fires at 383: e.g. its forecast failed
        watermark(h, 382);
        assertTrue(h.extractOutputValues().isEmpty());
        watermark(h, 383);
        List<JudgeRequest> out = h.extractOutputValues();
        assertEquals(1, out.size());
        assertAfter(out.get(0), 251, 5);
    }

    @Test
    void aGapStopsTheAfterPointsAtTheGap() throws Exception {
        var h = harness();
        h.processElement1(new StreamRecord<>(cand("a", 250, 5), 255));
        points(h, "a", 256, 260);
        points(h, "a", 262, 280);       // 261 never arrives
        watermark(h, 383);
        List<JudgeRequest> out = h.extractOutputValues();
        assertEquals(1, out.size());
        assertAfter(out.get(0), 251, 10);
    }

    @Test
    void seriesAreIndependent() throws Exception {
        var h = harness();
        h.processElement1(new StreamRecord<>(cand("a", 250, 5), 255));
        points(h, "b", 256, 300);
        assertTrue(h.extractOutputValues().isEmpty());
        points(h, "a", 256, 300);
        assertEquals(1, h.extractOutputValues().size());
    }

    @Test
    void rejectsContextLargerThanAWindowStep() {
        assertThrows(IllegalArgumentException.class, () -> new DelayedJudgeFunction(200, 128, 128, 1));
    }
}
