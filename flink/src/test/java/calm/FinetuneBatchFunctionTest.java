package calm;

import calm.model.FinetuneBatch;
import calm.model.ScoredPoint;
import calm.model.Verdict;
import calm.ops.FinetuneBatchFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.operators.co.KeyedCoProcessOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedTwoInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

/** Plan §7.1: contiguity, a gap breaks a run, the N boundary; plus the window reading (D-26). */
class FinetuneBatchFunctionTest {
    // tiny geometry: windows of 4 points, judge needs 2 after-points; first scored point is ts 4
    static final int NEED = 2, H = 4, STRIDE = 4;

    static KeyedTwoInputStreamOperatorTestHarness<String, ScoredPoint, Verdict, FinetuneBatch> harness(
            String mode, int n) throws Exception {
        KeyedTwoInputStreamOperatorTestHarness<String, ScoredPoint, Verdict, FinetuneBatch> h =
                new KeyedTwoInputStreamOperatorTestHarness<>(
                        new KeyedCoProcessOperator<>(new FinetuneBatchFunction(mode, n, NEED, H, STRIDE, 1)),
                        (KeySelector<ScoredPoint, String>) p -> p.seriesId,
                        (KeySelector<Verdict, String>) v -> v.seriesId, Types.STRING);
        h.open();
        return h;
    }

    /** Scored point with actual = ts; `flagged` marks it as an anomaly. */
    static void point(KeyedTwoInputStreamOperatorTestHarness<String, ScoredPoint, Verdict, FinetuneBatch> h,
                      long ts, boolean flagged) throws Exception {
        ScoredPoint p = new ScoredPoint();
        p.runId = "r1";
        p.seriesId = "s";
        p.ts = ts;
        p.actual = ts;
        p.isAnomaly = flagged;
        p.modelVersion = "base";
        h.processElement1(new StreamRecord<>(p, ts));
    }

    static void points(KeyedTwoInputStreamOperatorTestHarness<String, ScoredPoint, Verdict, FinetuneBatch> h,
                       long from, long to, Set<Long> flagged, Set<Long> skip) throws Exception {
        for (long t = from; t <= to; t++) {
            if (!skip.contains(t)) point(h, t, flagged.contains(t));
        }
    }

    static void verdict(KeyedTwoInputStreamOperatorTestHarness<String, ScoredPoint, Verdict, FinetuneBatch> h,
                        long ts, boolean keep) throws Exception {
        Verdict v = new Verdict();
        v.runId = "r1";
        v.seriesId = "s";
        v.ts = ts;
        v.actual = ts;
        v.predicted = -ts;                 // the forecast that replaces a REMOVE point
        v.decision = keep ? Verdict.KEEP : Verdict.REMOVE;
        h.processElement2(new StreamRecord<>(v, ts));
    }

    static void watermark(KeyedTwoInputStreamOperatorTestHarness<?, ?, ?, ?> h, long wm) throws Exception {
        h.processWatermark1(new Watermark(wm));
        h.processWatermark2(new Watermark(wm));
    }

    static List<FinetuneBatch> batches(KeyedTwoInputStreamOperatorTestHarness<String, ScoredPoint, Verdict, FinetuneBatch> h) {
        return h.extractOutputValues();
    }

    @Test
    void windowBatchEndsAtTheKeepPointWithRemovePointsReplaced() throws Exception {
        var h = harness(FinetuneBatchFunction.WINDOW, 8);
        points(h, 4, 30, Set.of(13L, 15L), Set.of());
        verdict(h, 15, true);
        verdict(h, 13, false);
        watermark(h, 18);                  // release time of 15 = end of the window holding 17 = 19
        assertTrue(batches(h).isEmpty());
        watermark(h, 19);
        List<FinetuneBatch> out = batches(h);
        assertEquals(1, out.size());
        FinetuneBatch b = out.get(0);
        assertEquals("r1/s/15", b.batchId);
        assertEquals(8, b.startTs);
        assertEquals(15, b.endTs);
        assertArrayEquals(new double[]{8, 9, 10, 11, 12, -13, 14, 15}, b.values);
        assertEquals(2, b.flagged);
        assertEquals(1, b.keep);
        assertEquals(1, b.replaced);
        assertEquals("window", b.mode);
        assertEquals("base", b.modelVersion);
    }

    @Test
    void verdictOrderDoesNotChangeTheBatch() throws Exception {
        var a = harness(FinetuneBatchFunction.WINDOW, 8);
        var b = harness(FinetuneBatchFunction.WINDOW, 8);
        points(a, 4, 30, Set.of(13L, 14L, 15L), Set.of());
        points(b, 4, 30, Set.of(13L, 14L, 15L), Set.of());
        verdict(a, 13, false); verdict(a, 14, true); verdict(a, 15, true);
        verdict(b, 15, true); verdict(b, 14, true); verdict(b, 13, false);   // reversed
        watermark(a, Long.MAX_VALUE);
        watermark(b, Long.MAX_VALUE);
        assertEquals(1, batches(a).size());
        assertEquals(batches(a).get(0).endTs, batches(b).get(0).endTs);
        assertEquals(14, batches(a).get(0).endTs);   // the earliest KEEP point with enough history
        assertArrayEquals(batches(a).get(0).values, batches(b).get(0).values);
    }

    @Test
    void batchesDoNotOverlap() throws Exception {
        var h = harness(FinetuneBatchFunction.WINDOW, 8);
        points(h, 4, 40, Set.of(15L, 18L, 22L, 23L), Set.of());
        verdict(h, 15, true);
        verdict(h, 18, true);              // within 8 of 15: no batch
        verdict(h, 22, true);              // starts at 15: overlaps
        verdict(h, 23, true);              // starts at 16: next batch
        watermark(h, Long.MAX_VALUE);
        List<FinetuneBatch> out = batches(h);
        assertEquals(2, out.size());
        assertEquals(15, out.get(0).endTs);
        assertEquals(16, out.get(1).startTs);
        assertEquals(23, out.get(1).endTs);
    }

    @Test
    void noBatchWithoutEnoughHistory() throws Exception {
        var h = harness(FinetuneBatchFunction.WINDOW, 8);
        points(h, 4, 20, Set.of(9L), Set.of());
        verdict(h, 9, true);               // would start at 2, before the first scored point (4)
        watermark(h, Long.MAX_VALUE);
        assertTrue(batches(h).isEmpty());
    }

    @Test
    void aMissingPointSkipsTheBatch() throws Exception {
        var h = harness(FinetuneBatchFunction.WINDOW, 8);
        points(h, 4, 30, Set.of(15L), Set.of(12L));   // 12 never scored (failed forecast window)
        verdict(h, 15, true);
        watermark(h, Long.MAX_VALUE);
        assertTrue(batches(h).isEmpty());
    }

    @Test
    void verdictBeforeItsPointStillCounts() throws Exception {
        var h = harness(FinetuneBatchFunction.WINDOW, 8);
        verdict(h, 15, true);
        points(h, 4, 30, Set.of(15L), Set.of());
        watermark(h, Long.MAX_VALUE);
        assertEquals(1, batches(h).size());
    }

    @Test
    void strictNeedsNConsecutiveKeepPoints() throws Exception {
        var h = harness(FinetuneBatchFunction.STRICT, 4);
        Set<Long> flagged = Set.of(10L, 11L, 12L, 13L, 14L, 15L, 16L, 17L, 20L, 21L, 22L, 23L, 24L, 30L, 31L, 32L);
        points(h, 4, 40, flagged, Set.of());
        for (long t : flagged) {
            verdict(h, t, t != 22);        // 22 is REMOVE: breaks the run 20..24
        }
        watermark(h, Long.MAX_VALUE);
        List<FinetuneBatch> out = batches(h);
        // 10..17 = two runs of exactly N; 20..24 broken by 22; 30..32 one short of N
        assertEquals(2, out.size());
        assertEquals(10, out.get(0).startTs);
        assertEquals(13, out.get(0).endTs);
        assertArrayEquals(new double[]{10, 11, 12, 13}, out.get(0).values);
        assertEquals(14, out.get(1).startTs);
        assertEquals(17, out.get(1).endTs);
        assertEquals("strict", out.get(0).mode);
    }

    @Test
    void strictGapInTimeBreaksARun() throws Exception {
        var h = harness(FinetuneBatchFunction.STRICT, 4);
        points(h, 4, 40, Set.of(10L, 11L, 13L, 14L), Set.of());
        for (long t : List.of(10L, 11L, 13L, 14L)) verdict(h, t, true);   // 12 not flagged
        watermark(h, Long.MAX_VALUE);
        assertTrue(batches(h).isEmpty());
    }

    @Test
    void endOfStreamReleasesEverything() throws Exception {
        var h = harness(FinetuneBatchFunction.WINDOW, 8);
        points(h, 4, 15, Set.of(15L), Set.of());      // the stream ends at the KEEP point
        verdict(h, 15, true);
        watermark(h, 15);
        assertTrue(batches(h).isEmpty());
        watermark(h, Long.MAX_VALUE);
        assertEquals(1, batches(h).size());
    }
}
