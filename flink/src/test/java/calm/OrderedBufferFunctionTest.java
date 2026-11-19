package calm;

import calm.model.RawPoint;
import calm.model.Window;
import calm.ops.OrderedBufferFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.*;

class OrderedBufferFunctionTest {
    static final int CTX = 512, H = 128, STRIDE = 128;

    static KeyedOneInputStreamOperatorTestHarness<String, RawPoint, Window> harness() throws Exception {
        KeyedOneInputStreamOperatorTestHarness<String, RawPoint, Window> h =
                new KeyedOneInputStreamOperatorTestHarness<>(
                        new KeyedProcessOperator<>(new OrderedBufferFunction(CTX, H, STRIDE, 1)),
                        (KeySelector<RawPoint, String>) p -> p.seriesId, Types.STRING);
        h.open();
        return h;
    }

    static RawPoint pt(String s, long ts, double v) {
        return new RawPoint("r1", s, ts, v, ts);
    }

    static double val(long t) {
        return Math.sin(t / 7.0) + t * 0.001;
    }

    /** Feed points in the given order; after each, advance the watermark to maxTs - 11. */
    static void feed(KeyedOneInputStreamOperatorTestHarness<String, RawPoint, Window> h, String s,
                     List<Long> order) throws Exception {
        long max = Long.MIN_VALUE;
        for (long t : order) {
            h.processElement(pt(s, t, val(t)), t);
            max = Math.max(max, t);
            h.processWatermark(max - 11);
        }
    }

    static List<Long> range(long n) {
        List<Long> l = new ArrayList<>();
        for (long i = 0; i < n; i++) l.add(i);
        return l;
    }

    @Test
    void inOrderEmitsGridWindowsWithContextAndTrimmedTail() throws Exception {
        var h = harness();
        feed(h, "a", range(1000));
        h.processWatermark(Long.MAX_VALUE);
        List<Window> ws = h.extractOutputValues();
        // starts 128, 256, ..., 896 (the window at 0 has no context)
        assertEquals(7, ws.size());
        for (int k = 0; k < ws.size(); k++) {
            Window w = ws.get(k);
            long s = (k + 1) * 128L;
            assertEquals(s, w.start);
            assertEquals(Math.min(CTX, s), w.context.length);
            assertEquals(val(s - 1), w.context[w.context.length - 1]);
            assertEquals(val(s - w.context.length), w.context[0]);
            assertEquals(val(s), w.actual[0]);
            assertEquals(0, w.filled);
        }
        assertEquals(128, ws.get(5).actual.length);
        assertEquals(1000 - 896, ws.get(6).actual.length);   // last window trimmed at the series end
        h.close();
    }

    @Test
    void boundedShuffleGivesTheSameWindows() throws Exception {
        var a = harness();
        feed(a, "a", range(2000));
        a.processWatermark(Long.MAX_VALUE);
        // Same disorder model as the replay producer: arrival = ts + U{0..10}, sorted by arrival.
        Random rnd = new Random(7);
        long[] arrival = new long[2000];
        for (int i = 0; i < arrival.length; i++) arrival[i] = i + rnd.nextInt(11);
        List<Long> order = range(2000);
        order.sort((x, y) -> arrival[(int) (long) x] != arrival[(int) (long) y]
                ? Long.compare(arrival[(int) (long) x], arrival[(int) (long) y]) : Long.compare(x, y));
        assertNotEquals(range(2000), order);
        var b = harness();
        feed(b, "a", order);
        b.processWatermark(Long.MAX_VALUE);
        List<Window> wa = a.extractOutputValues(), wb = b.extractOutputValues();
        assertEquals(wa.size(), wb.size());
        for (int i = 0; i < wa.size(); i++) {
            assertEquals(wa.get(i).start, wb.get(i).start);
            assertArrayEquals(wa.get(i).context, wb.get(i).context);
            assertArrayEquals(wa.get(i).actual, wb.get(i).actual);
        }
        assertNull(b.getSideOutput(OrderedBufferFunction.LATE));
        a.close();
        b.close();
    }

    @Test
    void latePointGoesToSideOutput() throws Exception {
        var h = harness();
        feed(h, "a", range(500));             // watermark 488: windows 128 and 256 have fired
        assertEquals(2, h.extractOutputValues().size());
        h.processElement(pt("a", 200, 99.0), 200);
        Queue<StreamRecord<RawPoint>> late = h.getSideOutput(OrderedBufferFunction.LATE);
        assertNotNull(late);
        assertEquals(1, late.size());
        assertEquals(200L, late.peek().getValue().ts);
        h.close();
    }

    @Test
    void missingPointIsInterpolated() throws Exception {
        var h = harness();
        List<Long> order = range(700);
        order.remove(Long.valueOf(300));
        feed(h, "a", order);
        h.processWatermark(Long.MAX_VALUE);
        Window w = h.extractOutputValues().get(1);           // start 256
        assertEquals(256L, w.start);
        assertEquals(1, w.filled);
        assertEquals((val(299) + val(301)) / 2.0, w.actual[300 - 256], 1e-12);
        h.close();
    }

    @Test
    void stateStaysBounded() throws Exception {
        var h = harness();
        feed(h, "a", range(20000));
        // points kept: context of the next window + arrivals not yet emitted, plus a few values
        assertTrue(h.numKeyedStateEntries() < CTX + H + 64,
                "state entries: " + h.numKeyedStateEntries());
        h.close();
    }

    @Test
    void keysAreIndependent() throws Exception {
        var h = harness();
        long max = Long.MIN_VALUE;
        for (long t = 0; t < 600; t++) {
            h.processElement(pt("a", t, val(t)), t);
            h.processElement(pt("b", t, -val(t)), t);
            max = t;
            h.processWatermark(max - 11);
        }
        h.processWatermark(Long.MAX_VALUE);
        List<Window> ws = h.extractOutputValues();
        long a = ws.stream().filter(w -> w.seriesId.equals("a")).count();
        long b = ws.stream().filter(w -> w.seriesId.equals("b")).count();
        assertEquals(4, a);
        assertEquals(4, b);
        Window wb = ws.stream().filter(w -> w.seriesId.equals("b")).findFirst().orElseThrow();
        assertEquals(-val(128), wb.actual[0]);
        h.close();
    }
}
