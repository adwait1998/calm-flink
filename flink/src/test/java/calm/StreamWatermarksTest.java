package calm;

import calm.model.RawPoint;
import calm.ops.StreamWatermarks;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/** D-31: only a partition without this run's data goes idle, and none after this run's end of stream. */
class StreamWatermarksTest {
    static final long[] NOW = {0};

    static class Out implements WatermarkOutput {
        final List<String> calls = new ArrayList<>();

        @Override
        public void emitWatermark(Watermark w) {
            calls.add("wm " + w.getTimestamp());
        }

        @Override
        public void markIdle() {
            calls.add("idle");
        }

        @Override
        public void markActive() {
            calls.add("active");
        }

        String last() {
            return calls.isEmpty() ? null : calls.get(calls.size() - 1);
        }
    }

    static RawPoint p(long ts, boolean eos) {
        RawPoint r = new RawPoint("r1", "s", ts, 1.0, 0);
        r.eos = eos;
        return r;
    }

    @Test
    void aPartitionWithoutThisRunsDataGoesIdleOnceAndWakesWithItsFirstPoint() {
        NOW[0] = 0;
        StreamWatermarks g = new StreamWatermarks(10, 1000, () -> NOW[0]);
        Out out = new Out();
        NOW[0] = 1500;
        g.onPeriodicEmit(out);
        g.onPeriodicEmit(out);
        assertEquals(List.of("idle"), out.calls);            // idle is announced once
        g.onEvent(p(200, false), 200, out);
        g.onPeriodicEmit(out);
        assertEquals("wm 189", out.last());
    }

    @Test
    void aPartitionWithThisRunsDataStaysActiveWhileQuiet() {
        // back-pressured: no new records for a long time, other partitions may be at their end
        NOW[0] = 0;
        StreamWatermarks g = new StreamWatermarks(10, 1000, () -> NOW[0]);
        Out out = new Out();
        g.onEvent(p(100, false), 100, out);
        for (int i = 1; i <= 5; i++) {
            NOW[0] = i * 60_000L;
            g.onPeriodicEmit(out);
            assertEquals("wm 89", out.last());
        }
        assertFalse(out.calls.contains("idle"));
        g.onEvent(p(1L << 60, true), 1L << 60, out);
        g.onPeriodicEmit(out);
        assertEquals("wm " + ((1L << 60) - 11), out.last());
    }

    @Test
    void neverIdleAfterEndOfStream() {
        NOW[0] = 0;
        StreamWatermarks g = new StreamWatermarks(10, 1000, () -> NOW[0]);
        Out out = new Out();
        g.onEvent(p(1L << 60, true), 1L << 60, out);
        assertTrue(g.ended());
        for (int i = 1; i <= 5; i++) {
            NOW[0] = i * 60_000L;
            g.onPeriodicEmit(out);
            assertEquals("wm " + ((1L << 60) - 11), out.last());
        }
        assertFalse(out.calls.contains("idle"));
    }

    @Test
    void anotherRunsRecordsNeitherMoveTheWatermarkNorCountAsActivity() {
        NOW[0] = 0;
        StreamWatermarks g = new StreamWatermarks(10, 1000, () -> NOW[0]);
        Out out = new Out();
        NOW[0] = 900;
        g.onEvent(p(5_000, true), Long.MIN_VALUE, out);      // timestamp assigner gave it MIN
        assertFalse(g.ended());
        NOW[0] = 1500;
        g.onPeriodicEmit(out);
        assertEquals(List.of("idle"), out.calls);            // still a partition without this run's data
    }

    @Test
    void withoutIdlenessItNeverGoesIdle() {
        NOW[0] = 0;
        StreamWatermarks g = new StreamWatermarks(10, 0, () -> NOW[0]);
        Out out = new Out();
        g.onPeriodicEmit(out);
        assertTrue(out.calls.isEmpty());                      // nothing seen yet: no watermark
        g.onEvent(p(50, false), 50, out);
        NOW[0] = 1_000_000;
        g.onPeriodicEmit(out);
        assertEquals(List.of("wm 39"), out.calls);
    }
}
