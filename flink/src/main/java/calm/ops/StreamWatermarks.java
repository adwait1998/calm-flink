package calm.ops;

import calm.model.RawPoint;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;

/**
 * Watermarks for ts.raw (D-08, D-12, D-31): bounded out-of-orderness, plus idleness for partitions
 * that carry none of this run's data, so they do not hold the run's watermark back. Unlike Flink's
 * {@code withIdleness}:
 * <ul>
 * <li>a partition never goes idle again once it has seen this run's end-of-stream record.
 * Otherwise, when every partition has gone quiet after the end of the stream, the source turns
 * idle, the idle status overtakes the async operators that still have requests in flight, and the
 * watermarks they release afterwards are dropped: end-of-stream timers downstream never fire (seen
 * in run p3-20261121-162201);</li>
 * <li>a partition that carries this run's data never goes idle before its end-of-stream record.
 * At full replay speed the judge back-pressures the source, so the data partition can go quiet for
 * longer than the idle timeout while the other partitions already hold their end-of-stream record;
 * idling it let the watermark jump to the end, the ordered buffer flushed early and every later
 * point was dropped as late (Phase 4, 2026-12-06).</li>
 * </ul>
 */
public class StreamWatermarks implements WatermarkGenerator<RawPoint> {
    /** Wall clock in milliseconds (a field so tests can drive it). */
    public interface Clock extends java.io.Serializable {
        long now();
    }

    private final long outOfOrderMs;
    private final long idleMs;
    private final Clock clock;
    private long maxTimestamp = Long.MIN_VALUE;
    private long lastEventAt;
    private boolean ended;
    private boolean idle;

    public StreamWatermarks(long outOfOrderMs, long idleMs, Clock clock) {
        this.outOfOrderMs = outOfOrderMs;
        this.idleMs = idleMs;
        this.clock = clock;
        this.lastEventAt = clock.now();
    }

    @Override
    public void onEvent(RawPoint event, long eventTimestamp, WatermarkOutput output) {
        if (eventTimestamp == Long.MIN_VALUE) {
            return;                       // another run's record: neither data nor activity for this run
        }
        lastEventAt = clock.now();
        maxTimestamp = Math.max(maxTimestamp, eventTimestamp);
        if (event.eos) {
            ended = true;
        }
    }

    @Override
    public void onPeriodicEmit(WatermarkOutput output) {
        if (!ended && idleMs > 0 && maxTimestamp == Long.MIN_VALUE && clock.now() - lastEventAt >= idleMs) {
            if (!idle) {
                output.markIdle();
                idle = true;
            }
            return;
        }
        idle = false;
        if (maxTimestamp != Long.MIN_VALUE) {
            output.emitWatermark(new Watermark(maxTimestamp - outOfOrderMs - 1));   // also marks the output active
        }
    }

    public boolean ended() {
        return ended;
    }
}
