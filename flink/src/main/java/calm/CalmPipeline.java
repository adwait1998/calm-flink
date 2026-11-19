package calm;

import calm.model.ForecastedWindow;
import calm.model.RawPoint;
import calm.model.ScoredPoint;
import calm.model.Window;
import calm.ops.AnomalyScoreFunction;
import calm.ops.ForecastAsyncFunction;
import calm.ops.ForecastClient;
import calm.ops.OrderedBufferFunction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * The Phase 1 job graph, independent of Kafka so tests can drive it from a collection:
 * ordered buffer -> async forecast -> score.
 */
public final class CalmPipeline {
    private CalmPipeline() {}

    /** Outputs of the graph. */
    public static final class Outputs {
        public final DataStream<ScoredPoint> scored;
        public final DataStream<RawPoint> late;
        public final DataStream<ForecastedWindow> failed;

        Outputs(DataStream<ScoredPoint> scored, DataStream<RawPoint> late, DataStream<ForecastedWindow> failed) {
            this.scored = scored;
            this.late = late;
            this.failed = failed;
        }
    }

    /**
     * Watermarks for one run (D-12, D-17). Records of other runs on the same topic get
     * Long.MIN_VALUE so they never move this run's watermark; they are filtered right after.
     */
    public static WatermarkStrategy<RawPoint> watermarks(PipelineConfig c) {
        final String runId = c.runId;
        WatermarkStrategy<RawPoint> s = WatermarkStrategy
                .<RawPoint>forBoundedOutOfOrderness(Duration.ofMillis(c.maxOutOfOrder * c.interval))
                .withTimestampAssigner((p, previous) -> runId.equals(p.runId) ? p.ts : Long.MIN_VALUE);
        return c.idleSeconds > 0 ? s.withIdleness(Duration.ofSeconds(c.idleSeconds)) : s;
    }

    /** {@code points} must already carry timestamps and watermarks from {@link #watermarks}. */
    public static Outputs build(DataStream<RawPoint> points, PipelineConfig c, ForecastClient client) {
        final String runId = c.runId;
        DataStream<RawPoint> mine = points
                .filter(p -> runId.equals(p.runId) && !p.eos)
                .name("this-run");

        SingleOutputStreamOperator<Window> windows = mine
                .keyBy(p -> p.seriesId)
                .process(new OrderedBufferFunction(c.contextLen, c.horizon, c.stride, c.interval))
                .name("ordered-buffer")
                .uid("ordered-buffer");

        DataStream<ForecastedWindow> forecasted = AsyncDataStream.unorderedWait(
                        windows,
                        new ForecastAsyncFunction(client, c.horizon, c.maxRetries, c.backoffMs),
                        c.asyncTimeoutMs, TimeUnit.MILLISECONDS, c.asyncCapacity)
                .name("forecast")
                .uid("forecast");

        SingleOutputStreamOperator<ScoredPoint> scored = forecasted
                .process(new AnomalyScoreFunction(c.stride))
                .name("score")
                .uid("score");

        return new Outputs(scored,
                windows.getSideOutput(OrderedBufferFunction.LATE),
                scored.getSideOutput(AnomalyScoreFunction.FAILED));
    }
}
