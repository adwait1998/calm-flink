package calm;

import calm.model.AnomalyCandidate;
import calm.model.CleanPoint;
import calm.model.FinetuneBatch;
import calm.model.ForecastedWindow;
import calm.model.JudgeRequest;
import calm.model.ModelVersion;
import calm.model.RawPoint;
import calm.model.ScoredPoint;
import calm.model.Verdict;
import calm.model.Window;
import calm.ops.AnomalyScoreFunction;
import calm.ops.DelayedJudgeFunction;
import calm.ops.FinetuneBatchFunction;
import calm.ops.ForecastAsyncFunction;
import calm.ops.ForecastClient;
import calm.ops.JudgeAsyncFunction;
import calm.ops.JudgeClient;
import calm.ops.ModelVersionHintFunction;
import calm.ops.OrderedBufferFunction;
import calm.ops.RouteVerdictFunction;
import calm.ops.StreamWatermarks;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;

import java.util.concurrent.TimeUnit;

/**
 * The job graph, independent of Kafka so tests can drive it from a collection:
 * ordered buffer -> async forecast -> score (Phase 1) -> delayed judgment -> async LLM judge ->
 * KEEP/REMOVE routing (Phase 2, when a judge client is given) -> batches for fine-tuning, with model
 * versions broadcast back into the forecast requests (Phase 3, when batching is on).
 */
public final class CalmPipeline {
    private CalmPipeline() {}

    /** Outputs of the graph. */
    public static final class Outputs {
        public final DataStream<ScoredPoint> scored;
        public final DataStream<RawPoint> late;
        public final DataStream<ForecastedWindow> failed;
        /** Phase 2 (null without a judge): every judged point, its KEEP points, the cleaned values. */
        public final DataStream<Verdict> verdicts;
        public final DataStream<CleanPoint> keep;
        public final DataStream<CleanPoint> cleaned;
        /** Phase 3 (null unless batching is on): batches for the fine-tune worker. */
        public final DataStream<FinetuneBatch> batches;

        Outputs(DataStream<ScoredPoint> scored, DataStream<RawPoint> late, DataStream<ForecastedWindow> failed,
                DataStream<Verdict> verdicts, DataStream<CleanPoint> keep, DataStream<CleanPoint> cleaned,
                DataStream<FinetuneBatch> batches) {
            this.scored = scored;
            this.late = late;
            this.failed = failed;
            this.verdicts = verdicts;
            this.keep = keep;
            this.cleaned = cleaned;
            this.batches = batches;
        }
    }

    /**
     * Watermarks for one run (D-12, D-17). Records of other runs on the same topic get
     * Long.MIN_VALUE so they never move this run's watermark; they are filtered right after.
     */
    public static WatermarkStrategy<RawPoint> watermarks(PipelineConfig c) {
        final String runId = c.runId;
        final long outOfOrderMs = c.maxOutOfOrder * c.interval;
        final long idleMs = c.idleSeconds * 1000L;
        return WatermarkStrategy
                .<RawPoint>forGenerator(ctx -> new StreamWatermarks(outOfOrderMs, idleMs, System::currentTimeMillis))
                .withTimestampAssigner((p, previous) -> runId.equals(p.runId) ? p.ts : Long.MIN_VALUE);
    }

    /** Phase 1 graph (no judge). */
    public static Outputs build(DataStream<RawPoint> points, PipelineConfig c, ForecastClient client) {
        return build(points, c, client, null);
    }

    /** Phase 2 graph (no model versions coming back). */
    public static Outputs build(DataStream<RawPoint> points, PipelineConfig c, ForecastClient client,
                                JudgeClient judge) {
        return build(points, c, client, judge, null);
    }

    /**
     * {@code points} must already carry timestamps and watermarks from {@link #watermarks};
     * {@code versions} (may be null) must not hold back event time (see CalmJob).
     */
    public static Outputs build(DataStream<RawPoint> points, PipelineConfig c, ForecastClient client,
                                JudgeClient judge, DataStream<ModelVersion> versions) {
        final String runId = c.runId;
        DataStream<RawPoint> mine = points
                .filter(p -> runId.equals(p.runId) && !p.eos)
                .name("this-run");

        SingleOutputStreamOperator<Window> windows = mine
                .keyBy(p -> p.seriesId)
                .process(new OrderedBufferFunction(c.contextLen, c.horizon, c.stride, c.interval))
                .name("ordered-buffer")
                .uid("ordered-buffer");
        DataStream<Window> toForecast = windows;
        if (versions != null) {
            toForecast = windows
                    .connect(versions.broadcast(ModelVersionHintFunction.VERSIONS))
                    .process(new ModelVersionHintFunction(runId))
                    .name("model-version-hint")
                    .uid("model-version-hint");
        }

        DataStream<ForecastedWindow> forecasted = AsyncDataStream.unorderedWait(
                        toForecast,
                        new ForecastAsyncFunction(client, c.horizon, c.maxRetries, c.backoffMs),
                        c.asyncTimeoutMs, TimeUnit.MILLISECONDS, c.asyncCapacity)
                .name("forecast")
                .uid("forecast");

        SingleOutputStreamOperator<ScoredPoint> scored = forecasted
                .process(new AnomalyScoreFunction(c.stride, judge == null ? 0 : c.judgeContext))
                .name("score")
                .uid("score");
        DataStream<RawPoint> late = windows.getSideOutput(OrderedBufferFunction.LATE);
        DataStream<ForecastedWindow> failed = scored.getSideOutput(AnomalyScoreFunction.FAILED);
        if (judge == null) {
            return new Outputs(scored, late, failed, null, null, null, null);
        }

        DataStream<AnomalyCandidate> candidates = scored.getSideOutput(AnomalyScoreFunction.CANDIDATES);
        DataStream<JudgeRequest> requests = candidates
                .keyBy(a -> a.seriesId)
                .connect(scored.keyBy(p -> p.seriesId))
                .process(new DelayedJudgeFunction(c.judgeContext, c.horizon, c.stride, c.interval))
                .name("delayed-judgment")
                .uid("delayed-judgment");
        DataStream<Verdict> judged = AsyncDataStream.unorderedWait(
                        requests,
                        new JudgeAsyncFunction(judge, c.judgeRetries, c.backoffMs),
                        c.judgeTimeoutMs, TimeUnit.MILLISECONDS, c.judgeCapacity)
                .name("judge")
                .uid("judge");
        SingleOutputStreamOperator<Verdict> routed = judged
                .process(new RouteVerdictFunction())
                .name("route-verdicts")
                .uid("route-verdicts");
        DataStream<FinetuneBatch> batches = null;
        if (!"off".equals(c.batchMode)) {
            batches = scored.keyBy(p -> p.seriesId)
                    .connect(routed.keyBy(v -> v.seriesId))
                    .process(new FinetuneBatchFunction(c.batchMode, c.batchSize, c.judgeContext, c.horizon,
                            c.stride, c.interval))
                    .name("finetune-batches")
                    .uid("finetune-batches");
        }
        return new Outputs(scored, late, failed, routed,
                routed.getSideOutput(RouteVerdictFunction.KEEP),
                routed.getSideOutput(RouteVerdictFunction.CLEANED), batches);
    }
}
