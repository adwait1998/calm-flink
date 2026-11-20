package calm;

import calm.io.IcebergScores;
import calm.io.IcebergVerdicts;
import calm.io.Json;
import calm.io.RawPointDeserializer;
import calm.model.ForecastedWindow;
import calm.model.RawPoint;
import calm.model.ScoredPoint;
import calm.model.Verdict;
import calm.ops.HttpForecastClient;
import calm.ops.HttpJudgeClient;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.nio.charset.StandardCharsets;

/**
 * Entry point: ts.raw (Kafka) -> CALM pipeline -> anomaly.scores (Kafka, at-least-once) and, with
 * --iceberg-warehouse, the calm.scores Iceberg table (exactly-once). With --judge (Phase 2),
 * flagged points are judged by the LLM judge and verdicts go to judge.verdicts and calm.verdicts.
 *
 * <pre>flink run -d calm-job.jar --run-id r1 --bootstrap redpanda:9092 --model-server http://host.docker.internal:8000 \
 *     --iceberg-warehouse file:///warehouse --judge http://judge:8001</pre>
 */
public final class CalmJob {
    private CalmJob() {}

    @SuppressWarnings("deprecation")   // CheckpointConfig setters: still the plainest API in 1.20
    public static void main(String[] args) throws Exception {
        PipelineConfig c = PipelineConfig.fromArgs(args);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        if (c.checkpointMs > 0) {
            env.enableCheckpointing(c.checkpointMs);
            env.getCheckpointConfig().setTolerableCheckpointFailureNumber(c.tolerableCheckpointFailures);
            if (c.unalignedCheckpoints) {
                env.getCheckpointConfig().enableUnalignedCheckpoints(true);
            }
        }

        KafkaSource<RawPoint> source = KafkaSource.<RawPoint>builder()
                .setBootstrapServers(c.bootstrap)
                .setTopics(c.inputTopic)
                .setGroupId("calm-" + c.runId)
                .setStartingOffsets(OffsetsInitializer.timestamp(c.startMs))
                .setDeserializer(KafkaRecordDeserializationSchema.valueOnly(new RawPointDeserializer()))
                .build();
        DataStream<RawPoint> points = env
                .fromSource(source, CalmPipeline.watermarks(c), "ts.raw")
                .uid("source-ts-raw");

        CalmPipeline.Outputs out = CalmPipeline.build(points, c,
                new HttpForecastClient(c.modelServer, c.requestTimeoutMs),
                c.judgeUrl.isEmpty() ? null : new HttpJudgeClient(c.judgeUrl, c.judgeRequestTimeoutMs));

        out.scored.sinkTo(sink(c.bootstrap, c.outputTopic,
                (SerializationSchema<ScoredPoint>) Json::scoredPoint,
                (SerializationSchema<ScoredPoint>) p -> p.seriesId.getBytes(StandardCharsets.UTF_8)))
                .name("sink-anomaly-scores").uid("sink-anomaly-scores");
        if (!c.icebergWarehouse.isEmpty()) {
            IcebergScores.sink(out.scored, c.icebergWarehouse);
        }
        if (out.verdicts != null) {
            out.verdicts.sinkTo(sink(c.bootstrap, c.verdictTopic,
                    (SerializationSchema<Verdict>) Json::verdict,
                    (SerializationSchema<Verdict>) v -> v.seriesId.getBytes(StandardCharsets.UTF_8)))
                    .name("sink-judge-verdicts").uid("sink-judge-verdicts");
            if (!c.icebergWarehouse.isEmpty()) {
                IcebergVerdicts.sink(out.verdicts, c.icebergWarehouse);
            }
        }
        out.late.sinkTo(sink(c.bootstrap, c.lateTopic,
                (SerializationSchema<RawPoint>) Json::rawPoint,
                (SerializationSchema<RawPoint>) p -> p.seriesId.getBytes(StandardCharsets.UTF_8)))
                .name("sink-late").uid("sink-late");
        out.failed.sinkTo(sink(c.bootstrap, c.failedTopic,
                (SerializationSchema<ForecastedWindow>) Json::failedWindow,
                (SerializationSchema<ForecastedWindow>) f -> f.window.seriesId.getBytes(StandardCharsets.UTF_8)))
                .name("sink-forecast-failed").uid("sink-forecast-failed");

        env.execute((c.judgeUrl.isEmpty() ? "calm-phase1-" : "calm-phase2-") + c.runId);
    }

    private static <T> KafkaSink<T> sink(String bootstrap, String topic, SerializationSchema<T> value,
                                         SerializationSchema<T> key) {
        return KafkaSink.<T>builder()
                .setBootstrapServers(bootstrap)
                .setRecordSerializer(KafkaRecordSerializationSchema.<T>builder()
                        .setTopic(topic)
                        .setKeySerializationSchema(key)
                        .setValueSerializationSchema(value)
                        .build())
                // At-least-once: after a restore the scorer sees repeats and dedups on
                // (run_id, series_id, ts). The Iceberg table is the exactly-once copy.
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();
    }
}
