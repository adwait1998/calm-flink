package calm;

import org.apache.flink.api.java.utils.ParameterTool;

import java.io.Serializable;

/** Job parameters (command line: --key value). Defaults follow DEVIATIONS.md D-02, D-08, D-18. */
public class PipelineConfig implements Serializable {
    public String runId;
    public String bootstrap = "redpanda:9092";
    public String inputTopic = "ts.raw";
    public String outputTopic = "anomaly.scores";
    public String lateTopic = "ts.late";
    public String failedTopic = "forecast.failed";
    public String modelServer = "http://host.docker.internal:8000";
    public int contextLen = 512;
    public int horizon = 128;
    public int stride = 128;
    public long interval = 1;
    public long maxOutOfOrder = 10;     // in intervals (D-08)
    public long idleSeconds = 10;
    public long startMs = -1;           // Kafka start offset by timestamp; -1 = now - 10 min
    public int asyncCapacity = 32;
    public long asyncTimeoutMs = 120_000;
    public long requestTimeoutMs = 30_000;
    public int maxRetries = 3;
    public long backoffMs = 500;
    public long checkpointMs = 10_000;
    public String icebergWarehouse = "";  // e.g. file:///warehouse; empty = no Iceberg sink
    // Phase 2: LLM judge (empty URL = no judge)
    public String judgeUrl = "";
    public String verdictTopic = "judge.verdicts";
    public int judgeContext = 25;          // points before and after a flagged point (paper §3.5 example)
    public int judgeCapacity = 512;        // judge requests in flight; the judge queues behind its API rate limit
    public long judgeTimeoutMs = 1_800_000;
    public long judgeRequestTimeoutMs = 900_000;
    public int judgeRetries = 3;
    // A slow judge back-pressures the whole job; unaligned checkpoints keep completing meanwhile.
    public boolean unalignedCheckpoints = false;
    public int tolerableCheckpointFailures = 5;
    // Phase 3: batches for fine-tuning and the model versions coming back (D-26)
    public String batchMode = "off";       // off | window | strict; window when the judge is on
    public int batchSize = 1024;           // N (D-26)
    public String batchTopic = "finetune.batches";
    public String versionTopic = "model.versions";

    public static PipelineConfig fromArgs(String[] args) {
        ParameterTool p = ParameterTool.fromArgs(args);
        PipelineConfig c = new PipelineConfig();
        c.runId = p.getRequired("run-id");
        c.bootstrap = p.get("bootstrap", c.bootstrap);
        c.inputTopic = p.get("input-topic", c.inputTopic);
        c.outputTopic = p.get("output-topic", c.outputTopic);
        c.lateTopic = p.get("late-topic", c.lateTopic);
        c.failedTopic = p.get("failed-topic", c.failedTopic);
        c.modelServer = p.get("model-server", c.modelServer);
        c.contextLen = p.getInt("context", c.contextLen);
        c.horizon = p.getInt("horizon", c.horizon);
        c.stride = p.getInt("stride", c.horizon);
        c.interval = p.getLong("interval", c.interval);
        c.maxOutOfOrder = p.getLong("max-out-of-order", c.maxOutOfOrder);
        c.idleSeconds = p.getLong("idle-seconds", c.idleSeconds);
        c.startMs = p.getLong("start-ms", System.currentTimeMillis() - 10 * 60_000L);
        c.asyncCapacity = p.getInt("async-capacity", c.asyncCapacity);
        c.asyncTimeoutMs = p.getLong("async-timeout-ms", c.asyncTimeoutMs);
        c.requestTimeoutMs = p.getLong("request-timeout-ms", c.requestTimeoutMs);
        c.maxRetries = p.getInt("max-retries", c.maxRetries);
        c.backoffMs = p.getLong("backoff-ms", c.backoffMs);
        c.checkpointMs = p.getLong("checkpoint-ms", c.checkpointMs);
        c.icebergWarehouse = p.get("iceberg-warehouse", c.icebergWarehouse);
        c.judgeUrl = p.get("judge", c.judgeUrl);
        c.verdictTopic = p.get("verdict-topic", c.verdictTopic);
        c.judgeContext = p.getInt("judge-context", c.judgeContext);
        c.judgeCapacity = p.getInt("judge-capacity", c.judgeCapacity);
        c.judgeTimeoutMs = p.getLong("judge-timeout-ms", c.judgeTimeoutMs);
        c.judgeRequestTimeoutMs = p.getLong("judge-request-timeout-ms", c.judgeRequestTimeoutMs);
        c.judgeRetries = p.getInt("judge-retries", c.judgeRetries);
        c.unalignedCheckpoints = p.getBoolean("unaligned-checkpoints", !c.judgeUrl.isEmpty());
        c.tolerableCheckpointFailures = p.getInt("tolerable-checkpoint-failures", c.tolerableCheckpointFailures);
        c.batchMode = p.get("batch-mode", c.judgeUrl.isEmpty() ? "off" : "window");
        c.batchSize = p.getInt("batch-size", c.batchSize);
        c.batchTopic = p.get("batch-topic", c.batchTopic);
        c.versionTopic = p.get("version-topic", c.versionTopic);
        return c;
    }
}
