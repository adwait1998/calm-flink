package calm.io;

import calm.model.FinetuneBatch;
import calm.model.ForecastedWindow;
import calm.model.JudgeRequest;
import calm.model.ModelVersion;
import calm.model.RawPoint;
import calm.model.ScoredPoint;
import calm.model.Verdict;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.nio.charset.StandardCharsets;

/** JSON for the Kafka topics (field names match docs/IMPLEMENTATION_PLAN.md §2). */
public final class Json {
    public static final ObjectMapper MAPPER = new ObjectMapper();

    private Json() {}

    /** ts.raw record -> RawPoint; null if the record is not a usable point. */
    public static RawPoint parseRawPoint(byte[] bytes) {
        if (bytes == null) {
            return null;
        }
        try {
            JsonNode n = MAPPER.readTree(bytes);
            if (!n.hasNonNull("ts") || !n.hasNonNull("series_id")) {
                return null;
            }
            RawPoint p = new RawPoint();
            p.runId = n.path("run_id").asText("");
            p.seriesId = n.get("series_id").asText();
            p.ts = n.get("ts").asLong();
            p.value = n.path("value").asDouble(Double.NaN);
            p.seq = n.path("seq").asLong(-1);
            p.eos = n.path("eos").asBoolean(false);
            return p;
        } catch (Exception e) {
            return null;
        }
    }

    public static byte[] scoredPoint(ScoredPoint p) {
        ObjectNode n = MAPPER.createObjectNode();
        n.put("run_id", p.runId);
        n.put("series_id", p.seriesId);
        n.put("ts", p.ts);
        n.put("actual", p.actual);
        if (Double.isFinite(p.point)) {
            n.put("point", p.point);
        }
        n.put("q20", p.q20);
        n.put("q30", p.q30);
        n.put("q70", p.q70);
        n.put("q80", p.q80);
        n.put("lo", p.lo);
        n.put("hi", p.hi);
        n.put("score", p.score);
        n.put("is_anomaly", p.isAnomaly);
        n.put("model_version", p.modelVersion);
        n.put("window_start", p.windowStart);
        return n.toString().getBytes(StandardCharsets.UTF_8);
    }

    public static byte[] rawPoint(RawPoint p) {
        ObjectNode n = MAPPER.createObjectNode();
        n.put("run_id", p.runId);
        n.put("series_id", p.seriesId);
        n.put("ts", p.ts);
        n.put("value", p.value);
        n.put("seq", p.seq);
        return n.toString().getBytes(StandardCharsets.UTF_8);
    }

    public static byte[] failedWindow(ForecastedWindow f) {
        ObjectNode n = MAPPER.createObjectNode();
        n.put("run_id", f.window.runId);
        n.put("series_id", f.window.seriesId);
        n.put("window_start", f.window.start);
        n.put("error", f.error);
        return n.toString().getBytes(StandardCharsets.UTF_8);
    }

    /** POST /judge body. Field names match judge/calm_judge/app.py JudgeRequest. */
    public static byte[] judgeRequest(JudgeRequest r) {
        ObjectNode n = MAPPER.createObjectNode();
        n.put("run_id", r.runId);
        n.put("series_id", r.seriesId);
        n.put("ts", r.ts);
        n.put("actual", r.actual);
        n.put("predicted", r.predicted);
        n.put("lo", r.lo);
        n.put("hi", r.hi);
        n.put("score", Double.isFinite(r.score) ? r.score : 0.0);
        ArrayNode b = n.putArray("before");
        for (double v : r.before) {
            b.add(v);
        }
        ArrayNode a = n.putArray("after");
        for (double v : r.after) {
            a.add(v);
        }
        n.put("model_version", r.modelVersion == null ? "base" : r.modelVersion);
        return n.toString().getBytes(StandardCharsets.UTF_8);
    }

    /** The judge's response, merged with the request it answers. */
    public static Verdict parseVerdict(String body, JudgeRequest r) {
        try {
            JsonNode n = MAPPER.readTree(body);
            Verdict v = Verdict.base(r);
            String d = n.path("decision").asText("");
            v.decision = Verdict.KEEP.equals(d) ? Verdict.KEEP : Verdict.REMOVE;
            v.confidence = n.path("confidence").asDouble(0.0);
            v.reasoning = n.path("reasoning").asText("");
            v.cacheHit = n.path("cache_hit").asBoolean(false);
            v.parseFailed = n.path("parse_failed").asBoolean(false);
            v.budgetExhausted = n.path("budget_exhausted").asBoolean(false);
            v.judgeFailed = n.path("judge_failed").asBoolean(false);
            v.refused = n.path("refused").asBoolean(false);
            v.beforeCount = n.path("before_count").asInt(v.beforeCount);
            v.afterCount = n.path("after_count").asInt(v.afterCount);
            v.judgeModel = n.path("model").asText("");
            v.promptVersion = n.path("prompt_version").asText("");
            v.inputTokens = n.path("input_tokens").asLong(0);
            v.outputTokens = n.path("output_tokens").asLong(0);
            v.usd = n.path("usd").asDouble(0.0);
            v.latencyMs = n.path("latency_ms").asLong(0);
            v.error = n.path("error").isNull() ? "" : n.path("error").asText("");
            return v;
        } catch (Exception e) {
            throw new IllegalStateException("bad judge response: " + e.getMessage(), e);
        }
    }

    /** judge.verdicts record. */
    public static byte[] verdict(Verdict v) {
        ObjectNode n = MAPPER.createObjectNode();
        n.put("run_id", v.runId);
        n.put("series_id", v.seriesId);
        n.put("ts", v.ts);
        n.put("actual", v.actual);
        n.put("predicted", v.predicted);
        n.put("lo", v.lo);
        n.put("hi", v.hi);
        n.put("score", v.score);
        n.put("decision", v.decision);
        n.put("confidence", v.confidence);
        n.put("reasoning", v.reasoning);
        n.put("cache_hit", v.cacheHit);
        n.put("parse_failed", v.parseFailed);
        n.put("budget_exhausted", v.budgetExhausted);
        n.put("judge_failed", v.judgeFailed);
        n.put("refused", v.refused);
        n.put("before_count", v.beforeCount);
        n.put("after_count", v.afterCount);
        n.put("judge_model", v.judgeModel);
        n.put("prompt_version", v.promptVersion);
        n.put("input_tokens", v.inputTokens);
        n.put("output_tokens", v.outputTokens);
        n.put("usd", v.usd);
        n.put("judge_latency_ms", v.latencyMs);
        n.put("model_version", v.modelVersion);
        n.put("error", v.error);
        return n.toString().getBytes(StandardCharsets.UTF_8);
    }

    /** finetune.batches record (plan §2). */
    public static byte[] finetuneBatch(FinetuneBatch b) {
        ObjectNode n = MAPPER.createObjectNode();
        n.put("run_id", b.runId);
        n.put("series_id", b.seriesId);
        n.put("batch_id", b.batchId);
        n.put("mode", b.mode);
        n.put("start_ts", b.startTs);
        n.put("end_ts", b.endTs);
        n.put("interval", b.interval);
        ArrayNode vals = n.putArray("values");
        for (double v : b.values) {
            vals.add(v);
        }
        n.put("flagged", b.flagged);
        n.put("keep", b.keep);
        n.put("replaced", b.replaced);
        n.put("base_model_version", b.modelVersion);
        return n.toString().getBytes(StandardCharsets.UTF_8);
    }

    /** model.versions record -> ModelVersion; null if unusable. */
    public static ModelVersion parseModelVersion(byte[] bytes) {
        if (bytes == null) {
            return null;
        }
        try {
            JsonNode n = MAPPER.readTree(bytes);
            if (!n.hasNonNull("series_id") || !n.hasNonNull("model_version")) {
                return null;
            }
            ModelVersion v = new ModelVersion();
            v.runId = n.path("run_id").asText("");
            v.seriesId = n.get("series_id").asText();
            v.modelVersion = n.get("model_version").asText();
            v.parentVersion = n.path("parent_version").asText("");
            v.batchId = n.path("batch_id").asText("");
            v.uri = n.path("uri").asText("");
            v.createdAtMs = n.path("created_at_ms").asLong(0);
            return v;
        } catch (Exception e) {
            return null;
        }
    }
}
