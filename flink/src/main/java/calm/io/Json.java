package calm.io;

import calm.model.ForecastedWindow;
import calm.model.RawPoint;
import calm.model.ScoredPoint;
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
}
