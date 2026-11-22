package calm;

import calm.io.Json;
import calm.model.RawPoint;
import calm.model.ScoredPoint;
import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.*;

class JsonTest {
    @Test
    void parsesReplayRecord() {
        RawPoint p = Json.parseRawPoint(
                "{\"run_id\":\"r1\",\"series_id\":\"WSD_94\",\"ts\":42,\"value\":0.1,\"seq\":7}"
                        .getBytes(StandardCharsets.UTF_8));
        assertNotNull(p);
        assertEquals("r1", p.runId);
        assertEquals("WSD_94", p.seriesId);
        assertEquals(42L, p.ts);
        assertEquals(0.1, p.value);
        assertFalse(p.eos);
    }

    @Test
    void parsesEndOfStream() {
        RawPoint p = Json.parseRawPoint(("{\"run_id\":\"r1\",\"series_id\":\"__eos__0\",\"ts\":"
                + (1L << 60) + ",\"value\":0.0,\"seq\":-1,\"eos\":true}").getBytes(StandardCharsets.UTF_8));
        assertNotNull(p);
        assertTrue(p.eos);
        assertEquals(1L << 60, p.ts);
    }

    @Test
    void rejectsGarbage() {
        assertNull(Json.parseRawPoint("not json".getBytes(StandardCharsets.UTF_8)));
        assertNull(Json.parseRawPoint("{\"value\":1}".getBytes(StandardCharsets.UTF_8)));
        assertNull(Json.parseRawPoint(null));
    }

    @Test
    void scoredPointRoundTripsDoublesExactly() throws Exception {
        ScoredPoint s = new ScoredPoint();
        s.runId = "r1";
        s.seriesId = "s";
        s.ts = 5;
        s.actual = 0.1 + 0.2;          // 0.30000000000000004
        s.q20 = Math.PI;
        s.q30 = Math.E;
        s.q70 = 1e-300;
        s.q80 = -123456.789012345;
        s.score = 1.0 / 3.0;
        s.point = Double.NaN;          // omitted from JSON
        s.modelVersion = "base";
        JsonNode n = Json.MAPPER.readTree(Json.scoredPoint(s));
        assertEquals(s.actual, n.get("actual").asDouble());
        assertEquals(s.q20, n.get("q20").asDouble());
        assertEquals(s.q70, n.get("q70").asDouble());
        assertEquals(s.q80, n.get("q80").asDouble());
        assertEquals(s.score, n.get("score").asDouble());
        assertFalse(n.has("point"));
        assertEquals("s", n.get("series_id").asText());
    }

    @Test
    void finetuneBatchAndModelVersionJson() throws Exception {
        calm.model.FinetuneBatch b = new calm.model.FinetuneBatch();
        b.runId = "r"; b.seriesId = "s"; b.batchId = "r/s/9"; b.mode = "window";
        b.startTs = 0; b.endTs = 9; b.interval = 1; b.values = new double[]{0.1, 2.5e-7, 1e300};
        b.flagged = 2; b.keep = 1; b.replaced = 1; b.modelVersion = "base";
        var n = calm.io.Json.MAPPER.readTree(calm.io.Json.finetuneBatch(b));
        assertEquals("r/s/9", n.get("batch_id").asText());
        assertEquals(2.5e-7, n.get("values").get(1).asDouble(), 0.0);
        assertEquals(1e300, n.get("values").get(2).asDouble(), 0.0);
        assertEquals("base", n.get("base_model_version").asText());
        var v = calm.io.Json.parseModelVersion(
                "{\"run_id\":\"r\",\"series_id\":\"s\",\"model_version\":\"v2\",\"parent_version\":\"v1\"}"
                        .getBytes(java.nio.charset.StandardCharsets.UTF_8));
        assertEquals("r/s", v.key());
        assertEquals("v2", v.modelVersion);
        assertEquals("v1", v.parentVersion);
        assertNull(calm.io.Json.parseModelVersion("{\"series_id\":\"s\"}".getBytes()));
        assertNull(calm.io.Json.parseModelVersion("nope".getBytes()));
    }
}
