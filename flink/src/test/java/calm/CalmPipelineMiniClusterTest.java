package calm;

import calm.model.FinetuneBatch;
import calm.model.ModelVersion;
import calm.model.RawPoint;
import calm.model.ScoredPoint;
import calm.model.Verdict;
import calm.ops.HttpForecastClient;
import calm.ops.HttpJudgeClient;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpServer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/** Whole graph on a local MiniCluster against a fake model server over real HTTP. */
class CalmPipelineMiniClusterTest {
    static final ObjectMapper M = new ObjectMapper();
    HttpServer server;
    final AtomicInteger requests = new AtomicInteger();
    final AtomicInteger judgeRequests = new AtomicInteger();
    volatile boolean fail = false;
    final Set<String> hintsSeen = ConcurrentHashMap.newKeySet();

    @BeforeEach
    void startServer() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/forecast", ex -> {
            requests.incrementAndGet();
            byte[] body;
            int status = 200;
            if (fail) {
                status = 500;
                body = "{\"detail\":\"boom\"}".getBytes(StandardCharsets.UTF_8);
            } else {
                JsonNode req = M.readTree(ex.getRequestBody());
                JsonNode ctx = req.get("context");
                double last = ctx.get(ctx.size() - 1).asDouble();
                int h = req.get("horizon").asInt();
                ObjectNode r = M.createObjectNode();
                // a server that has every hinted version loaded: it serves the hint
                String served = req.hasNonNull("model_version_hint") ? req.get("model_version_hint").asText() : "base";
                hintsSeen.add(served);
                r.put("model_version", served);
                double[][] q = {{-1, -0.5, 0.5, 1}};
                String[] names = {"q20", "q30", "q70", "q80"};
                for (int k = 0; k < 4; k++) {
                    ArrayNode a = r.putArray(names[k]);
                    for (int i = 0; i < h; i++) a.add(last + q[0][k]);
                }
                ArrayNode p = r.putArray("point");
                for (int i = 0; i < h; i++) p.add(last);
                body = r.toString().getBytes(StandardCharsets.UTF_8);
                ex.getResponseHeaders().add("X-Served-Version", served);
            }
            ex.getResponseHeaders().add("Content-Type", "application/json");
            ex.sendResponseHeaders(status, body.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(body);
            }
        });
        server.createContext("/judge", ex -> {
            judgeRequests.incrementAndGet();
            JsonNode req = M.readTree(ex.getRequestBody());
            ObjectNode r = M.createObjectNode();
            long ts = req.get("ts").asLong();
            r.put("decision", ts % 2 == 0 ? "KEEP" : "REMOVE");
            r.put("confidence", 0.9);
            r.put("reasoning", "fake");
            r.put("cache_hit", false);
            r.put("before_count", req.get("before").size());
            r.put("after_count", req.get("after").size());
            r.put("model", "fake");
            r.put("prompt_version", "v1");
            byte[] body = r.toString().getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().add("Content-Type", "application/json");
            ex.sendResponseHeaders(200, body.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(body);
            }
        });
        server.start();
    }

    @AfterEach
    void stopServer() {
        server.stop(0);
    }

    PipelineConfig config() {
        PipelineConfig c = new PipelineConfig();
        c.runId = "r1";
        c.idleSeconds = 0;
        c.maxRetries = 1;
        c.backoffMs = 10;
        c.modelServer = "http://127.0.0.1:" + server.getAddress().getPort();
        return c;
    }

    @SuppressWarnings("deprecation")
    List<ScoredPoint> run(List<RawPoint> input) throws Exception {
        PipelineConfig c = config();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1);
        DataStream<RawPoint> pts = env.fromCollection(input).assignTimestampsAndWatermarks(CalmPipeline.watermarks(c));
        CalmPipeline.Outputs out = CalmPipeline.build(pts, c, new HttpForecastClient(c.modelServer, 10_000));
        List<ScoredPoint> got = new ArrayList<>();
        try (CloseableIterator<ScoredPoint> it = out.scored.executeAndCollect()) {
            it.forEachRemaining(got::add);
        }
        return got;
    }

    @SuppressWarnings("deprecation")
    List<Verdict> runJudged(List<RawPoint> input) throws Exception {
        PipelineConfig c = config();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1);
        DataStream<RawPoint> pts = env.fromCollection(input).assignTimestampsAndWatermarks(CalmPipeline.watermarks(c));
        String url = "http://127.0.0.1:" + server.getAddress().getPort();
        CalmPipeline.Outputs out = CalmPipeline.build(pts, c, new HttpForecastClient(url, 10_000),
                new HttpJudgeClient(url, 10_000));
        List<Verdict> got = new ArrayList<>();
        try (CloseableIterator<Verdict> it = out.verdicts.executeAndCollect()) {
            it.forEachRemaining(got::add);
        }
        return got;
    }

    @Test
    void everyFlaggedPointIsJudgedOnceWithItsContext() throws Exception {
        List<RawPoint> in = series("a", 1000, "r1");
        Map<Long, ScoredPoint> flagged = new TreeMap<>();
        for (ScoredPoint p : run(in)) {
            if (p.isAnomaly) flagged.put(p.ts, p);
        }
        assertTrue(flagged.size() > 50, "test needs anomalies, got " + flagged.size());
        List<Verdict> verdicts = runJudged(in);
        Map<Long, Verdict> byTs = new TreeMap<>();
        for (Verdict v : verdicts) {
            assertNull(byTs.put(v.ts, v), "judged twice: " + v.ts);
        }
        assertEquals(flagged.keySet(), byTs.keySet());
        assertEquals(flagged.size(), judgeRequests.get());
        for (Verdict v : byTs.values()) {
            assertEquals(Math.min(25L, 999 - v.ts), v.afterCount, "after-points for ts " + v.ts);
            assertEquals(25, v.beforeCount);
            assertEquals(v.ts % 2 == 0 ? Verdict.KEEP : Verdict.REMOVE, v.decision);
            assertEquals(flagged.get(v.ts).actual, v.actual, 0.0);
        }
    }

    @Test
    void keepPointsCloseNonOverlappingBatches() throws Exception {
        PipelineConfig c = config();
        c.batchMode = "window";
        c.batchSize = 200;
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1);
        List<RawPoint> in = series("a", 1000, "r1");
        DataStream<RawPoint> pts = env.fromCollection(in).assignTimestampsAndWatermarks(CalmPipeline.watermarks(c));
        ModelVersion v = new ModelVersion();
        v.runId = "r1";
        v.seriesId = "a";
        v.modelVersion = "v1";
        ModelVersion other = new ModelVersion();
        other.runId = "r0";
        other.seriesId = "a";
        other.modelVersion = "v9";                  // another run's version: ignored
        DataStream<ModelVersion> versions = env.fromData(v, other);
        String url = "http://127.0.0.1:" + server.getAddress().getPort();
        CalmPipeline.Outputs out = CalmPipeline.build(pts, c, new HttpForecastClient(url, 10_000),
                new HttpJudgeClient(url, 10_000), versions);
        List<FinetuneBatch> got = new ArrayList<>();
        try (CloseableIterator<FinetuneBatch> it = out.batches.executeAndCollect()) {
            it.forEachRemaining(got::add);
        }
        assertFalse(got.isEmpty(), "no batch formed");
        long lastEnd = -1;
        for (FinetuneBatch b : got) {
            assertEquals(200, b.values.length);
            assertEquals(b.startTs + 199, b.endTs);
            assertTrue(b.startTs > lastEnd, "overlap at " + b.startTs);
            assertTrue(b.startTs >= 128);
            assertEquals(0, b.endTs % 2, "batch must end at a KEEP point (even ts)");
            assertTrue(b.keep >= 1 && b.flagged == b.keep + b.replaced);
            assertEquals("r1/a/" + b.endTs, b.batchId);
            lastEnd = b.endTs;
        }
        // Flink does not order a two-input operator's inputs, so whether v1 arrives before the
        // windows is up to the scheduler here; ModelVersionHintFunctionTest checks the hint itself.
        assertFalse(hintsSeen.contains("v9"), "another run's version reached a request");
    }

    static List<RawPoint> series(String id, int n, String runId) {
        List<RawPoint> l = new ArrayList<>();
        for (int t = 0; t < n; t++) {
            l.add(new RawPoint(runId, id, t, (t % 50) * 0.1, t));
        }
        return l;
    }

    @Test
    void scoresEveryPointAfterTheFirstWindowOnce() throws Exception {
        List<RawPoint> in = series("a", 1000, "r1");
        in.addAll(series("other-run", 300, "r0"));        // must be ignored
        List<ScoredPoint> got = run(in);
        Map<Long, ScoredPoint> byTs = new TreeMap<>();
        for (ScoredPoint p : got) {
            assertEquals("a", p.seriesId);
            assertNull(byTs.put(p.ts, p), "duplicate ts " + p.ts);
        }
        assertEquals(1000 - 128, byTs.size());
        assertEquals(128L, ((TreeMap<Long, ScoredPoint>) byTs).firstKey());
        assertEquals(999L, ((TreeMap<Long, ScoredPoint>) byTs).lastKey());
        for (ScoredPoint p : byTs.values()) {
            double last = ((p.windowStart - 1) % 50) * 0.1;   // fake server centres on the last context value
            assertEquals(last - 1, p.q20, 1e-12);
            assertEquals(p.ts % 50 * 0.1, p.actual, 1e-12);
            assertEquals("base", p.modelVersion);
            assertEquals(p.ts - (p.ts % 128), p.windowStart);
        }
        assertEquals(7, requests.get());
    }

    @Test
    void failingModelServerDoesNotBlockTheStream() throws Exception {
        fail = true;
        List<ScoredPoint> got = run(series("a", 600, "r1"));
        assertTrue(got.isEmpty());
        assertEquals(4 * 2, requests.get());    // 4 windows x (1 try + 1 retry)
    }
}
