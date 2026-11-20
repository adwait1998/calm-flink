package calm;

import calm.io.Json;
import calm.model.CleanPoint;
import calm.model.ForecastedWindow;
import calm.model.JudgeRequest;
import calm.model.ScoredPoint;
import calm.model.Verdict;
import calm.model.Window;
import calm.ops.AnomalyScoreFunction;
import calm.ops.RouteVerdictFunction;
import com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.streaming.api.operators.ProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

class JudgePathTest {

    static ForecastedWindow window(int ctxLen, int horizon, int spikeAt) {
        double[] ctx = new double[ctxLen];
        for (int i = 0; i < ctxLen; i++) ctx[i] = 1000 + i;            // value = its ts for easy checks
        double[] act = new double[horizon];
        for (int i = 0; i < horizon; i++) act[i] = 1000 + ctxLen + i;
        act[spikeAt] = 1e6;
        Window w = new Window("r1", "a", 1000 + ctxLen, 1, ctx, act, 0);
        ForecastedWindow f = new ForecastedWindow();
        f.window = w;
        f.point = new double[horizon];
        f.q20 = new double[horizon];
        f.q30 = new double[horizon];
        f.q70 = new double[horizon];
        f.q80 = new double[horizon];
        for (int i = 0; i < horizon; i++) {
            double c = act[i] == 1e6 ? 1000 + ctxLen + i : act[i];
            f.point[i] = c;
            f.q20[i] = c - 2; f.q30[i] = c - 1; f.q70[i] = c + 1; f.q80[i] = c + 2;
        }
        f.modelVersion = "base";
        return f;
    }

    static List<calm.model.AnomalyCandidate> candidates(ForecastedWindow f) throws Exception {
        var h = new OneInputStreamOperatorTestHarness<>(new ProcessOperator<>(new AnomalyScoreFunction(128, 25)));
        h.open();
        h.processElement(new StreamRecord<>(f, 0));
        return h.getSideOutput(AnomalyScoreFunction.CANDIDATES).stream().map(StreamRecord::getValue)
                .collect(Collectors.toList());
    }

    @Test
    void candidateTakesBeforePointsFromContextAndAfterPointsFromItsWindow() throws Exception {
        var cs = candidates(window(512, 128, 3));            // spike 3 points into the window
        assertEquals(1, cs.size());
        var c = cs.get(0);
        assertEquals(1515, c.ts);
        assertEquals(25, c.before.length);
        assertEquals(1490, c.before[0], 0.0);               // 22 from the context, 3 from the window
        assertEquals(1514, c.before[24], 0.0);
        assertEquals(25, c.after.length);
        assertEquals(1516, c.after[0], 0.0);
        assertEquals(1515, c.predicted, 0.0);
    }

    @Test
    void candidateNearTheWindowEndHoldsWhatTheWindowHas() throws Exception {
        var c = candidates(window(512, 128, 122)).get(0);
        assertEquals(5, c.after.length);
        var early = candidates(window(10, 128, 4)).get(0);  // short context at the start of a series
        assertEquals(14, early.before.length);
        assertEquals(1000, early.before[0], 0.0);
    }

    @Test
    void routingKeepsActualForKeepAndForecastForRemove() throws Exception {
        var h = new OneInputStreamOperatorTestHarness<>(new ProcessOperator<>(new RouteVerdictFunction()));
        h.open();
        Verdict keep = new Verdict();
        keep.runId = "r1"; keep.seriesId = "a"; keep.ts = 5; keep.actual = 9; keep.predicted = 1; keep.decision = Verdict.KEEP;
        Verdict rm = new Verdict();
        rm.runId = "r1"; rm.seriesId = "a"; rm.ts = 6; rm.actual = 9; rm.predicted = 1; rm.decision = Verdict.REMOVE;
        h.processElement(new StreamRecord<>(keep, 5));
        h.processElement(new StreamRecord<>(rm, 6));
        assertEquals(2, h.extractOutputValues().size());
        List<CleanPoint> kept = h.getSideOutput(RouteVerdictFunction.KEEP).stream().map(StreamRecord::getValue).toList();
        List<CleanPoint> cleaned = h.getSideOutput(RouteVerdictFunction.CLEANED).stream().map(StreamRecord::getValue).toList();
        assertEquals(1, kept.size());
        assertEquals(9, kept.get(0).value, 0.0);
        assertEquals(2, cleaned.size());
        assertFalse(cleaned.get(0).replaced);
        assertEquals(1, cleaned.get(1).value, 0.0);
        assertTrue(cleaned.get(1).replaced);
    }

    @Test
    void judgeJsonRoundTrip() throws Exception {
        JudgeRequest r = new JudgeRequest();
        r.runId = "r1"; r.seriesId = "a"; r.ts = 7; r.actual = 3.5; r.predicted = 1; r.lo = 0; r.hi = 2;
        r.score = Double.NaN; r.before = new double[]{1, 2}; r.after = new double[]{4}; r.modelVersion = "base";
        JsonNode n = Json.MAPPER.readTree(Json.judgeRequest(r));
        assertEquals(0.0, n.get("score").asDouble(), 0.0);           // never NaN on the wire
        assertEquals("[1.0,2.0]", n.get("before").toString());
        String body = "{\"decision\":\"KEEP\",\"confidence\":0.8,\"reasoning\":\"shift\",\"cache_hit\":true,"
                + "\"parse_failed\":false,\"budget_exhausted\":false,\"judge_failed\":false,\"refused\":false,"
                + "\"model\":\"claude-haiku-5-5\",\"prompt_version\":\"v1\",\"before_count\":2,\"after_count\":1,"
                + "\"input_tokens\":0,\"output_tokens\":0,\"usd\":0.0,\"latency_ms\":3,\"error\":null}";
        Verdict v = Json.parseVerdict(body, r);
        assertTrue(v.keep() && v.cacheHit);
        assertEquals("claude-haiku-5-5", v.judgeModel);
        assertEquals("", v.error);
        assertEquals(3.5, v.actual, 0.0);
        JsonNode out = Json.MAPPER.readTree(Json.verdict(v));
        assertEquals("KEEP", out.get("decision").asText());
        assertEquals(7, out.get("ts").asLong());
        assertEquals("REMOVE", Json.parseVerdict("{\"decision\":\"maybe\"}", r).decision);
    }
}
