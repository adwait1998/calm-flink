package calm;

import calm.model.ModelVersion;
import calm.model.Window;
import calm.ops.ModelVersionHintFunction;
import org.apache.flink.streaming.util.BroadcastOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/** The paper's model side input as broadcast state (plan §7.3). */
class ModelVersionHintFunctionTest {
    static ModelVersion v(String run, String series, String version) {
        ModelVersion m = new ModelVersion();
        m.runId = run;
        m.seriesId = series;
        m.modelVersion = version;
        return m;
    }

    static Window w(String series) {
        return new Window("r1", series, 512, 1, new double[]{1, 2}, new double[]{3}, 0);
    }

    @Test
    void windowsCarryTheLatestVersionOfTheirSeriesInThisRun() throws Exception {
        BroadcastOperatorTestHarness<Window, ModelVersion, Window> h =
                ProcessFunctionTestHarnesses.forBroadcastProcessFunction(
                        new ModelVersionHintFunction("r1"), ModelVersionHintFunction.VERSIONS);
        h.processElement(w("a"), 1);                         // before any version: no hint
        h.processBroadcastElement(v("r1", "a", "v1"), 2);
        h.processBroadcastElement(v("r0", "b", "v7"), 3);   // another run: ignored
        h.processElement(w("a"), 4);
        h.processElement(w("b"), 5);
        h.processBroadcastElement(v("r1", "a", "v2"), 6);
        h.processElement(w("a"), 7);
        List<Window> out = h.extractOutputValues();
        assertEquals(4, out.size());
        assertNull(out.get(0).modelHint);
        assertEquals("v1", out.get(1).modelHint);
        assertNull(out.get(2).modelHint);
        assertEquals("v2", out.get(3).modelHint);
    }
}
