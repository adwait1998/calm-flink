package calm.ops;

import calm.model.ModelVersion;
import calm.model.Window;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;

/**
 * The paper's side input of the latest model (§3.3), as Flink broadcast state: model.versions
 * updates {@code run/series -> version}; every window going to the model server carries the
 * version Flink last saw as {@link Window#modelHint}. The server picks the model itself and says
 * which version served (it may still be loading the newest one); that version is what scores record.
 */
public class ModelVersionHintFunction extends BroadcastProcessFunction<Window, ModelVersion, Window> {
    public static final MapStateDescriptor<String, String> VERSIONS =
            new MapStateDescriptor<>("model-versions", Types.STRING, Types.STRING);

    private final String runId;
    private transient Counter versions;

    public ModelVersionHintFunction(String runId) {
        this.runId = runId;
    }

    @Override
    public void open(OpenContext openContext) {
        versions = getRuntimeContext().getMetricGroup().counter("model_versions_seen");
    }

    @Override
    public void processElement(Window w, ReadOnlyContext ctx, Collector<Window> out) throws Exception {
        w.modelHint = ctx.getBroadcastState(VERSIONS).get(w.runId + "/" + w.seriesId);
        out.collect(w);
    }

    @Override
    public void processBroadcastElement(ModelVersion v, Context ctx, Collector<Window> out) throws Exception {
        if (v == null || !runId.equals(v.runId)) {
            return;
        }
        BroadcastState<String, String> s = ctx.getBroadcastState(VERSIONS);
        s.put(v.key(), v.modelVersion);
        versions.inc();
    }
}
