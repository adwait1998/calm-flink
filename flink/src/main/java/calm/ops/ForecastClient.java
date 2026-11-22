package calm.ops;

import java.io.Serializable;
import java.util.concurrent.CompletableFuture;

/** Async forecast call. Implementations must be serializable (shipped inside the operator). */
public interface ForecastClient extends Serializable {
    void open();

    /** The server picks the model for (runId, seriesId); the hint is the version Flink last saw
     *  on model.versions, and the response says which version actually served (Phase 3). */
    CompletableFuture<ForecastResponse> forecast(String runId, String seriesId, double[] context, int horizon,
                                                 String modelVersionHint);

    void close();

    /** Quantile forecast for one window. */
    final class ForecastResponse {
        public final double[] point;
        public final double[] q20;
        public final double[] q30;
        public final double[] q70;
        public final double[] q80;
        public final String modelVersion;

        public ForecastResponse(double[] point, double[] q20, double[] q30, double[] q70,
                                double[] q80, String modelVersion) {
            this.point = point;
            this.q20 = q20;
            this.q30 = q30;
            this.q70 = q70;
            this.q80 = q80;
            this.modelVersion = modelVersion;
        }
    }
}
