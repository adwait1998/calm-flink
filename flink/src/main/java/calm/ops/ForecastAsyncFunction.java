package calm.ops;

import calm.model.ForecastedWindow;
import calm.model.Window;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;

import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;

/**
 * Async I/O to the model server (paper's RunInference). Retries with exponential backoff,
 * then emits a {@code failed} window instead of blocking the stream (plan §5.3).
 */
public class ForecastAsyncFunction extends RichAsyncFunction<Window, ForecastedWindow> {
    private final ForecastClient client;
    private final int horizon;
    private final int maxRetries;
    private final long backoffMs;

    private transient Counter requests;
    private transient Counter retries;
    private transient Counter failures;

    public ForecastAsyncFunction(ForecastClient client, int horizon, int maxRetries, long backoffMs) {
        this.client = client;
        this.horizon = horizon;
        this.maxRetries = maxRetries;
        this.backoffMs = backoffMs;
    }

    @Override
    public void open(OpenContext openContext) {
        client.open();
        requests = getRuntimeContext().getMetricGroup().counter("forecast_requests");
        retries = getRuntimeContext().getMetricGroup().counter("forecast_retries");
        failures = getRuntimeContext().getMetricGroup().counter("forecast_failures");
    }

    @Override
    public void close() {
        client.close();
    }

    @Override
    public void asyncInvoke(Window w, ResultFuture<ForecastedWindow> resultFuture) {
        requests.inc();
        attempt(w, 0).whenComplete((fw, err) -> {
            if (err != null) {
                failures.inc();
                Throwable cause = err instanceof CompletionException && err.getCause() != null ? err.getCause() : err;
                resultFuture.complete(Collections.singleton(ForecastedWindow.failed(w, String.valueOf(cause))));
            } else {
                resultFuture.complete(Collections.singleton(fw));
            }
        });
    }

    private CompletableFuture<ForecastedWindow> attempt(Window w, int n) {
        return client.forecast(w.runId, w.seriesId, w.context, horizon, w.modelHint)
                .thenApply(r -> toForecasted(w, r))
                .exceptionallyCompose(err -> {
                    if (n >= maxRetries) {
                        return CompletableFuture.failedFuture(err);
                    }
                    retries.inc();
                    long delay = backoffMs * (1L << n);
                    return CompletableFuture.supplyAsync(() -> null,
                                    CompletableFuture.delayedExecutor(delay, TimeUnit.MILLISECONDS))
                            .thenCompose(ignored -> attempt(w, n + 1));
                });
    }

    static ForecastedWindow toForecasted(Window w, ForecastClient.ForecastResponse r) {
        int need = w.actual.length;
        if (r.q20.length < need || r.q30.length < need || r.q70.length < need || r.q80.length < need) {
            throw new IllegalStateException("forecast shorter than window: " + r.q20.length + " < " + need);
        }
        ForecastedWindow f = new ForecastedWindow();
        f.window = w;
        f.point = r.point;
        f.q20 = r.q20;
        f.q30 = r.q30;
        f.q70 = r.q70;
        f.q80 = r.q80;
        f.modelVersion = r.modelVersion;
        return f;
    }

    @Override
    public void timeout(Window w, ResultFuture<ForecastedWindow> resultFuture) {
        failures.inc();
        resultFuture.complete(Collections.singleton(ForecastedWindow.failed(w, "async timeout")));
    }
}
