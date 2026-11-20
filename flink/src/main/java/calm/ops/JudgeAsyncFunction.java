package calm.ops;

import calm.model.JudgeRequest;
import calm.model.Verdict;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;

import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;

/**
 * Async I/O to the judge. Transport errors are retried with backoff (the judge itself retries
 * the LLM API); if the judge stays unreachable the point gets a {@code judge_failed} REMOVE
 * verdict, so the stream never blocks on the LLM (plan §6.3, §6.5).
 */
public class JudgeAsyncFunction extends RichAsyncFunction<JudgeRequest, Verdict> {
    private final JudgeClient client;
    private final int maxRetries;
    private final long backoffMs;
    private transient Counter verdicts;
    private transient Counter keeps;
    private transient Counter cacheHits;
    private transient Counter failures;

    public JudgeAsyncFunction(JudgeClient client, int maxRetries, long backoffMs) {
        this.client = client;
        this.maxRetries = maxRetries;
        this.backoffMs = backoffMs;
    }

    @Override
    public void open(OpenContext openContext) {
        client.open();
        verdicts = getRuntimeContext().getMetricGroup().counter("judge_verdicts");
        keeps = getRuntimeContext().getMetricGroup().counter("judge_keep");
        cacheHits = getRuntimeContext().getMetricGroup().counter("judge_cache_hits");
        failures = getRuntimeContext().getMetricGroup().counter("judge_failures");
    }

    @Override
    public void close() {
        client.close();
    }

    @Override
    public void asyncInvoke(JudgeRequest r, ResultFuture<Verdict> resultFuture) {
        attempt(r, 0).whenComplete((v, err) -> {
            Verdict out;
            if (err != null) {
                Throwable cause = err instanceof CompletionException && err.getCause() != null ? err.getCause() : err;
                out = Verdict.failed(r, String.valueOf(cause));
            } else {
                out = v;
            }
            count(out);
            resultFuture.complete(Collections.singleton(out));
        });
    }

    @Override
    public void timeout(JudgeRequest r, ResultFuture<Verdict> resultFuture) {
        Verdict v = Verdict.failed(r, "judge timed out in Flink");
        count(v);
        resultFuture.complete(Collections.singleton(v));
    }

    private void count(Verdict v) {
        verdicts.inc();
        if (v.keep()) {
            keeps.inc();
        }
        if (v.cacheHit) {
            cacheHits.inc();
        }
        if (v.judgeFailed || v.parseFailed || v.budgetExhausted) {
            failures.inc();
        }
    }

    private CompletableFuture<Verdict> attempt(JudgeRequest r, int n) {
        return client.judge(r).exceptionallyCompose(err -> {
            if (n >= maxRetries) {
                return CompletableFuture.failedFuture(err);
            }
            long delay = backoffMs * (1L << n);
            return CompletableFuture.supplyAsync(() -> null,
                            CompletableFuture.delayedExecutor(delay, TimeUnit.MILLISECONDS))
                    .thenCompose(ignored -> attempt(r, n + 1));
        });
    }
}
