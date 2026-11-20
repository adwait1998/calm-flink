package calm.ops;

import calm.io.Json;
import calm.model.JudgeRequest;
import calm.model.Verdict;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;

/** POST {base}/judge to the judge service (judge/calm_judge/app.py). */
public class HttpJudgeClient implements JudgeClient {
    private final String baseUrl;
    private final long requestTimeoutMs;
    private transient HttpClient http;

    public HttpJudgeClient(String baseUrl, long requestTimeoutMs) {
        this.baseUrl = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
        this.requestTimeoutMs = requestTimeoutMs;
    }

    @Override
    public void open() {
        http = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(10))
                .build();
    }

    @Override
    public CompletableFuture<Verdict> judge(JudgeRequest r) {
        HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + "/judge"))
                // the judge queues requests behind its rate limit, so this is long on purpose
                .timeout(Duration.ofMillis(requestTimeoutMs))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(Json.judgeRequest(r)))
                .build();
        return http.sendAsync(req, HttpResponse.BodyHandlers.ofString()).thenApply(resp -> {
            if (resp.statusCode() != 200) {
                throw new IllegalStateException("judge returned " + resp.statusCode() + ": "
                        + resp.body().substring(0, Math.min(200, resp.body().length())));
            }
            return Json.parseVerdict(resp.body(), r);
        });
    }
}
