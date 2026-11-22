package calm.ops;

import calm.io.Json;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;

/** POST {base}/forecast to the model server (model-server/calm_model_server/app.py). */
public class HttpForecastClient implements ForecastClient {
    private final String baseUrl;
    private final long requestTimeoutMs;
    private transient HttpClient http;

    public HttpForecastClient(String baseUrl, long requestTimeoutMs) {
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
    public CompletableFuture<ForecastResponse> forecast(String runId, String seriesId, double[] context,
                                                        int horizon, String modelVersionHint) {
        ObjectNode body = Json.MAPPER.createObjectNode();
        if (runId != null) {
            body.put("run_id", runId);
        }
        body.put("series_id", seriesId);
        ArrayNode ctx = body.putArray("context");
        for (double v : context) {
            ctx.add(v);
        }
        body.put("horizon", horizon);
        if (modelVersionHint != null) {
            body.put("model_version_hint", modelVersionHint);
        }
        HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + "/forecast"))
                .timeout(Duration.ofMillis(requestTimeoutMs))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body.toString()))
                .build();
        return http.sendAsync(req, HttpResponse.BodyHandlers.ofString()).thenApply(resp -> {
            if (resp.statusCode() != 200) {
                throw new IllegalStateException("model server returned " + resp.statusCode() + ": "
                        + resp.body().substring(0, Math.min(200, resp.body().length())));
            }
            try {
                JsonNode n = Json.MAPPER.readTree(resp.body());
                String served = resp.headers().firstValue("X-Served-Version")
                        .orElse(n.path("model_version").asText("unknown"));
                return new ForecastResponse(arr(n, "point"), arr(n, "q20"), arr(n, "q30"),
                        arr(n, "q70"), arr(n, "q80"), served);
            } catch (Exception e) {
                throw new IllegalStateException("bad model server response: " + e.getMessage(), e);
            }
        });
    }

    private static double[] arr(JsonNode n, String field) {
        JsonNode a = n.get(field);
        if (a == null || !a.isArray()) {
            throw new IllegalStateException("missing array " + field);
        }
        double[] out = new double[a.size()];
        for (int i = 0; i < out.length; i++) {
            out[i] = a.get(i).asDouble();
        }
        return out;
    }

    @Override
    public void close() {
        http = null;
    }
}
