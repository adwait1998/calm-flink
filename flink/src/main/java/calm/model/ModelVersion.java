package calm.model;

/** A record of {@code model.versions}: a fine-tuned model for one series of one run. */
public class ModelVersion {
    public String runId;
    public String seriesId;
    public String modelVersion;
    public String parentVersion;
    public String batchId;
    public String uri;
    public long createdAtMs;

    public ModelVersion() {}

    public String key() {
        return runId + "/" + seriesId;
    }
}
