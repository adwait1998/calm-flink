package calm.model;

/** One fine-tune batch for {@code finetune.batches} (paper §3.6; D-26). */
public class FinetuneBatch {
    public String runId;
    public String seriesId;
    /** Deterministic: run, series and end timestamp, so a re-emitted batch is recognised. */
    public String batchId;
    /** {@code window}: the N cleaned points ending at a KEEP point; {@code strict}: N consecutive KEEP points. */
    public String mode;
    public long startTs;
    public long endTs;
    public long interval;
    public double[] values;
    public int flagged;
    public int keep;
    public int replaced;
    /** Model version that scored the batch's last point. */
    public String modelVersion;

    public FinetuneBatch() {}

    public static String id(String runId, String seriesId, long endTs) {
        return runId + "/" + seriesId + "/" + endTs;
    }
}
