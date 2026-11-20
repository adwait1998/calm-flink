package calm.io;

import calm.model.ScoredPoint;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DistributionMode;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.FlinkSink;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.types.Types;

import java.util.Map;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;

/**
 * The {@code calm.scores} Iceberg table: one row per scored point, committed exactly once per
 * Flink checkpoint. A path-based (Hadoop) table under the warehouse directory (D-22).
 *
 * <p>Exactly-once comes from Iceberg's Flink committer: writers close their data files at each
 * checkpoint and the committer adds them to the table only when the checkpoint completes, recording
 * the checkpoint id in the snapshot summary. After a failure the job restores the uncommitted file
 * list from state and skips checkpoints the table already holds, and files written after the last
 * checkpoint are never committed. Column names match the Kafka JSON ({@link Json#scoredPoint}).
 */
public final class IcebergScores {
    private IcebergScores() {}

    public static final Schema SCHEMA = new Schema(
            required(1, "run_id", Types.StringType.get()),
            required(2, "series_id", Types.StringType.get()),
            required(3, "ts", Types.LongType.get()),
            required(4, "actual", Types.DoubleType.get()),
            optional(5, "point", Types.DoubleType.get()),
            required(6, "q20", Types.DoubleType.get()),
            required(7, "q30", Types.DoubleType.get()),
            required(8, "q70", Types.DoubleType.get()),
            required(9, "q80", Types.DoubleType.get()),
            required(10, "lo", Types.DoubleType.get()),
            required(11, "hi", Types.DoubleType.get()),
            required(12, "score", Types.DoubleType.get()),
            required(13, "is_anomaly", Types.BooleanType.get()),
            optional(14, "model_version", Types.StringType.get()),
            required(15, "window_start", Types.LongType.get()));

    /** One partition per run, so a run's rows are read without scanning the others. */
    public static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).identity("run_id").build();

    public static final RowType ROW_TYPE = FlinkSchemaUtil.convert(SCHEMA);

    /** {@code <warehouse>/calm/scores}, e.g. file:///warehouse/calm/scores. */
    public static String tableLocation(String warehouse) {
        String w = warehouse.endsWith("/") ? warehouse.substring(0, warehouse.length() - 1) : warehouse;
        return w + "/calm/scores";
    }

    /** Load the table, creating it on first use. Called from main(), before the job starts. */
    public static Table ensureTable(String location, Configuration conf) {
        HadoopTables tables = new HadoopTables(conf);
        if (tables.exists(location)) {
            return tables.load(location);
        }
        Map<String, String> props = Map.of(
                TableProperties.FORMAT_VERSION, "2",
                TableProperties.PARQUET_COMPRESSION, "zstd",
                // keep a few metadata versions instead of one per checkpoint forever
                TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "true",
                TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "20");
        return tables.create(SCHEMA, SPEC, props, location);
    }

    public static RowData toRow(ScoredPoint p) {
        GenericRowData r = new GenericRowData(15);
        r.setField(0, StringData.fromString(p.runId));
        r.setField(1, StringData.fromString(p.seriesId));
        r.setField(2, p.ts);
        r.setField(3, p.actual);
        r.setField(4, Double.isFinite(p.point) ? p.point : null);
        r.setField(5, p.q20);
        r.setField(6, p.q30);
        r.setField(7, p.q70);
        r.setField(8, p.q80);
        r.setField(9, p.lo);
        r.setField(10, p.hi);
        r.setField(11, p.score);
        r.setField(12, p.isAnomaly);
        r.setField(13, p.modelVersion == null ? null : StringData.fromString(p.modelVersion));
        r.setField(14, p.windowStart);
        return r;
    }

    /** Append {@code scored} to {@code <warehouse>/calm/scores}, exactly once per checkpoint. */
    public static void sink(DataStream<ScoredPoint> scored, String warehouse) {
        Configuration conf = new Configuration();
        String location = tableLocation(warehouse);
        // The first FileSystem call starts Hadoop's JVM shutdown hook, whose thread inherits the
        // caller's context classloader. In the `flink run` client that is the job's classloader,
        // which Flink closes before the JVM exits, so the hook would fail at exit ("Trying to
        // access closed classloader"). Start Hadoop under its own classloader instead.
        ClassLoader previous = Thread.currentThread().getContextClassLoader();
        try {
            Thread.currentThread().setContextClassLoader(Configuration.class.getClassLoader());
            ensureTable(location, conf);
        } finally {
            Thread.currentThread().setContextClassLoader(previous);
        }
        DataStream<RowData> rows = scored
                .map(IcebergScores::toRow, InternalTypeInfo.of(ROW_TYPE))
                .name("scores-to-rows").uid("scores-to-rows");
        FlinkSink.forRowData(rows)
                .tableLoader(TableLoader.fromHadoopTable(location, conf))
                .distributionMode(DistributionMode.NONE)
                .uidPrefix("sink-iceberg-scores")
                .append();
    }
}
