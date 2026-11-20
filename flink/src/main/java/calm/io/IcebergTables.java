package calm.io;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.data.RowData;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DistributionMode;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.FlinkSink;
import org.apache.iceberg.hadoop.HadoopTables;

import java.util.Map;

/**
 * Path-based (Hadoop) Iceberg tables under a warehouse directory (D-22) and their exactly-once
 * Flink sink: writers close data files at each checkpoint and the committer adds them to the
 * table only when the checkpoint completes, recording the checkpoint id in the snapshot summary.
 * After a failure the job skips checkpoints the table already holds, and files written after the
 * last checkpoint are never committed.
 */
public final class IcebergTables {
    private IcebergTables() {}

    /** {@code <warehouse>/<namespace>/<name>}, e.g. file:///warehouse/calm/scores. */
    public static String location(String warehouse, String name) {
        String w = warehouse.endsWith("/") ? warehouse.substring(0, warehouse.length() - 1) : warehouse;
        return w + "/calm/" + name;
    }

    /** Load the table, creating it on first use. Called from main(), before the job starts. */
    public static Table ensure(String location, Schema schema, PartitionSpec spec, Configuration conf) {
        // The first FileSystem call starts Hadoop's JVM shutdown hook, whose thread inherits the
        // caller's context classloader. In the `flink run` client that is the job's classloader,
        // which Flink closes before the JVM exits, so the hook would fail at exit ("Trying to
        // access closed classloader"). Start Hadoop under its own classloader instead.
        ClassLoader previous = Thread.currentThread().getContextClassLoader();
        try {
            Thread.currentThread().setContextClassLoader(Configuration.class.getClassLoader());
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
            return tables.create(schema, spec, props, location);
        } finally {
            Thread.currentThread().setContextClassLoader(previous);
        }
    }

    /** Append {@code rows} to the table at {@code location}, exactly once per checkpoint. */
    public static void append(DataStream<RowData> rows, String location, Configuration conf, String uidPrefix) {
        FlinkSink.forRowData(rows)
                .tableLoader(TableLoader.fromHadoopTable(location, conf))
                .distributionMode(DistributionMode.NONE)
                .uidPrefix(uidPrefix)
                .append();
    }
}
