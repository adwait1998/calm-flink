package calm.io;

import calm.model.ScoredPoint;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.types.Types;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;

/**
 * The {@code calm.scores} Iceberg table: one row per scored point, committed exactly once per
 * Flink checkpoint (see {@link IcebergTables}). Column names match the Kafka JSON
 * ({@link Json#scoredPoint}).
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
        return IcebergTables.location(warehouse, "scores");
    }

    /** Load the table, creating it on first use. */
    public static Table ensureTable(String location, Configuration conf) {
        return IcebergTables.ensure(location, SCHEMA, SPEC, conf);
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
        ensureTable(location, conf);
        DataStream<RowData> rows = scored
                .map(IcebergScores::toRow, InternalTypeInfo.of(ROW_TYPE))
                .name("scores-to-rows").uid("scores-to-rows");
        IcebergTables.append(rows, location, conf, "sink-iceberg-scores");
    }
}
